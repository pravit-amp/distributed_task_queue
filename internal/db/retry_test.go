package db_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/distributed_task_queue/distributed_task_queue/internal/db"
)

func TestIsSerializationFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"plain error", errors.New("boom"), false},
		{"serialization failure", &pgconn.PgError{Code: "40001"}, true},
		{"wrapped serialization failure", errWrap(&pgconn.PgError{Code: "40001"}), true},
		// 40003 leaves the commit outcome ambiguous, so it must not be retried.
		{"statement completion unknown", &pgconn.PgError{Code: "40003"}, false},
		{"unique violation", &pgconn.PgError{Code: "23505"}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := db.IsSerializationFailure(tc.err); got != tc.want {
				t.Fatalf("IsSerializationFailure(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func errWrap(err error) error { return errors.Join(errors.New("context"), err) }

// TestInTx_RetriesSerializationFailure forces a real 40001 rather than simulating one:
// the transaction reads a row, a competing transaction commits a write to that same row
// mid-flight, and the original transaction's own write then fails to refresh its read
// timestamp. The competing write happens only on the first attempt, so a correct retry
// implementation succeeds on the second.
func TestInTx_RetriesSerializationFailure(t *testing.T) {
	dsn := os.Getenv("CRDB_DSN")
	if dsn == "" {
		t.Skip("CRDB_DSN not set; start CockroachDB and export CRDB_DSN to run this test")
	}
	ctx := context.Background()
	pool, err := db.NewPool(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(ctx); err != nil {
		t.Skipf("database unavailable: %v", err)
	}

	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS tx_retry_probe (id INT PRIMARY KEY, v INT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DROP TABLE IF EXISTS tx_retry_probe`)
	})
	if _, err := pool.Exec(ctx, `UPSERT INTO tx_retry_probe (id, v) VALUES (1, 0)`); err != nil {
		t.Fatal(err)
	}

	var (
		once            sync.Once
		attempts        int
		interfereErr    error
		interfereCalled bool
	)

	err = db.InTx(ctx, pool, "test_probe", func(ctx context.Context, tx pgx.Tx) error {
		attempts++

		var v int
		if err := tx.QueryRow(ctx, `SELECT v FROM tx_retry_probe WHERE id = 1`).Scan(&v); err != nil {
			return err
		}

		// First attempt only: a separate connection commits a conflicting write.
		once.Do(func() {
			interfereCalled = true
			_, interfereErr = pool.Exec(ctx, `UPDATE tx_retry_probe SET v = v + 100 WHERE id = 1`)
		})

		_, err := tx.Exec(ctx, `UPDATE tx_retry_probe SET v = $1 WHERE id = 1`, v+1)
		return err
	})

	if !interfereCalled {
		t.Fatal("interfering write never ran; test did not exercise the conflict path")
	}
	if interfereErr != nil {
		t.Fatalf("interfering write failed: %v", interfereErr)
	}
	if err != nil {
		t.Fatalf("InTx returned error, want success after retry: %v", err)
	}
	if attempts < 2 {
		t.Fatalf("attempts = %d, want >= 2 (no retry occurred, so the conflict was not detected)", attempts)
	}

	// The retry must observe the interfering write's value (100), not the stale read (0).
	var final int
	if err := pool.QueryRow(ctx, `SELECT v FROM tx_retry_probe WHERE id = 1`).Scan(&final); err != nil {
		t.Fatal(err)
	}
	if final != 101 {
		t.Fatalf("final value = %d, want 101 (100 from the competing write + 1 from the retried transaction)", final)
	}
}

// TestInTx_DoesNotRetryNonSerializationErrors ensures ordinary failures surface immediately.
func TestInTx_DoesNotRetryNonSerializationErrors(t *testing.T) {
	dsn := os.Getenv("CRDB_DSN")
	if dsn == "" {
		t.Skip("CRDB_DSN not set; start CockroachDB and export CRDB_DSN to run this test")
	}
	ctx := context.Background()
	pool, err := db.NewPool(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(ctx); err != nil {
		t.Skipf("database unavailable: %v", err)
	}

	sentinel := errors.New("application error")
	attempts := 0
	err = db.InTx(ctx, pool, "test_no_retry", func(ctx context.Context, tx pgx.Tx) error {
		attempts++
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("InTx error = %v, want %v", err, sentinel)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1 (non-retryable errors must not be retried)", attempts)
	}
}
