package db

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// serializationFailure is SQLSTATE 40001, which CockroachDB returns when a transaction
// must be retried by the client. Under SERIALIZABLE isolation this is expected under
// contention, not an error condition.
//
// Deliberately narrow: 40003 (statement_completion_unknown) and connection-level errors
// are NOT retried here. Those leave the commit outcome ambiguous, so replaying the
// transaction risks applying it twice — a task could be marked completed twice or a job
// double-inserted. Only 40001 carries a guarantee that nothing was committed.
const serializationFailure = "40001"

// maxTxAttempts bounds total attempts (1 initial + 4 retries). CockroachDB conflicts
// normally clear within one or two retries; a transaction still failing after this many
// indicates sustained contention that backing off further would not fix.
const maxTxAttempts = 5

const (
	txRetryBaseDelay = 5 * time.Millisecond
	txRetryMaxDelay  = 200 * time.Millisecond
)

// TxRetriesTotal counts transaction attempts retried after a 40001. Exposed on the
// orchestrator's /metrics endpoint via the default registry.
var TxRetriesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Namespace: "orchestrator",
	Name:      "db_tx_retries_total",
	Help:      "Transactions retried after a CockroachDB serialization failure (40001)",
}, []string{"op"})

// IsSerializationFailure reports whether err is a retryable CockroachDB serialization failure.
func IsSerializationFailure(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == serializationFailure
	}
	return false
}

// InTx runs fn inside a transaction, retrying the whole transaction on serialization
// failures with exponential backoff and jitter. op labels the retry metric.
//
// fn must be safe to run more than once: it may be called again from a clean transaction
// after a conflict. In particular it must reset any variable it appends to or accumulates
// into, since a partial first attempt is rolled back in the database but not in Go memory.
func InTx(ctx context.Context, pool *pgxpool.Pool, op string, fn func(context.Context, pgx.Tx) error) error {
	var err error
	for attempt := 1; attempt <= maxTxAttempts; attempt++ {
		err = runTxOnce(ctx, pool, fn)
		if err == nil {
			return nil
		}
		if !IsSerializationFailure(err) {
			return err
		}
		if attempt == maxTxAttempts {
			break
		}
		TxRetriesTotal.WithLabelValues(op).Inc()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(txRetryBackoff(attempt)):
		}
	}
	return fmt.Errorf("db: %s aborted after %d attempts: %w", op, maxTxAttempts, err)
}

func runTxOnce(ctx context.Context, pool *pgxpool.Pool, fn func(context.Context, pgx.Tx) error) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	// Rollback is a no-op once the transaction has committed.
	defer func() { _ = tx.Rollback(ctx) }()

	if err := fn(ctx, tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// txRetryBackoff returns a jittered exponential delay for a 1-based attempt number.
// Jitter keeps workers that conflicted with each other from retrying in lockstep.
func txRetryBackoff(attempt int) time.Duration {
	d := txRetryBaseDelay << (attempt - 1)
	if d > txRetryMaxDelay {
		d = txRetryMaxDelay
	}
	return d/2 + time.Duration(rand.Int64N(int64(d/2)+1))
}
