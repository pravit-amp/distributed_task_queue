package orchestrator_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/distributed_task_queue/distributed_task_queue/internal/config"
	"github.com/distributed_task_queue/distributed_task_queue/internal/db"
	"github.com/distributed_task_queue/distributed_task_queue/internal/orchestrator"
	appredis "github.com/distributed_task_queue/distributed_task_queue/internal/redis"
)

// TestIntegration_ReclaimMarksRunDeadAndReusesAttempt pins the task_runs invariant documented in
// INSTRUCTIONS.md section 4. Reclaim rolls tasks.attempt back so losing a worker does not cost the
// task a retry, which means the retried run reuses the abandoned run's attempt_number. That is
// intended, so this test asserts both halves: the number IS reused (no unique constraint may be
// added), and the abandoned predecessor is still identifiable - by status 'dead', not by parsing
// the error text and not by attempt number.
func TestIntegration_ReclaimMarksRunDeadAndReusesAttempt(t *testing.T) {
	dsn := os.Getenv("CRDB_DSN")
	if dsn == "" {
		t.Skip("CRDB_DSN not set; start CockroachDB and export CRDB_DSN to run this test")
	}
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "127.0.0.1:6379"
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

	rdb := appredis.New(redisAddr)
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("redis unavailable: %v", err)
	}

	prefix := "dto:itest:" + uuid.NewString() + ":"
	cfg := config.Config{
		RedisKeyPrefix:    prefix,
		LeaseDuration:     30 * time.Second,
		StaleRunningAfter: time.Second,
	}
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), appredis.ReadyList(prefix, appredis.DefaultPriority)).Err()
	})

	// A task in flight on attempt 1, with the open task_runs row its worker wrote before dying.
	taskID := insertRunningTaskForReclaim(t, ctx, pool, 5*time.Minute)
	abandonedRunID, err := db.InsertTaskRun(ctx, pool, taskID, 1, "worker-that-died")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := orchestrator.ReclaimStaleRunningOnce(ctx, pool, rdb, cfg); err != nil {
		t.Fatal(err)
	}

	// The abandoned run is closed as 'dead', not 'failed': no handler ever reported a result.
	var gotStatus string
	var finishedAt *time.Time
	var runErr *string
	if err := pool.QueryRow(ctx, `
SELECT status, finished_at, error FROM task_runs WHERE id = $1`, abandonedRunID).
		Scan(&gotStatus, &finishedAt, &runErr); err != nil {
		t.Fatal(err)
	}
	if gotStatus != "dead" {
		t.Errorf("abandoned run status = %q, want %q", gotStatus, "dead")
	}
	if finishedAt == nil {
		t.Error("abandoned run finished_at is NULL, want it closed")
	}
	if runErr == nil || *runErr == "" {
		t.Error("abandoned run error is empty, want the reclaim reason")
	}

	// The retry budget must not have been consumed by the reclaim.
	task, err := db.GetTaskByID(ctx, pool, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if task.Attempt != 0 {
		t.Fatalf("attempt after reclaim = %d, want 0 (reclaim must not consume a retry)", task.Attempt)
	}

	// Replay what a worker does next. The claim re-issues attempt 1, and inserting its run must
	// succeed even though attempt_number 1 already exists for this task.
	claimed, err := db.ClaimQueuedTask(ctx, pool, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if claimed.Attempt != 1 {
		t.Fatalf("attempt after re-claim = %d, want 1 (the reclaimed attempt is retried)", claimed.Attempt)
	}
	retryRunID, err := db.InsertTaskRun(ctx, pool, taskID, claimed.Attempt, "worker-that-took-over")
	if err != nil {
		t.Fatalf("insert retry run reusing attempt_number %d: %v (a UNIQUE (task_id, attempt_number) "+
			"constraint would break reclaim - attempt_number is a budget counter, not a run key)",
			claimed.Attempt, err)
	}
	if retryRunID == abandonedRunID {
		t.Fatal("retry reused the abandoned run id; each run must be its own row")
	}

	// Both rows share attempt_number and are told apart by status alone.
	rows, err := pool.Query(ctx, `
SELECT id, status FROM task_runs WHERE task_id = $1 AND attempt_number = 1 ORDER BY started_at ASC`, taskID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	byID := map[uuid.UUID]string{}
	for rows.Next() {
		var id uuid.UUID
		var status string
		if err := rows.Scan(&id, &status); err != nil {
			t.Fatal(err)
		}
		byID[id] = status
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(byID) != 2 {
		t.Fatalf("attempt_number 1 has %d task_runs rows, want 2 (the dead run and its retry)", len(byID))
	}
	if got := byID[abandonedRunID]; got != "dead" {
		t.Errorf("abandoned run status = %q, want %q", got, "dead")
	}
	if got := byID[retryRunID]; got != "running" {
		t.Errorf("retry run status = %q, want %q", got, "running")
	}
}
