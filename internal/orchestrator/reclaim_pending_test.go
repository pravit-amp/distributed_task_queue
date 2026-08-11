package orchestrator_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"github.com/distributed_task_queue/distributed_task_queue/internal/config"
	"github.com/distributed_task_queue/distributed_task_queue/internal/db"
	"github.com/distributed_task_queue/distributed_task_queue/internal/orchestrator"
	appredis "github.com/distributed_task_queue/distributed_task_queue/internal/redis"
)

// TestIntegration_ReclaimReleasesStalePendingMarker covers the node-kill strand: a task whose
// worker died mid-flight is reclaimed to 'queued', but the pending marker from its original
// enqueue survives. If reclaim leaves that marker in place, EnqueueDueTaskID reads it as
// "already enqueued" and never LPUSHes, and the worker's post-claim ReleasePending can never
// run because the task is never delivered - the task stays queued and due but unreachable.
func TestIntegration_ReclaimReleasesStalePendingMarker(t *testing.T) {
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
	readyKey := appredis.ReadyList(prefix, appredis.DefaultPriority)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), readyKey).Err()
	})

	// A task that a worker picked up and never finished: status running, started_at old
	// enough to be a stale candidate, no Redis lease.
	taskID := insertRunningTaskForReclaim(t, ctx, pool, 5*time.Minute)

	// The marker left behind by the delivery that is about to be abandoned.
	reserved, err := appredis.TryReservePending(ctx, rdb, prefix, taskID.String(), 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !reserved {
		t.Fatalf("precondition: expected to reserve pending marker for fresh task %s", taskID)
	}
	t.Cleanup(func() {
		_ = appredis.ReleasePending(context.Background(), rdb, prefix, taskID.String())
	})

	if _, err := orchestrator.ReclaimStaleRunningOnce(ctx, pool, rdb, cfg); err != nil {
		t.Fatal(err)
	}

	// Reclaim must have returned the task to queued...
	status, due, found, err := db.TaskScheduleState(ctx, pool, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if !found || status != "queued" || !due {
		t.Fatalf("after reclaim: got found=%v status=%q due=%v, want found=true status=queued due=true", found, status, due)
	}

	// ...and the task must actually be back on the ready list. This is the assertion that
	// fails on the unfixed code: the stale marker makes EnqueueDueTaskID's reservation fail,
	// so it returns without pushing and the task is queued, due, and unreachable forever.
	// Note we do NOT assert the marker is gone - reclaim's own enqueue immediately takes a
	// fresh reservation, which is correct; a marker paired with a real LPUSH is the healthy
	// state, a marker with nothing on the ready list is the bug.
	if !readyListContains(t, ctx, rdb, readyKey, taskID.String()) {
		t.Fatalf("task %s is queued and due but absent from %s: stale pending marker suppressed the enqueue", taskID, readyKey)
	}

	// The marker must still do its job afterwards, so that a naive "always release" fix that
	// breaks duplicate suppression does not pass this test: a reconcile pass over the same
	// still-undelivered task must not push it a second time.
	if _, err := orchestrator.ReconcileOnce(ctx, pool, rdb, cfg); err != nil {
		t.Fatal(err)
	}
	if n := countInReadyList(t, ctx, rdb, readyKey, taskID.String()); n != 1 {
		t.Errorf("task %s appears %d times on the ready list after a reconcile pass, want exactly 1", taskID, n)
	}
}

// insertRunningTaskForReclaim creates a job and a task already in flight, with started_at
// pushed back by age so ListStaleRunningCandidates sees it.
func insertRunningTaskForReclaim(t *testing.T, ctx context.Context, pool *pgxpool.Pool, age time.Duration) uuid.UUID {
	t.Helper()
	var jobID uuid.UUID
	if err := pool.QueryRow(ctx, `
INSERT INTO jobs (name, status) VALUES ('reclaim-pending-regression', 'running')
RETURNING id`).Scan(&jobID); err != nil {
		t.Fatal(err)
	}
	var taskID uuid.UUID
	if err := pool.QueryRow(ctx, `
INSERT INTO tasks (job_id, name, kind, status, payload, max_attempts, attempt, scheduled_at, started_at)
VALUES ($1, 'stranded', 'echo', 'running', '{}'::JSONB, 3, 1, now(), now() - ($2::BIGINT * '1 microsecond'::interval))
RETURNING id`, jobID, age.Microseconds()).Scan(&taskID); err != nil {
		t.Fatal(err)
	}
	// The task is deliberately left queued and due, so without this it would linger in a
	// shared dev database and look exactly like a real stranded task to anyone inspecting it.
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), `DELETE FROM jobs WHERE id = $1`, jobID); err != nil {
			t.Logf("cleanup job %s: %v", jobID, err)
		}
	})
	return taskID
}

func countInReadyList(t *testing.T, ctx context.Context, rdb *goredis.Client, key, want string) int {
	t.Helper()
	ids, err := rdb.LRange(ctx, key, 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, id := range ids {
		if id == want {
			n++
		}
	}
	return n
}

func readyListContains(t *testing.T, ctx context.Context, rdb *goredis.Client, key, want string) bool {
	t.Helper()
	return countInReadyList(t, ctx, rdb, key, want) > 0
}
