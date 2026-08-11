package worker_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/distributed_task_queue/distributed_task_queue/internal/config"
	"github.com/distributed_task_queue/distributed_task_queue/internal/db"
	appredis "github.com/distributed_task_queue/distributed_task_queue/internal/redis"
	wruntime "github.com/distributed_task_queue/distributed_task_queue/internal/worker"
	pkgworker "github.com/distributed_task_queue/distributed_task_queue/pkg/worker"
)

// TestIntegration_FailedClaimReleasesPendingMarker covers the second strand path seen in the
// node-kill experiment: BRPOP takes a task id off the ready list, the claim then fails (during a
// CockroachDB outage the worker logs "claim <id>: unexpected EOF"), and the worker returns without
// releasing the pending marker. The task is left queued, due, absent from the ready list, and
// EnqueueDueTaskID reads the surviving marker as "already enqueued" and never re-pushes it.
// Reclaim cannot rescue it either, because the task never reached status 'running'.
//
// The failed claim is simulated with a task that is not claimable (ErrTaskNotClaimable), which
// reaches the same release path as a transport error without needing to kill a database node.
func TestIntegration_FailedClaimReleasesPendingMarker(t *testing.T) {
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

	prefix := "dto:wtest:" + uuid.NewString() + ":"
	cfg := config.Config{
		RedisKeyPrefix:    prefix,
		RedisAddr:         redisAddr,
		WorkerID:          "test-worker",
		WorkerConcurrency: 1,
		LeaseDuration:     30 * time.Second,
		// Run starts a heartbeat ticker unconditionally; a zero interval panics.
		WorkerHeartbeatInterval: 5 * time.Second,
	}
	readyKey := appredis.ReadyList(prefix, appredis.DefaultPriority)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), readyKey).Err() })

	// A task the worker cannot claim, standing in for a claim that fails to commit.
	taskID := insertUnclaimableTask(t, ctx, pool)

	// The marker set by the enqueue that put this id on the ready list.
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

	if err := appredis.EnqueueReady(ctx, rdb, readyKey, taskID.String()); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	rt := wruntime.NewRuntime(pkgworker.Options{}, cfg, pool, rdb)
	rt.Register("echo", func(context.Context, pkgworker.Task) error { return nil })
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = rt.Run(runCtx)
	}()

	// The worker should pop the id, fail to claim, and hand the delivery back by clearing the
	// marker. Without the release this poll runs to timeout and the task is unreachable until
	// the marker's TTL expires.
	key := appredis.PendingEnqueueKey(prefix, taskID.String())
	deadline := time.Now().Add(15 * time.Second)
	released := false
	for time.Now().Before(deadline) {
		n, err := rdb.Exists(ctx, key).Result()
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			released = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	<-done

	if !released {
		t.Fatalf("pending marker for %s survived a failed claim: the task is queued, off the ready list, and cannot be re-enqueued", taskID)
	}
}

// insertUnclaimableTask creates a task already past the queued state, so ClaimQueuedTask returns
// ErrTaskNotClaimable.
func insertUnclaimableTask(t *testing.T, ctx context.Context, pool *pgxpool.Pool) uuid.UUID {
	t.Helper()
	var jobID uuid.UUID
	if err := pool.QueryRow(ctx, `
INSERT INTO jobs (name, status) VALUES ('worker-pending-regression', 'running')
RETURNING id`).Scan(&jobID); err != nil {
		t.Fatal(err)
	}
	var taskID uuid.UUID
	if err := pool.QueryRow(ctx, `
INSERT INTO tasks (job_id, name, kind, status, payload, max_attempts, attempt, scheduled_at)
VALUES ($1, 'unclaimable', 'echo', 'completed', '{}'::JSONB, 3, 1, now())
RETURNING id`, jobID).Scan(&taskID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), `DELETE FROM jobs WHERE id = $1`, jobID); err != nil {
			t.Logf("cleanup job %s: %v", jobID, err)
		}
	})
	return taskID
}
