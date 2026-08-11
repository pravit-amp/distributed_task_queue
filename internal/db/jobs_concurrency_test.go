package db_test

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/distributed_task_queue/distributed_task_queue/internal/db"
)

// TestRefreshJobStatus_ParallelTaskCompletions completes every task of one job from parallel
// workers, each refreshing the job afterwards as internal/worker does, and asserts the job
// ends 'completed'. Once all tasks are terminal nothing refreshes the job again, so whatever
// status the last refresh commits is permanent.
func TestRefreshJobStatus_ParallelTaskCompletions(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()

	const (
		rounds        = 5
		tasksPerRound = 16
	)

	for round := 0; round < rounds; round++ {
		t.Run(fmt.Sprintf("round_%d", round), func(t *testing.T) {
			jobID, ids := createJobWithTasks(ctx, t, pool, tasksPerRound)

			start := make(chan struct{})
			errs := make(chan error, tasksPerRound)
			var wg sync.WaitGroup
			for _, taskID := range ids {
				wg.Add(1)
				go func(taskID uuid.UUID) {
					defer wg.Done()
					<-start
					if err := completeTask(ctx, pool, taskID); err != nil {
						errs <- fmt.Errorf("complete %s: %w", taskID, err)
						return
					}
					if err := db.RefreshJobStatus(ctx, pool, jobID); err != nil {
						errs <- fmt.Errorf("refresh after %s: %w", taskID, err)
					}
				}(taskID)
			}
			close(start)
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Error(err)
			}
			if t.Failed() {
				t.FailNow()
			}

			job, err := db.GetJobByID(ctx, pool, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.Status != "completed" {
				t.Fatalf("job status = %q, want %q; task statuses: %v",
					job.Status, "completed", taskStatuses(ctx, t, pool, jobID))
			}
		})
	}
}

// TestRefreshJobStatus_StaleReadCannotWinTheLastWrite pins the reason RefreshJobStatus has to
// aggregate and write in one statement.
//
// A refresh split into a SELECT of task counts and a later UPDATE loses updates: a worker that
// read while tasks were outstanding computes 'running' and can commit that after the worker
// which read the final state committed 'completed', leaving the job stuck at 'running' forever.
// Parallel completions alone rarely expose this — writes to the contended jobs row are served
// in arrival order, so readers usually write in the order they read — so this test forces the
// reordering: W1's refresh runs on a pool with a single connection, and the test queues behind
// that connection to catch W1 between its read and its write. W2 then finishes the remaining
// tasks and refreshes to 'completed' before W1 is allowed to continue.
//
// An implementation that computed the status from its earlier read fails here every run; one
// that aggregates and writes atomically has no window to stall in.
func TestRefreshJobStatus_StaleReadCannotWinTheLastWrite(t *testing.T) {
	fast := testPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// A second pool limited to one connection, so the test can take that connection away
	// between statements of a refresh running on it.
	slow, err := db.NewPool(ctx, withQueryParam(os.Getenv("CRDB_DSN"), "pool_max_conns=1"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(slow.Close)

	jobID, ids := createJobWithTasks(ctx, t, fast, 3)

	// W1 finishes the first of three tasks and starts its refresh, which reads 1 of 3 done.
	if err := completeTask(ctx, fast, ids[0]); err != nil {
		t.Fatal(err)
	}
	w1 := make(chan error, 1)
	go func() { w1 <- db.RefreshJobStatus(ctx, slow, jobID) }()

	// Wait until W1's refresh holds the pool's only connection, then queue behind it. The
	// Acquire returns as soon as W1's first statement releases the connection, which for a
	// split read-then-write refresh is exactly the moment between its read and its write.
	for slow.Stat().AcquiredConns() == 0 {
		if ctx.Err() != nil {
			t.Fatal("refresh never acquired a connection")
		}
		runtime.Gosched()
	}
	held, err := slow.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// W2 finishes the remaining tasks and refreshes: 3 of 3 done, so it writes 'completed'.
	for _, taskID := range ids[1:] {
		if err := completeTask(ctx, fast, taskID); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.RefreshJobStatus(ctx, fast, jobID); err != nil {
		t.Fatal(err)
	}

	// W1 continues, now with every task terminal. Its write is the last one the job gets.
	held.Release()
	if err := <-w1; err != nil {
		t.Fatal(err)
	}

	job, err := db.GetJobByID(ctx, fast, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != "completed" {
		t.Fatalf("job status = %q, want %q: a refresh overwrote the final status with one "+
			"derived from a stale read, and nothing will refresh this job again", job.Status, "completed")
	}
}

// TestRefreshJobStatus_TerminalStates covers the status mapping itself, so a rewrite of the
// aggregation cannot silently change what a mix of task states means.
func TestRefreshJobStatus_TerminalStates(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()

	tests := []struct {
		name     string
		statuses []string
		want     string
	}{
		{"all completed", []string{"completed", "completed"}, "completed"},
		{"one failed", []string{"completed", "failed"}, "failed"},
		{"all cancelled", []string{"cancelled", "cancelled"}, "cancelled"},
		{"completed and cancelled", []string{"completed", "cancelled"}, "completed"},
		{"still running", []string{"completed", "running"}, "running"},
		{"failed beats outstanding", []string{"failed", "queued"}, "failed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			jobID, ids := createJobWithTasks(ctx, t, pool, len(tc.statuses))
			for i, st := range tc.statuses {
				if _, err := pool.Exec(ctx, `UPDATE tasks SET status = $2 WHERE id = $1`, ids[i], st); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.RefreshJobStatus(ctx, pool, jobID); err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(ctx, pool, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.Status != tc.want {
				t.Fatalf("job status = %q, want %q", job.Status, tc.want)
			}
		})
	}
}

// TestRefreshJobStatus_UnknownJob covers the missing-row path, which the single-statement form
// reports from zero returned rows rather than from RowsAffected.
func TestRefreshJobStatus_UnknownJob(t *testing.T) {
	pool := testPool(t)
	if err := db.RefreshJobStatus(context.Background(), pool, uuid.New()); err == nil {
		t.Fatal("RefreshJobStatus on an unknown job returned nil, want an error")
	}
}

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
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
	return pool
}

// withQueryParam appends a query parameter to a DSN that may or may not already have a query.
func withQueryParam(dsn, param string) string {
	if strings.Contains(dsn, "?") {
		return dsn + "&" + param
	}
	return dsn + "?" + param
}

// createJobWithTasks creates a job whose n tasks all start queued, returning them in spec order.
func createJobWithTasks(ctx context.Context, t *testing.T, pool *pgxpool.Pool, n int) (uuid.UUID, []uuid.UUID) {
	t.Helper()
	specs := make([]db.TaskSpec, n)
	for i := range specs {
		specs[i] = db.TaskSpec{Name: fmt.Sprintf("t%d", i), Kind: "test.noop", Payload: []byte(`{}`)}
	}
	jobID, nameToID, queued, err := db.CreateJobWithTasks(ctx, pool, "refresh-job-status", 1, specs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM jobs WHERE id = $1`, jobID)
	})
	if len(queued) != n {
		t.Fatalf("queued = %d, want %d (tasks without dependencies must start queued)", len(queued), n)
	}
	ids := make([]uuid.UUID, n)
	for i := range ids {
		ids[i] = nameToID[fmt.Sprintf("t%d", i)]
	}
	return jobID, ids
}

// completeTask runs the claim → run → complete sequence a worker performs for one task.
func completeTask(ctx context.Context, pool *pgxpool.Pool, taskID uuid.UUID) error {
	task, err := db.ClaimQueuedTask(ctx, pool, taskID)
	if err != nil {
		return err
	}
	runID, err := db.InsertTaskRun(ctx, pool, taskID, task.Attempt, "test-worker")
	if err != nil {
		return err
	}
	return db.CompleteTaskSuccess(ctx, pool, runID, taskID)
}

func taskStatuses(ctx context.Context, t *testing.T, pool *pgxpool.Pool, jobID uuid.UUID) map[string]int {
	t.Helper()
	tasks, err := db.ListTasksByJobID(ctx, pool, jobID)
	if err != nil {
		t.Fatal(err)
	}
	counts := make(map[string]int)
	for _, task := range tasks {
		counts[task.Status]++
	}
	return counts
}
