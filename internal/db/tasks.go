package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Task is a tasks row used by the worker and orchestrator.
type Task struct {
	ID          uuid.UUID
	JobID       uuid.UUID
	Name        string
	Kind        string
	Status      string
	Payload     []byte
	MaxAttempts int
	Attempt     int
	ScheduledAt time.Time
	StartedAt   *time.Time
	FinishedAt  *time.Time
	LastError   *string
}

var (
	// ErrTaskNotFound is returned when no row matches the task id.
	ErrTaskNotFound = errors.New("db: task not found")
	// ErrTaskNotClaimable is returned when ClaimQueuedTask cannot move queued → running (wrong status or lost race).
	ErrTaskNotClaimable = errors.New("db: task not claimable")
)

// TaskScheduleState reports whether a task exists, its status, and whether scheduled_at has passed.
func TaskScheduleState(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) (status string, due bool, found bool, err error) {
	const q = `SELECT status, scheduled_at <= now() AS due FROM tasks WHERE id = $1`
	err = pool.QueryRow(ctx, q, id).Scan(&status, &due)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, false, nil
		}
		return "", false, false, err
	}
	return status, due, true, nil
}

// GetTaskByID loads a task by primary key.
func GetTaskByID(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) (Task, error) {
	const q = `
SELECT id, job_id, name, kind, status, payload, max_attempts, attempt, scheduled_at, started_at, finished_at, last_error
FROM tasks WHERE id = $1`
	var t Task
	err := pool.QueryRow(ctx, q, id).Scan(
		&t.ID, &t.JobID, &t.Name, &t.Kind, &t.Status, &t.Payload, &t.MaxAttempts, &t.Attempt,
		&t.ScheduledAt, &t.StartedAt, &t.FinishedAt, &t.LastError,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Task{}, ErrTaskNotFound
		}
		return Task{}, err
	}
	return t, nil
}

// ListTasksByJobID returns all tasks for a job, ordered by name then id.
func ListTasksByJobID(ctx context.Context, pool *pgxpool.Pool, jobID uuid.UUID) ([]Task, error) {
	const q = `
SELECT id, job_id, name, kind, status, payload, max_attempts, attempt, scheduled_at, started_at, finished_at, last_error
FROM tasks WHERE job_id = $1
ORDER BY name ASC, id ASC`
	rows, err := pool.Query(ctx, q, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Task
	for rows.Next() {
		var t Task
		if err := rows.Scan(
			&t.ID, &t.JobID, &t.Name, &t.Kind, &t.Status, &t.Payload, &t.MaxAttempts, &t.Attempt,
			&t.ScheduledAt, &t.StartedAt, &t.FinishedAt, &t.LastError,
		); err != nil {
			return out, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// ClaimQueuedTask atomically increments attempt, sets status=running, and timestamps for a queued task.
// If the task is not queued, returns ErrTaskNotClaimable.
//
// attempt counts consumed retry budget, not deliveries: ReclaimStaleRunningTask rolls it back by
// one, so claiming a reclaimed task re-issues the attempt number its abandoned run already used.
func ClaimQueuedTask(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) (Task, error) {
	const q = `
UPDATE tasks SET
  attempt = attempt + 1,
  status = 'running',
  started_at = now(),
  updated_at = now()
WHERE id = $1 AND status = 'queued'
RETURNING id, job_id, name, kind, status, payload, max_attempts, attempt, scheduled_at, started_at, finished_at, last_error`
	var t Task
	err := pool.QueryRow(ctx, q, id).Scan(
		&t.ID, &t.JobID, &t.Name, &t.Kind, &t.Status, &t.Payload, &t.MaxAttempts, &t.Attempt,
		&t.ScheduledAt, &t.StartedAt, &t.FinishedAt, &t.LastError,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Task{}, ErrTaskNotClaimable
		}
		return Task{}, err
	}
	return t, nil
}

// InsertTaskRun records the start of an attempt; status is running.
//
// attemptNumber is deliberately not unique per task: a task reclaimed after a lost lease retries
// the same attempt number, so its history holds one 'dead' row and one live row that share it.
// The returned run id is the run key; order history by started_at, never by attempt_number.
func InsertTaskRun(ctx context.Context, pool *pgxpool.Pool, taskID uuid.UUID, attemptNumber int, workerID string) (runID uuid.UUID, err error) {
	const q = `
INSERT INTO task_runs (task_id, attempt_number, worker_id, status)
VALUES ($1, $2, $3, 'running')
RETURNING id`
	err = pool.QueryRow(ctx, q, taskID, attemptNumber, workerID).Scan(&runID)
	if err != nil {
		return uuid.Nil, err
	}
	return runID, nil
}

// CompleteTaskSuccess marks the run succeeded and the task completed in one transaction.
func CompleteTaskSuccess(ctx context.Context, pool *pgxpool.Pool, runID, taskID uuid.UUID) error {
	return InTx(ctx, pool, "complete_task_success", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
UPDATE task_runs SET status = 'succeeded', finished_at = now() WHERE id = $1`, runID); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `
UPDATE tasks SET status = 'completed', finished_at = now(), updated_at = now(), last_error = NULL WHERE id = $1`, taskID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("db: complete task: no row for id %s", taskID)
		}
		return nil
	})
}

// FailTaskRetry marks the run failed, requeues the task with last_error and scheduled_at, for another attempt.
func FailTaskRetry(ctx context.Context, pool *pgxpool.Pool, runID, taskID uuid.UUID, errMsg string, runAfter time.Time) error {
	return InTx(ctx, pool, "fail_task_retry", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
UPDATE task_runs SET status = 'failed', finished_at = now(), error = $2 WHERE id = $1`, runID, errMsg); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
UPDATE tasks SET status = 'queued', last_error = $2, scheduled_at = $3, updated_at = now() WHERE id = $1`,
			taskID, errMsg, runAfter)
		return err
	})
}

// FailTaskPermanent marks the run failed and the task failed (no further retries).
func FailTaskPermanent(ctx context.Context, pool *pgxpool.Pool, runID, taskID uuid.UUID, errMsg string) error {
	return InTx(ctx, pool, "fail_task_permanent", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
UPDATE task_runs SET status = 'failed', finished_at = now(), error = $2 WHERE id = $1`, runID, errMsg); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
UPDATE tasks SET status = 'failed', finished_at = now(), last_error = $2, updated_at = now() WHERE id = $1`,
			taskID, errMsg)
		return err
	})
}
