package orchestrator

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/distributed_task_queue/distributed_task_queue/internal/config"
	"github.com/distributed_task_queue/distributed_task_queue/internal/db"
	appredis "github.com/distributed_task_queue/distributed_task_queue/internal/redis"
	goredis "github.com/redis/go-redis/v9"
)

const pendingMarkerTTL = 5 * time.Minute

// EnqueueDueTaskID LPUSHes a task when CRDB says it is queued and due, then removes it from the scheduled ZSET.
func EnqueueDueTaskID(ctx context.Context, pool *pgxpool.Pool, rdb *goredis.Client, cfg config.Config, id uuid.UUID) (enqueued bool, err error) {
	status, due, found, err := db.TaskScheduleState(ctx, pool, id)
	if err != nil || !found || status != "queued" || !due {
		return false, err
	}
	readyKey := appredis.ReadyList(cfg.RedisKeyPrefix, appredis.DefaultPriority)
	reserved, err := appredis.TryReservePending(ctx, rdb, cfg.RedisKeyPrefix, id.String(), pendingMarkerTTL)
	if err != nil {
		return false, err
	}
	if !reserved {
		return false, nil
	}
	if err := appredis.EnqueueReady(ctx, rdb, readyKey, id.String()); err != nil {
		_ = appredis.ReleasePending(ctx, rdb, cfg.RedisKeyPrefix, id.String())
		return false, err
	}
	_ = appredis.ZRem(ctx, rdb, appredis.ScheduledZSet(cfg.RedisKeyPrefix), id.String())
	return true, nil
}

func dbTaskDueForEnqueue(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) (bool, error) {
	const q = `
SELECT status, scheduled_at <= now() AS due
FROM tasks WHERE id = $1`
	var status string
	var due bool
	err := pool.QueryRow(ctx, q, id).Scan(&status, &due)
	if err != nil {
		return false, err
	}
	return status == "queued" && due, nil
}
