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

const reconcileBatch = 200

// ReconcileOnce enqueues due queued tasks from CRDB and the Redis scheduled ZSET.
// CRDB scheduled_at is authoritative; the ZSET is a fast index. Pending markers avoid duplicate LPUSH.
func ReconcileOnce(ctx context.Context, pool *pgxpool.Pool, rdb *goredis.Client, cfg config.Config) (enqueued int, err error) {
	n, err := reconcileDueFromDB(ctx, pool, rdb, cfg)
	if err != nil {
		return 0, err
	}
	enqueued += n

	z, err := reconcileDueFromZSet(ctx, pool, rdb, cfg)
	if err != nil {
		return enqueued, err
	}
	enqueued += z
	return enqueued, nil
}

func reconcileDueFromDB(ctx context.Context, pool *pgxpool.Pool, rdb *goredis.Client, cfg config.Config) (enqueued int, err error) {
	const q = `
SELECT id FROM tasks
WHERE status = 'queued' AND scheduled_at <= now()
ORDER BY scheduled_at ASC
LIMIT $1`
	rows, err := pool.Query(ctx, q, reconcileBatch)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return enqueued, err
		}
		ok, err := EnqueueDueTaskID(ctx, pool, rdb, cfg, id)
		if err != nil {
			return enqueued, err
		}
		if ok {
			enqueued++
		}
	}
	return enqueued, rows.Err()
}

func reconcileDueFromZSet(ctx context.Context, pool *pgxpool.Pool, rdb *goredis.Client, cfg config.Config) (enqueued int, err error) {
	key := appredis.ScheduledZSet(cfg.RedisKeyPrefix)
	ids, err := appredis.DueTaskIDs(ctx, rdb, key, time.Now().UnixMilli(), reconcileBatch)
	if err != nil {
		return 0, err
	}
	for _, idStr := range ids {
		id, err := uuid.Parse(idStr)
		if err != nil {
			_ = appredis.ZRem(ctx, rdb, key, idStr)
			continue
		}
		status, due, found, err := db.TaskScheduleState(ctx, pool, id)
		if err != nil {
			return enqueued, err
		}
		if !found || status != "queued" {
			_ = appredis.ZRem(ctx, rdb, key, idStr)
			continue
		}
		if !due {
			continue
		}
		ok, err := EnqueueDueTaskID(ctx, pool, rdb, cfg, id)
		if err != nil {
			return enqueued, err
		}
		if ok {
			enqueued++
		}
	}
	return enqueued, nil
}
