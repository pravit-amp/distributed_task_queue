package redis

import (
	"context"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// ScheduleTask adds taskID to the delayed ZSET and optionally wakes the reconciler.
func ScheduleTask(ctx context.Context, rdb *goredis.Client, prefix, taskID string, runAt time.Time) error {
	key := ScheduledZSet(prefix)
	if err := ScheduleAt(ctx, rdb, key, taskID, runAt.UnixMilli()); err != nil {
		return err
	}
	return PublishWakeScheduler(ctx, rdb, prefix)
}
