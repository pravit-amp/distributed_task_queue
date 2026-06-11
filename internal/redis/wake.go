package redis

import (
	"context"

	goredis "github.com/redis/go-redis/v9"
)

// PublishWakeScheduler nudges the orchestrator reconciler to run sooner than the next tick.
func PublishWakeScheduler(ctx context.Context, rdb *goredis.Client, prefix string) error {
	return rdb.Publish(ctx, WakeScheduler(prefix), "1").Err()
}

// WakeNotifications returns a coalesced channel signaled when PublishWakeScheduler is called.
func WakeNotifications(ctx context.Context, rdb *goredis.Client, prefix string) <-chan struct{} {
	out := make(chan struct{}, 1)
	go func() {
		defer close(out)
		sub := rdb.Subscribe(ctx, WakeScheduler(prefix))
		defer func() { _ = sub.Close() }()
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-sub.Channel():
				if !ok {
					return
				}
				if msg == nil {
					continue
				}
				select {
				case out <- struct{}{}:
				default:
				}
			}
		}
	}()
	return out
}
