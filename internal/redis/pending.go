package redis

import (
	"context"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// The pending marker records that a task id has an in-flight delivery, so the reconciler does
// not LPUSH a task that is already on the ready list or already being claimed.
//
// The marker is a lock on the delivery, and whoever ends a delivery MUST release it. While it is
// set, EnqueueDueTaskID will not push the task, so a marker that outlives its delivery makes the
// task queued, due, and unreachable until the TTL expires. Releasing is required on every path
// that ends a delivery, not just the happy one:
//
//   - worker claims the task successfully  -> internal/worker.Runtime.processTask
//   - worker pops the id but the claim fails or is lost -> internal/worker.Runtime.processTask
//   - orchestrator reclaims a stale running task, abandoning the delivery that put it in flight
//     -> internal/orchestrator.ReclaimStaleRunningOnce
//
// The TTL passed to TryReservePending is a backstop for a release that never happened (the
// process died between LPUSH and claim), not the primary mechanism - see its doc comment.

// PendingEnqueueKey names the marker for one task id.
// Format: {prefix}queue:pending:{task_id}
func PendingEnqueueKey(prefix, taskID string) string {
	return fmt.Sprintf("%squeue:pending:%s", prefix, taskID)
}

// TryReservePending claims the right to enqueue taskID with SET NX, so concurrent producers do
// not all LPUSH it. Returns true if this caller reserved the marker and should enqueue.
//
// ttl bounds how long a leaked marker can suppress delivery, so it is an upper bound on the
// stall a missed release can cause. It does not need to exceed the worst-case time between LPUSH
// and claim: expiring while the task is still on the ready list only lets a producer push a
// duplicate id, and a duplicate is harmless because ClaimQueuedTask is a single conditional
// UPDATE - the second worker to pop it gets ErrTaskNotClaimable and drops it. Prefer a short ttl:
// the cost of expiring early is a wasted BRPOP, the cost of expiring late is a stalled task.
func TryReservePending(ctx context.Context, rdb *goredis.Client, prefix, taskID string, ttl time.Duration) (bool, error) {
	return rdb.SetNX(ctx, PendingEnqueueKey(prefix, taskID), "1", ttl).Result()
}

// ReleasePending deletes the marker, ending the delivery and letting the task be enqueued again.
// Call it on every path that ends a delivery (see the lifecycle note above), including failure
// paths. It is idempotent, and safe to call after losing a claim race: the winner releases its
// own marker, and EnqueueDueTaskID re-checks task status before pushing, so releasing cannot
// cause a running task to be re-enqueued.
//
// Callers on a failure path should pass a context not already cancelled by the failure itself,
// otherwise the release is dropped exactly when it matters most.
func ReleasePending(ctx context.Context, rdb *goredis.Client, prefix, taskID string) error {
	return rdb.Del(ctx, PendingEnqueueKey(prefix, taskID)).Err()
}
