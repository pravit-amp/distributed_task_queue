package worker

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"github.com/distributed_task_queue/distributed_task_queue/internal/db"
)

func (r *Runtime) runHeartbeat(ctx context.Context) {
	hostname, _ := os.Hostname()
	meta, err := json.Marshal(map[string]int{"concurrency": r.cfg.WorkerConcurrency})
	if err != nil {
		meta = []byte(`null`)
	}

	beat := func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := db.UpsertWorkerHeartbeat(cctx, r.pool, r.cfg.WorkerID, hostname, meta); err != nil {
			log.Printf("worker: heartbeat: %v", err)
		}
	}

	beat()
	t := time.NewTicker(r.cfg.WorkerHeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			beat()
		}
	}
}
