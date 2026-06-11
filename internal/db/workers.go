package db

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Worker is a workers row for registry reads.
type Worker struct {
	ID              string
	Hostname        *string
	LastHeartbeatAt time.Time
	Metadata        []byte
}

// UpsertWorkerHeartbeat registers or refreshes a worker in the fleet directory.
func UpsertWorkerHeartbeat(ctx context.Context, pool *pgxpool.Pool, id, hostname string, metadata []byte) error {
	const q = `
INSERT INTO workers (id, hostname, last_heartbeat_at, metadata)
VALUES ($1, NULLIF($2, ''), now(), $3)
ON CONFLICT (id) DO UPDATE SET
  hostname = EXCLUDED.hostname,
  last_heartbeat_at = now(),
  metadata = EXCLUDED.metadata`
	_, err := pool.Exec(ctx, q, id, hostname, metadata)
	return err
}

// ListWorkers returns workers whose last heartbeat is within the given window.
func ListWorkers(ctx context.Context, pool *pgxpool.Pool, activeWithin time.Duration) ([]Worker, error) {
	const q = `
SELECT id, hostname, last_heartbeat_at, COALESCE(metadata, 'null'::jsonb)
FROM workers
WHERE last_heartbeat_at >= now() - ($1::BIGINT * '1 microsecond'::interval)
ORDER BY last_heartbeat_at DESC`
	rows, err := pool.Query(ctx, q, activeWithin.Microseconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Worker
	for rows.Next() {
		var w Worker
		if err := rows.Scan(&w.ID, &w.Hostname, &w.LastHeartbeatAt, &w.Metadata); err != nil {
			return out, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}
