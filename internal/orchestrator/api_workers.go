package orchestrator

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/distributed_task_queue/distributed_task_queue/internal/db"
)

const defaultWorkersActiveSince = 2 * time.Minute

type workerReadResponse struct {
	ID              string          `json:"id"`
	Hostname        *string         `json:"hostname,omitempty"`
	LastHeartbeatAt time.Time       `json:"last_heartbeat_at"`
	Metadata        json.RawMessage `json:"metadata"`
}

type workersListResponse struct {
	ActiveSince string               `json:"active_since"`
	Workers     []workerReadResponse `json:"workers"`
}

func workerToReadResponse(w db.Worker) workerReadResponse {
	meta := json.RawMessage("null")
	if len(w.Metadata) > 0 {
		meta = json.RawMessage(w.Metadata)
	}
	return workerReadResponse{
		ID:              w.ID,
		Hostname:        w.Hostname,
		LastHeartbeatAt: w.LastHeartbeatAt,
		Metadata:        meta,
	}
}

func (s *Server) handleListWorkers(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	activeSince := defaultWorkersActiveSince
	if v := r.URL.Query().Get("active_since"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			http.Error(w, "active_since must be a positive duration (e.g. 2m, 30s)", http.StatusBadRequest)
			return
		}
		activeSince = d
	}
	workers, err := db.ListWorkers(r.Context(), s.Pool, activeSince)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	out := workersListResponse{
		ActiveSince: activeSince.String(),
		Workers:     make([]workerReadResponse, 0, len(workers)),
	}
	for _, w := range workers {
		out.Workers = append(out.Workers, workerToReadResponse(w))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(out)
}
