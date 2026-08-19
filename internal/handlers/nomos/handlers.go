package nomos

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	pkgworker "github.com/distributed_task_queue/distributed_task_queue/pkg/worker"
)

// Task kinds. Every worker in a fleet must register all three: the ready list is not partitioned
// by kind, so a worker that pops a kind it does not know fails the task permanently and cascades
// that failure to its dependents.
const (
	KindAuditFile    = "nomos.audit_file"
	KindTraceability = "nomos.traceability"
	KindReport       = "nomos.report"
)

// auditFilePayload is the payload for KindAuditFile.
//
// Payloads carry a reference, never the source: file contents live in Nomos, so task rows stay
// small and the source is not duplicated into CockroachDB.
type auditFilePayload struct {
	RunID    string `json:"run_id"`
	FilePath string `json:"file_path"`
}

// runPayload is the payload for the reduce kinds.
type runPayload struct {
	RunID string `json:"run_id"`
}

type auditFileResult struct {
	OK         bool   `json:"ok"`
	Cached     bool   `json:"cached"`
	FilePath   string `json:"file_path"`
	ParseError string `json:"parse_error"`
}

// Register binds all three Nomos handlers on rt.
func Register(rt pkgworker.Runtime, c *Client) {
	rt.Register(KindAuditFile, c.AuditFile)
	rt.Register(KindTraceability, c.Traceability)
	rt.Register(KindReport, c.Report)
}

// AuditFile audits one file of a run.
//
// Nomos performs the cache check, the model call and the write as one server-side step, so a
// redelivery under at-least-once execution reuses the stored finding for byte-identical source
// instead of paying for the model call again.
func (c *Client) AuditFile(ctx context.Context, t pkgworker.Task) error {
	var p auditFilePayload
	if err := json.Unmarshal(t.Payload, &p); err != nil {
		return fmt.Errorf("audit_file: bad payload: %w", err)
	}
	if p.RunID == "" || p.FilePath == "" {
		return fmt.Errorf("audit_file: run_id and file_path are required")
	}

	var out auditFileResult
	path := fmt.Sprintf("/v1/runs/%s/audit-file", p.RunID)
	if err := c.postJSON(ctx, path, map[string]string{"file_path": p.FilePath}, &out); err != nil {
		return fmt.Errorf("audit_file %s/%s: %w", p.RunID, p.FilePath, err)
	}

	// A parse error is a real result, not a transport failure: the model answered but the answer
	// was not valid JSON. Retrying a deterministic (temperature 0) call would reproduce it, so
	// the task succeeds and the parse error is surfaced in the run's findings instead.
	if out.ParseError != "" {
		log.Printf("audit_file: run=%s file=%s stored with parse_error: %s",
			p.RunID, p.FilePath, out.ParseError)
	}
	log.Printf("audit_file: run=%s file=%s cached=%t attempt=%d",
		p.RunID, p.FilePath, out.Cached, t.Attempt)
	return nil
}

// Traceability builds the run's legal-anchor matrix.
//
// It depends on every audit task in the run, so the runtime only promotes it once they have all
// succeeded; if any audit task fails permanently, the cascade marks this task failed rather than
// letting a partial matrix look complete.
func (c *Client) Traceability(ctx context.Context, t pkgworker.Task) error {
	var p runPayload
	if err := json.Unmarshal(t.Payload, &p); err != nil {
		return fmt.Errorf("traceability: bad payload: %w", err)
	}
	if p.RunID == "" {
		return fmt.Errorf("traceability: run_id is required")
	}
	path := fmt.Sprintf("/v1/runs/%s/traceability", p.RunID)
	if err := c.postJSON(ctx, path, nil, nil); err != nil {
		return fmt.Errorf("traceability %s: %w", p.RunID, err)
	}
	log.Printf("traceability: run=%s built", p.RunID)
	return nil
}

// Report rolls the matrix up into the run's final summary.
func (c *Client) Report(ctx context.Context, t pkgworker.Task) error {
	var p runPayload
	if err := json.Unmarshal(t.Payload, &p); err != nil {
		return fmt.Errorf("report: bad payload: %w", err)
	}
	if p.RunID == "" {
		return fmt.Errorf("report: run_id is required")
	}
	path := fmt.Sprintf("/v1/runs/%s/report", p.RunID)
	if err := c.postJSON(ctx, path, nil, nil); err != nil {
		return fmt.Errorf("report %s: %w", p.RunID, err)
	}
	log.Printf("report: run=%s built", p.RunID)
	return nil
}
