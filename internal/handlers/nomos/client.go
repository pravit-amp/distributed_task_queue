// Package nomos registers task handlers that drive the Nomos compliance API.
//
// The split is deliberate: this queue owns scheduling, leasing, retries and dependency release;
// Nomos owns compliance semantics and is the system of record for findings. Every handler here
// is a thin RPC client, so no regulatory logic lives in the worker.
package nomos

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// Client calls the Nomos HTTP API.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// NewClientFromEnv reads NOMOS_API_URL (default http://127.0.0.1:8000) and NOMOS_HTTP_TIMEOUT.
//
// The timeout is a backstop only: handler deadlines come from the worker's execution context,
// which the runtime derives from Options.DefaultTimeout. Keep it above the slowest expected
// model call — a cold local GPU load can take minutes on the first request.
func NewClientFromEnv() *Client {
	base := os.Getenv("NOMOS_API_URL")
	if base == "" {
		base = "http://127.0.0.1:8000"
	}
	timeout := 10 * time.Minute
	if v := os.Getenv("NOMOS_HTTP_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			timeout = d
		}
	}
	return &Client{
		BaseURL: strings.TrimRight(base, "/"),
		HTTP:    &http.Client{Timeout: timeout},
	}
}

// postJSON sends body to path and decodes a JSON response into out (out may be nil).
//
// A non-2xx response becomes an error, which the runtime records as the task's last_error and
// retries per the configured backoff until max_attempts is exhausted.
func (c *Client) postJSON(ctx context.Context, path string, body any, out any) error {
	var buf io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("marshal %s: %w", path, err)
		}
		buf = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, buf)
	if err != nil {
		return fmt.Errorf("build request %s: %w", path, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("post %s: %w", path, err)
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("post %s: %s: %s", path, resp.Status, strings.TrimSpace(string(raw)))
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	return nil
}
