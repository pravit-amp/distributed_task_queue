package orchestrator

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHandleListWorkers_invalidActiveSince(t *testing.T) {
	s := &Server{}
	mux := http.NewServeMux()
	s.Register(mux)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	resp, err := http.Get(ts.URL + "/v1/workers?active_since=not-a-duration")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status: got %d want %d", resp.StatusCode, http.StatusBadRequest)
	}
}
