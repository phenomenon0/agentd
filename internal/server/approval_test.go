package server

// Durable HITL: the M3 acceptance. An approval must survive a daemon restart (the journal,
// not process memory, is the source of truth), and a rejection must let the run continue
// with a rejected tool result instead of dying.

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phenomenon0/agentd/internal/core"
)

// toolLLM asks for one bash call, then answers "done" once it sees a tool result.
type toolLLM struct{ calls atomic.Int32 }

func (f *toolLLM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.calls.Add(1)
	var body struct {
		Messages []map[string]any `json:"messages"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	sawTool := false
	for _, m := range body.Messages {
		if m["tool_call_id"] == "call_bash_1" { // deckBody's canned history has an unrelated tool msg
			sawTool = true
		}
	}
	msg := map[string]any{"role": "assistant", "content": "done"}
	finish := "stop"
	if !sawTool {
		msg = map[string]any{"role": "assistant", "content": "", "tool_calls": []map[string]any{
			{"id": "call_bash_1", "type": "function", "function": map[string]any{
				"name": "bash", "arguments": `{"command":"touch approved.txt"}`}}}}
		finish = "tool_calls"
	}
	json.NewEncoder(w).Encode(map[string]any{
		"id": "x", "model": "m",
		"choices": []map[string]any{{"index": 0, "finish_reason": finish, "message": msg}},
		"usage":   map[string]any{"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
	})
}

func startServerAt(t *testing.T, db, ws, llmURL string) (*Server, *httptest.Server) {
	t.Helper()
	s, err := NewServer(ServerConfig{DBPath: db, DefaultMode: "BUILD",
		LLMBaseURL: llmURL, LLMModel: "m", WorkspaceRoot: ws})
	if err != nil {
		t.Fatal(err)
	}
	return s, httptest.NewServer(s)
}

func waitStatus(t *testing.T, api, runID, want string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(api + "/runs/" + runID + "/status")
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		json.NewDecoder(resp.Body).Decode(&out)
		resp.Body.Close()
		if out["status"] == want {
			return out
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("run %s never reached status %q", runID, want)
	return nil
}

func TestApprovalSurvivesRestart(t *testing.T) {
	llm := httptest.NewServer(&toolLLM{})
	defer llm.Close()
	dir := t.TempDir()
	db, ws := filepath.Join(dir, "agentd.db"), t.TempDir()

	sA, apiA := startServerAt(t, db, ws, llm.URL+"/v1")
	resp, _ := postJSON(t, apiA.URL+"/runs", deckBody("hitl-1", llm.URL+"/v1"))
	if resp.StatusCode != 201 {
		t.Fatalf("start: %d", resp.StatusCode)
	}

	// BUILD mode confirms bash (RiskExec): the run must park durably.
	st := waitStatus(t, apiA.URL, "hitl-1", "awaiting_approval")
	pending, _ := st["pending_approvals"].([]any)
	if len(pending) != 1 {
		t.Fatalf("want one pending approval, got %v", st)
	}
	reqID, _ := pending[0].(map[string]any)["request_id"].(string)
	if reqID == "" {
		t.Fatalf("pending approval has no request_id: %v", pending)
	}

	// The daemon dies with the approval outstanding.
	apiA.Close()
	sA.Close()

	sB, apiB := startServerAt(t, db, ws, llm.URL+"/v1")
	defer sB.Close()
	defer apiB.Close()
	resp, out := postJSON(t, apiB.URL+"/runs/hitl-1/approve", map[string]any{"request_id": reqID})
	if resp.StatusCode != 200 {
		t.Fatalf("approve: %d %v", resp.StatusCode, out)
	}

	waitStatus(t, apiB.URL, "hitl-1", "completed")
	if _, err := os.Stat(filepath.Join(ws, "approved.txt")); err != nil {
		t.Fatalf("approved tool never ran: %v", err)
	}
	done, _ := sB.store.QueryByType(core.RunID("hitl-1"), core.RunEventToolCallCompleted)
	if len(done) != 1 {
		t.Fatalf("approved tool must run exactly once, got %d TOOL_CALL_COMPLETED", len(done))
	}
}

func TestRejectContinuesWithRejectedResult(t *testing.T) {
	llm := httptest.NewServer(&toolLLM{})
	defer llm.Close()
	dir := t.TempDir()
	db, ws := filepath.Join(dir, "agentd.db"), t.TempDir()

	s, api := startServerAt(t, db, ws, llm.URL+"/v1")
	defer s.Close()
	defer api.Close()
	postJSON(t, api.URL+"/runs", deckBody("hitl-2", llm.URL+"/v1"))
	waitStatus(t, api.URL, "hitl-2", "awaiting_approval")

	// No request_id in the body: the deck often answers with nothing; waiting_reason resolves it.
	resp, out := postJSON(t, api.URL+"/runs/hitl-2/reject", map[string]any{"reason": "not today"})
	if resp.StatusCode != 200 {
		t.Fatalf("reject: %d %v", resp.StatusCode, out)
	}

	waitStatus(t, api.URL, "hitl-2", "completed")
	if _, err := os.Stat(filepath.Join(ws, "approved.txt")); err == nil {
		t.Fatal("rejected tool ran anyway")
	}
	failed, _ := s.store.QueryByType(core.RunID("hitl-2"), core.RunEventToolCallFailed)
	found := false
	for _, ev := range failed {
		if b, _ := json.Marshal(ev.Payload); strings.Contains(string(b), "rejected by user: not today") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no TOOL_CALL_FAILED carrying the rejection reason: %d failed events", len(failed))
	}
}
