package server

// Deck wire-contract tests: what control-deck (app/api/chat/_lib/{agent-run,proxy,publish}.ts)
// actually sends and accepts. If these fail the chat pane silently degrades (warnings, minted
// RunFinished after a cancel, approvals that never resolve) rather than erroring.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// deckWhitelist is every AG-UI type publish.ts maps; anything else triggers raiseWarning there.
var deckWhitelist = map[string]bool{
	"RunStarted": true, "LLMResolved": true, "TextMessageStart": true, "TextMessageContent": true,
	"TextMessageEnd": true, "ToolCallStart": true, "ToolCallArgs": true, "ToolCallResult": true,
	"InterruptRequested": true, "InterruptResolved": true, "ArtifactCreated": true,
	"StepStarted": true, "StepFinished": true,
	"RunFinished": true, "RunError": true,
}

type fakeLLM struct {
	mu      sync.Mutex
	reqs    []map[string]any
	block   bool
	arrived chan struct{}
}

func (f *fakeLLM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	json.NewDecoder(r.Body).Decode(&body)
	f.mu.Lock()
	f.reqs = append(f.reqs, body)
	f.mu.Unlock()
	select {
	case f.arrived <- struct{}{}:
	default:
	}
	if f.block {
		<-r.Context().Done() // hangs until the run is cancelled
		return
	}
	json.NewEncoder(w).Encode(map[string]any{
		"id": "x", "model": "m",
		"choices": []map[string]any{{"index": 0, "finish_reason": "stop",
			"message": map[string]any{"role": "assistant", "content": "hello from fake"}}},
		"usage": map[string]any{"prompt_tokens": 11, "completion_tokens": 5, "total_tokens": 16},
	})
}

func newTestServer(t *testing.T, llm *fakeLLM) (*httptest.Server, string) {
	t.Helper()
	llmSrv := httptest.NewServer(llm)
	t.Cleanup(llmSrv.Close)
	s, err := NewServer(ServerConfig{DBPath: t.TempDir() + "/agentd.db", DefaultMode: "BUILD",
		LLMBaseURL: llmSrv.URL + "/v1", LLMModel: "m", WorkspaceRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	api := httptest.NewServer(s)
	t.Cleanup(api.Close)
	return api, llmSrv.URL + "/v1"
}

func postJSON(t *testing.T, url string, body any) (*http.Response, map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	if s, ok := body.(string); ok {
		buf.WriteString(s)
	} else {
		json.NewEncoder(&buf).Encode(body)
	}
	resp, err := http.Post(url, "application/json", &buf)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	return resp, out
}

// readSSE consumes the deck-style stream: plain GET, Accept text/event-stream, no query params,
// only `data: ` lines parsed, `event: done` terminates.
func readSSE(t *testing.T, url string) []map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", url, nil)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var events []map[string]any
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "event: done" {
			return events
		}
		if strings.HasPrefix(line, "data: ") {
			var ev map[string]any
			if err := json.Unmarshal([]byte(line[6:]), &ev); err != nil {
				t.Fatalf("bad data line %q: %v", line, err)
			}
			events = append(events, ev)
		}
	}
	t.Fatalf("stream ended without event: done (%v); got %d events", sc.Err(), len(events))
	return nil
}

func types(events []map[string]any) []string {
	out := make([]string, len(events))
	for i, e := range events {
		out[i], _ = e["type"].(string)
	}
	return out
}

func deckBody(runID, llmURL string) map[string]any {
	return map[string]any{
		"run_id": runID, "thread_id": "thread-1", "mode": "BUILD", "max_steps": 5,
		"system_prompt": "You are a test agent.",
		"messages": []map[string]any{
			{"role": "user", "content": "earlier question"},
			{"role": "assistant", "content": "", "tool_calls": []map[string]any{
				{"id": "call_1", "name": "read_file", "arguments": map[string]any{"a": 1}}}},
			{"role": "tool", "tool_call_id": "call_1", "name": "read_file", "content": "file body", "is_error": false},
			{"role": "user", "content": "say hello"},
		},
		"llm":             map[string]any{"provider": "llama-swap", "model": "m", "base_url": llmURL, "api_key": nil},
		"tool_bridge_url": "", "mcp_url": "",
	}
}

func TestDeckContract_HappyPath(t *testing.T) {
	llm := &fakeLLM{arrived: make(chan struct{}, 1)}
	api, llmURL := newTestServer(t, llm)

	resp, out := postJSON(t, api.URL+"/runs", deckBody("deck-run-1", llmURL))
	if resp.StatusCode != 201 || out["run_id"] != "deck-run-1" {
		t.Fatalf("want 201 + echoed run_id, got %d %v (deck warns on run id divergence)", resp.StatusCode, out)
	}

	events := readSSE(t, api.URL+"/runs/deck-run-1/events")
	seen := map[string]int{}
	for _, ty := range types(events) {
		seen[ty]++
		if !deckWhitelist[ty] {
			t.Errorf("event type %q would be dropped by the deck with a warning", ty)
		}
	}
	if seen["RunFinished"] != 1 || seen["RunError"] != 0 {
		t.Errorf("want exactly one RunFinished and no RunError, got %v", types(events))
	}
	if last := types(events)[len(events)-1]; last != "RunFinished" {
		t.Errorf("terminal event must be last, got %v", types(events))
	}
	if seen["TextMessageContent"] == 0 {
		t.Errorf("final answer never streamed: %v", types(events))
	}
	for _, e := range events {
		switch e["type"] {
		case "LLMResolved": // this is where the fleet shows up in the deck's ledger
			if e["provider"] != "llama-swap" || e["modelId"] != "m" || e["local"] != true {
				t.Errorf("LLMResolved fields wrong: %v", e)
			}
		case "RunFinished":
			if e["inputTokens"] != float64(11) || e["outputTokens"] != float64(5) {
				t.Errorf("RunFinished usage not summed from LLM_CALL_COMPLETED: %v", e)
			}
		}
	}

	// The deck's flattened tool_calls must reach the model in OpenAI shape.
	llm.mu.Lock()
	defer llm.mu.Unlock()
	if len(llm.reqs) != 1 {
		t.Fatalf("want 1 LLM call, got %d", len(llm.reqs))
	}
	raw, _ := json.Marshal(llm.reqs[0]["messages"])
	for _, frag := range []string{`"arguments":"{\"a\":1}"`, `"name":"read_file"`, `"type":"function"`, `"id":"call_1"`} {
		if !strings.Contains(string(raw), frag) {
			t.Errorf("tool_calls not converted to OpenAI shape (missing %s): %s", frag, raw)
		}
	}
	if !strings.Contains(string(raw), `"tool_call_id":"call_1"`) {
		t.Errorf("tool message lost tool_call_id: %s", raw)
	}
	if !strings.Contains(string(raw), "You are a test agent.") {
		t.Errorf("system_prompt not applied: %s", raw)
	}
}

func TestDeckContract_Cancel(t *testing.T) {
	llm := &fakeLLM{block: true, arrived: make(chan struct{}, 1)}
	api, llmURL := newTestServer(t, llm)

	if resp, _ := postJSON(t, api.URL+"/runs", deckBody("deck-run-2", llmURL)); resp.StatusCode != 201 {
		t.Fatalf("start: %d", resp.StatusCode)
	}
	done := make(chan []map[string]any, 1)
	go func() { done <- readSSE(t, api.URL+"/runs/deck-run-2/events") }()

	select {
	case <-llm.arrived:
	case <-time.After(10 * time.Second):
		t.Fatal("LLM never called")
	}
	resp, out := postJSON(t, api.URL+"/runs/deck-run-2/cancel", nil)
	if resp.StatusCode != 200 || out["status"] != "cancelling" {
		t.Fatalf("cancel: %d %v", resp.StatusCode, out)
	}

	events := <-done
	seen := map[string]int{}
	for _, ty := range types(events) {
		seen[ty]++
	}
	// Exactly one RunError{aborted}, no RunFinished: otherwise the deck mints its own RunFinished
	// and the run shows as succeeded.
	if seen["RunError"] != 1 || seen["RunFinished"] != 0 {
		t.Fatalf("want exactly one RunError and no RunFinished, got %v", types(events))
	}
	last := events[len(events)-1]
	if last["type"] != "RunError" || last["error"].(map[string]any)["message"] != "aborted" {
		t.Fatalf("terminal event must be RunError{aborted}, got %v", last)
	}
	if resp, out := http.Get(api.URL + "/runs/deck-run-2/status"); resp == nil || out != nil {
		t.Fatal("status")
	} else {
		var st map[string]any
		json.NewDecoder(resp.Body).Decode(&st)
		if st["status"] != "cancelled" {
			t.Errorf("cancelled run must not be resumable; status=%v", st["status"])
		}
	}
	if resp, out := postJSON(t, api.URL+"/runs/nope/cancel", nil); resp.StatusCode != 404 || out["error"] != "run not found" {
		t.Errorf("unknown run cancel: %d %v", resp.StatusCode, out)
	}
}

func TestDeckContract_Validation(t *testing.T) {
	api, llmURL := newTestServer(t, &fakeLLM{arrived: make(chan struct{}, 1)})
	cases := []struct {
		body any
		want string
	}{
		{"", "invalid request body"},
		{map[string]any{}, "either 'query' or 'messages' is required"},
		{map[string]any{"messages": []map[string]any{{"role": "user", "content": "x"}}, "llm": map[string]any{"provider": "p"}},
			"'llm' must be an object with non-empty 'base_url' and 'model' strings ('provider' string, 'api_key' string|null)"},
	}
	for _, c := range cases {
		resp, out := postJSON(t, api.URL+"/runs", c.body)
		if resp.StatusCode != 400 || out["error"] != c.want {
			t.Errorf("body %v: got %d %v, want 400 %q", c.body, resp.StatusCode, out, c.want)
		}
	}
	// Invalid run_id is minted, not rejected.
	resp, out := postJSON(t, api.URL+"/runs", map[string]any{"run_id": "bad id!", "query": "hi",
		"llm": map[string]any{"model": "m", "base_url": llmURL}})
	if resp.StatusCode != 201 || out["run_id"] == "bad id!" || out["run_id"] == "" {
		t.Errorf("invalid run_id: %d %v", resp.StatusCode, out)
	}
}

// The model can only call tools it is offered: the deck's live catalog must
// replace the frozen subset (a 9B improvised execute_code+python when it was
// not told glyph_motif exists), and the frozen subset must survive a dead deck.
func TestDeckContract_BridgeCatalog(t *testing.T) {
	deck := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/tools/catalog" {
			http.NotFound(w, r)
			return
		}
		w.Write([]byte(`{"catalogVersion":"t","tools":[{"name":"glyph_motif","description":"svg","parameters":{"type":"object","properties":{"prompt":{"type":"string"}}},"policy":{"risk":"low_write","requiresApproval":false}}]}`))
	}))
	defer deck.Close()

	for _, tc := range []struct{ name, bridge, want, reject string }{
		{"live catalog", deck.URL + "/api/tools/bridge?bridge_token=x", `"name":"glyph_motif"`, `"name":"generate_image"`},
		{"deck down uses frozen subset", "http://127.0.0.1:1/api/tools/bridge", `"name":"generate_image"`, `"name":"glyph_motif"`},
	} {
		llm := &fakeLLM{arrived: make(chan struct{}, 1)}
		api, llmURL := newTestServer(t, llm)
		body := deckBody("cat-run", llmURL)
		body["tool_bridge_url"] = tc.bridge
		if resp, out := postJSON(t, api.URL+"/runs", body); resp.StatusCode != 201 {
			t.Fatalf("%s: start failed: %d %v", tc.name, resp.StatusCode, out)
		}
		readSSE(t, api.URL+"/runs/cat-run/events")
		llm.mu.Lock()
		raw, _ := json.Marshal(llm.reqs[0]["tools"])
		llm.mu.Unlock()
		if !strings.Contains(string(raw), tc.want) || strings.Contains(string(raw), tc.reject) {
			t.Errorf("%s: tools offered to the model wrong (want %s, reject %s): %s", tc.name, tc.want, tc.reject, raw)
		}
	}
}
