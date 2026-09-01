package core

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Why these tests exist: the origin's replay path was dead code. A resume must
// (1) reuse the journaled LLM turn instead of asking the model again, and
// (2) never re-run a tool call the journal already settled.

// fakeLLM: last message is a tool result → "done"/stop; otherwise → call "touch".
func fakeLLM(calls *atomic.Int32, lastToolMsg *atomic.Value) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var req struct{ Messages []ChatMessage }
		_ = json.NewDecoder(r.Body).Decode(&req)
		last := req.Messages[len(req.Messages)-1]
		msg, finish := ChatMessage{Role: "assistant", Content: "done"}, "stop"
		if last.Role == "tool" {
			lastToolMsg.Store(last.Content)
		} else {
			msg = ChatMessage{Role: "assistant", ToolCalls: []ToolCall{{ID: "call_1", Type: "function", Function: FunctionCall{Name: "touch", Arguments: "{}"}}}}
			finish = "tool_calls"
		}
		_ = json.NewEncoder(w).Encode(ChatCompletionResponse{Model: "fake", Choices: []Choice{{Message: msg, FinishReason: finish}}})
	}))
}

func newTestLoop(t *testing.T, store *SQLiteRunEventStore, llmURL string, tool Tool) *AgentLoop {
	t.Helper()
	loop, err := NewAgentLoop(AgentLoopConfig{
		WorkspaceRoot: t.TempDir(), Mode: ModeAuto, MaxSteps: 5, StepTimeout: 10 * time.Second,
		LLM:   LLMClientConfig{BaseURL: llmURL, Model: "fake", Timeout: 10 * time.Second},
		Tools: NewRegistry(tool),
	}, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	return loop
}

func countType(t *testing.T, store *SQLiteRunEventStore, run RunID, typ RunEventType) int {
	t.Helper()
	evs, err := store.QueryByType(run, typ)
	if err != nil {
		t.Fatal(err)
	}
	return len(evs)
}

// crashThenResume runs until the tool "crashes" the process (cancels the ctx
// before its effect lands), then recovers through RecoveryService like a restart.
func crashThenResume(t *testing.T, idempotent bool) (store *SQLiteRunEventStore, run RunID, calls, effects *atomic.Int32, lastToolMsg *atomic.Value, rs *RecoveryService) {
	t.Helper()
	calls, effects, lastToolMsg = new(atomic.Int32), new(atomic.Int32), new(atomic.Value)
	srv := fakeLLM(calls, lastToolMsg)
	t.Cleanup(srv.Close)
	var err error
	store, err = NewSQLiteRunEventStoreDefault(filepath.Join(t.TempDir(), "j.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	ctx, crash := context.WithCancel(context.Background())
	var attempts atomic.Int32
	touch := Tool{Name: "touch", Description: "t", Parameters: map[string]any{"type": "object"}, Risk: RiskSafe, Idempotent: idempotent,
		Run: func(c context.Context, _ map[string]any) (string, error) {
			if attempts.Add(1) == 1 {
				crash()
				<-c.Done()
				return "", c.Err()
			}
			effects.Add(1)
			return "ok", nil
		}}

	run = RunID("run-1")
	_, err = newTestLoop(t, store, srv.URL, touch).RunWithID(ctx, "touch it", run)
	if err != context.Canceled {
		t.Fatalf("first run: want context.Canceled, got %v", err)
	}
	if got := countType(t, store, run, RunEventRunCompleted) + countType(t, store, run, RunEventRunFailed); got != 0 {
		t.Fatalf("interrupted run must stay open, got %d terminal events", got)
	}

	cfg := DefaultRecoveryConfig()
	cfg.WorkerID, cfg.Tools = "w2", NewRegistry(touch)
	rs = NewRecoveryService(store, NewCheckpointManager(store, DefaultCheckpointConfig()), cfg)
	rs.SetRunHandler(func(ctx context.Context, id RunID, snap *Snapshot, _ uint64) error {
		_, err := newTestLoop(t, store, srv.URL, touch).Resume(ctx, id, snap)
		return err
	})
	return
}

func TestResumeReplaysLLMAndRerunsIdempotentTool(t *testing.T) {
	store, run, calls, effects, _, rs := crashThenResume(t, true)
	if err := rs.RecoverNow(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	info, _ := store.GetRunInfo(context.Background(), run)
	if info.Status != RunStatusCompleted {
		t.Fatalf("status = %s, want completed (%s)", info.Status, info.LastError)
	}
	if calls.Load() != 2 { // step 1 came from the journal, not the model
		t.Errorf("LLM calls = %d, want 2", calls.Load())
	}
	if effects.Load() != 1 {
		t.Errorf("tool effects = %d, want exactly 1", effects.Load())
	}
	if n := countType(t, store, run, RunEventLLMCallCompleted); n != 2 {
		t.Errorf("LLM_CALL_COMPLETED = %d, want 2 (one per step)", n)
	}
	if n := countType(t, store, run, RunEventToolCallCompleted); n != 1 {
		t.Errorf("TOOL_CALL_COMPLETED = %d, want 1", n)
	}
}

func TestResumeNonIdempotentToolNeedsReviewThenFails(t *testing.T) {
	store, run, calls, effects, lastToolMsg, rs := crashThenResume(t, false)
	if err := rs.RecoverNow(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	info, _ := store.GetRunInfo(context.Background(), run)
	if info.Status != RunStatusNeedsReview || effects.Load() != 0 {
		t.Fatalf("status = %s, effects = %d; want needs_review with no re-run", info.Status, effects.Load())
	}

	failed, err := rs.FailInterruptedTools(context.Background(), run)
	if err != nil || len(failed) != 1 || failed[0] != "touch" {
		t.Fatalf("FailInterruptedTools = %v, %v", failed, err)
	}
	if err := rs.RecoverNow(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	info, _ = store.GetRunInfo(context.Background(), run)
	if info.Status != RunStatusCompleted {
		t.Fatalf("status = %s, want completed (%s)", info.Status, info.LastError)
	}
	if effects.Load() != 0 || calls.Load() != 2 {
		t.Errorf("effects = %d (want 0), LLM calls = %d (want 2)", effects.Load(), calls.Load())
	}
	if s, _ := lastToolMsg.Load().(string); !strings.Contains(s, "interrupted by restart") {
		t.Errorf("model saw tool result %q, want the journaled interruption error", s)
	}
}
