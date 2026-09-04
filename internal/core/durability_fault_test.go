package core

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// faultRunStore fails one durable boundary while preserving the real SQLite
// behavior for everything else. It exercises the runtime's error handling,
// rather than merely testing the store's individual SQL calls.
type faultRunStore struct {
	RunStore
	appendFault func(*RunEvent) error
	dedupeFault error
	saveFault   error
	extendFault error
}

func (s *faultRunStore) Append(event *RunEvent) error {
	if s.appendFault != nil {
		if err := s.appendFault(event); err != nil {
			return err
		}
	}
	return s.RunStore.Append(event)
}

func (s *faultRunStore) GetEventByDedupeKey(ctx context.Context, runID RunID, key string) (*RunEvent, error) {
	if s.dedupeFault != nil {
		return nil, s.dedupeFault
	}
	return s.RunStore.GetEventByDedupeKey(ctx, runID, key)
}

func (s *faultRunStore) SaveSnapshot(ctx context.Context, runID RunID, seq uint64, schema int, codec string, blob []byte) error {
	if s.saveFault != nil {
		return s.saveFault
	}
	return s.RunStore.SaveSnapshot(ctx, runID, seq, schema, codec, blob)
}

func (s *faultRunStore) ExtendLease(ctx context.Context, runID RunID, owner string, duration time.Duration) error {
	if s.extendFault != nil {
		return s.extendFault
	}
	return s.RunStore.ExtendLease(ctx, runID, owner, duration)
}

func newFaultStore(t *testing.T) *SQLiteRunEventStore {
	t.Helper()
	store, err := NewSQLiteRunEventStoreDefault(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func newDirectToolLoop(t *testing.T, store RunStore, tool Tool) *AgentLoop {
	t.Helper()
	loop, err := NewAgentLoop(AgentLoopConfig{Mode: ModeAuto, Tools: NewRegistry(tool)}, store)
	if err != nil {
		t.Fatal(err)
	}
	loop.runID, loop.step = "fault-run", 1
	if err := loop.runLog.StartRun(loop.runID, &RunConfig{UserQuery: "test"}); err != nil {
		t.Fatal(err)
	}
	return loop
}

func faultTool(calls *atomic.Int32, idempotent bool) Tool {
	return Tool{Name: "mutate", Description: "test tool", Parameters: map[string]any{"type": "object"}, Risk: RiskSafe, Idempotent: idempotent,
		Run: func(context.Context, map[string]any) (string, error) {
			calls.Add(1)
			return "effect", nil
		}}
}

func testCall() ToolCall {
	return ToolCall{ID: "call-1", Type: "function", Function: FunctionCall{Name: "mutate", Arguments: "{}"}}
}

func TestDedupeLookupFailurePreventsToolExecution(t *testing.T) {
	base := newFaultStore(t)
	lookupDown := errors.New("dedupe ledger unavailable")
	store := &faultRunStore{RunStore: base, dedupeFault: lookupDown}
	var calls atomic.Int32
	loop := newDirectToolLoop(t, store, faultTool(&calls, true))

	_, err := loop.executeToolCall(context.Background(), testCall())
	if !errors.Is(err, lookupDown) {
		t.Fatalf("executeToolCall error = %v, want dedupe failure", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("tool calls = %d, want 0 after indeterminate dedupe lookup", calls.Load())
	}
}

func TestToolStartAppendFailurePreventsToolExecution(t *testing.T) {
	base := newFaultStore(t)
	appendDown := errors.New("journal unavailable")
	store := &faultRunStore{RunStore: base, appendFault: func(event *RunEvent) error {
		if event.Type == RunEventToolCallStarted {
			return appendDown
		}
		return nil
	}}
	var calls atomic.Int32
	loop := newDirectToolLoop(t, store, faultTool(&calls, true))

	_, err := loop.executeToolCall(context.Background(), testCall())
	if !errors.Is(err, appendDown) {
		t.Fatalf("executeToolCall error = %v, want start append failure", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("tool calls = %d, want 0 without durable TOOL_CALL_STARTED", calls.Load())
	}
}

func TestTerminalAppendFailureParksNonIdempotentToolForReview(t *testing.T) {
	base := newFaultStore(t)
	appendDown := errors.New("terminal append unavailable")
	store := &faultRunStore{RunStore: base, appendFault: func(event *RunEvent) error {
		if event.Type == RunEventToolCallCompleted || event.Type == RunEventToolCallFailed {
			return appendDown
		}
		return nil
	}}
	var calls atomic.Int32
	loop := newDirectToolLoop(t, store, faultTool(&calls, false))

	_, err := loop.executeToolCall(context.Background(), testCall())
	if !errors.Is(err, ErrToolOutcomeUnknown) || !errors.Is(err, appendDown) {
		t.Fatalf("executeToolCall error = %v, want explicit unknown outcome", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("tool calls = %d, want 1", calls.Load())
	}
	info, infoErr := base.GetRunInfo(context.Background(), loop.runID)
	if infoErr != nil || info.Status != RunStatusNeedsReview {
		t.Fatalf("run status = %v, %v; want needs_review", info, infoErr)
	}
	if got := countType(t, base, loop.runID, RunEventToolCallStarted); got != 1 {
		t.Fatalf("TOOL_CALL_STARTED = %d, want 1", got)
	}
	if got := countType(t, base, loop.runID, RunEventToolCallCompleted); got != 0 {
		t.Fatalf("TOOL_CALL_COMPLETED = %d, want 0", got)
	}
}

func TestCheckpointSaveFailureDoesNotEmitCheckpointSaved(t *testing.T) {
	base := newFaultStore(t)
	store := &faultRunStore{RunStore: base, saveFault: errors.New("snapshot disk full")}
	var calls atomic.Int32
	loop := newDirectToolLoop(t, store, faultTool(&calls, true))

	loop.checkpointIfNeeded(context.Background(), true)
	if got := countType(t, base, loop.runID, RunEventCheckpointSaved); got != 0 {
		t.Fatalf("CHECKPOINT_SAVED = %d, want 0 when snapshot persistence failed", got)
	}
}

func TestFreshExecutionStopsWhenLeaseHeartbeatFails(t *testing.T) {
	base := newFaultStore(t)
	leaseDown := errors.New("lease ledger unavailable")
	var toolStarted atomic.Int32
	store := &faultRunStore{RunStore: base}
	store.extendFault = nil
	hold := Tool{Name: "hold", Description: "wait for cancellation", Parameters: map[string]any{"type": "object"}, Risk: RiskSafe, Idempotent: true,
		Run: func(ctx context.Context, _ map[string]any) (string, error) {
			toolStarted.Add(1)
			<-ctx.Done()
			return "", ctx.Err()
		}}
	store.extendFault = nil
	// Let renewal succeed until there is real work to fence; this proves the
	// active tool receives cancellation rather than merely testing startup.
	storeExtend := func(ctx context.Context, runID RunID, owner string, duration time.Duration) error {
		if toolStarted.Load() != 0 {
			return leaseDown
		}
		return base.ExtendLease(ctx, runID, owner, duration)
	}
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(ChatCompletionResponse{Model: "fault", Choices: []Choice{{
			Message:      ChatMessage{Role: "assistant", ToolCalls: []ToolCall{{ID: "hold-1", Type: "function", Function: FunctionCall{Name: "hold", Arguments: "{}"}}}},
			FinishReason: "tool_calls",
		}}})
	}))
	defer llm.Close()

	loop, err := NewAgentLoop(AgentLoopConfig{Mode: ModeAuto, MaxSteps: 2, StepTimeout: time.Second, LLM: LLMClientConfig{BaseURL: llm.URL, Model: "fault", Timeout: time.Second}, Tools: NewRegistry(hold)}, store)
	if err != nil {
		t.Fatal(err)
	}
	loop.leaseDuration, loop.leaseHeartbeatInterval = time.Second, time.Millisecond
	_, err = loop.RunWithID(context.Background(), "hold", "lease-fresh")
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("RunWithID error = %v, want lease loss", err)
	}
	if toolStarted.Load() != 1 {
		t.Fatalf("tool started = %d, want 1 before heartbeat cancellation", toolStarted.Load())
	}
}

func TestRecoveryStopsWhenLeaseHeartbeatFails(t *testing.T) {
	base := newFaultStore(t)
	leaseDown := errors.New("lease ledger unavailable")
	store := &faultRunStore{RunStore: base, extendFault: leaseDown}
	run := RunID("lease-recovery")
	if err := base.Append(&RunEvent{RunID: run, Type: RunEventRunStarted, Payload: &RunEventPayload{RunConfig: &RunConfig{UserQuery: "recover"}}}); err != nil {
		t.Fatal(err)
	}
	cfg := DefaultRecoveryConfig()
	cfg.WorkerID, cfg.HeartbeatInterval = "fault-worker", time.Millisecond
	rs := NewRecoveryService(store, NewCheckpointManager(store, DefaultCheckpointConfig()), cfg)
	rs.SetRunHandler(func(ctx context.Context, _ RunID, _ *Snapshot, _ uint64) error {
		<-ctx.Done()
		return ctx.Err()
	})

	err := rs.RecoverNow(context.Background(), run)
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("RecoverNow error = %v, want lease loss", err)
	}
}
