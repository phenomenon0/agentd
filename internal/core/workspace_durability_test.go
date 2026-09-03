package core

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The ordering this pins is the entire correctness argument for resuming a run
// on a different node, and until now it was defended by a comment.
//
// A tool runs, its files land on node A, then A dies. Node B resumes from the
// journal. If TOOL_CALL_COMPLETED were journaled before the workspace mirror
// made those files durable, B would replay the completed tool -- skipping it as
// already done, per the dedupe-key replay at the top of executeToolCall -- and
// then act on a workspace that never received the files. Silent, and wrong in
// the worst direction: the run believes work happened that did not.
//
// So a mirror failure must journal the tool as FAILED and never as completed,
// even though the tool itself succeeded. Swapping the two statements in
// executeToolCall leaves every other test in this package green.
func TestUndurableWorkspaceJournalsTheToolFailedNotCompleted(t *testing.T) {
	store, err := NewSQLiteRunEventStoreDefault(filepath.Join(t.TempDir(), "j.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	var calls, effects atomic.Int32
	var lastToolMsg atomic.Value
	srv := fakeLLM(&calls, &lastToolMsg)
	defer srv.Close()

	touch := Tool{Name: "touch", Description: "t", Parameters: map[string]any{"type": "object"},
		Risk: RiskSafe, Idempotent: true,
		Run: func(context.Context, map[string]any) (string, error) {
			effects.Add(1)
			return "wrote the file", nil
		}}

	mirrorDown := errors.New("bus object store unreachable")
	loop, err := NewAgentLoop(AgentLoopConfig{
		WorkspaceRoot: t.TempDir(), Mode: ModeAuto, MaxSteps: 5, StepTimeout: 10 * time.Second,
		LLM:   LLMClientConfig{BaseURL: srv.URL, Model: "fake", Timeout: 10 * time.Second},
		Tools: NewRegistry(touch),
		// The node can no longer make workspace effects durable -- the exact
		// situation the ordering exists for.
		WorkspaceSync: func(context.Context) error { return mirrorDown },
	}, store)
	if err != nil {
		t.Fatal(err)
	}

	// The loop itself carries on: a mirror failure is journaled as a failed tool
	// and handed back to the model like any other tool error. That is the design
	// -- recovery is what acts on it, by re-running (idempotent) or parking
	// (non-idempotent) -- so the run's own exit code proves nothing here. The
	// journal is the artifact under test.
	run := RunID("undurable")
	if _, err := loop.RunWithID(context.Background(), "touch it", run); err != nil {
		t.Logf("run ended with: %v", err)
	}
	if effects.Load() != 1 {
		t.Fatalf("tool effects = %d, want 1: the tool must actually run; it is the mirror that failed", effects.Load())
	}

	if n := countType(t, store, run, RunEventToolCallCompleted); n != 0 {
		t.Errorf("TOOL_CALL_COMPLETED = %d, want 0: a resumed run would skip this tool and act on files that never became durable", n)
	}
	failed, err := store.QueryByType(run, RunEventToolCallFailed)
	if err != nil {
		t.Fatal(err)
	}
	if len(failed) != 1 {
		t.Fatalf("TOOL_CALL_FAILED = %d, want 1", len(failed))
	}
	pl, _ := failed[0].Payload.(*RunEventPayload)
	if pl == nil || !strings.Contains(pl.Error, mirrorDown.Error()) {
		t.Errorf("journaled error = %v, want it to name why the effects were not durable (%v)", pl, mirrorDown)
	}

	// The consequence, which is the point: a resume replaying this journal must
	// re-run the tool, not trust it. This is the assertion that would catch the
	// ordering being swapped even if someone also "fixed" the counts above.
	replay := &AgentLoop{config: AgentLoopConfig{Tools: NewRegistry(touch)}, store: store, runID: run, step: int(failed[0].Correlation)}
	if _, rerr := replay.executeToolCall(context.Background(), ToolCall{
		ID: pl.ToolCallID, Type: "function", Function: FunctionCall{Name: "touch", Arguments: "{}"},
	}); rerr == nil {
		t.Error("replaying the journal reported the tool as done; a run resumed on another node would proceed on a workspace that never got the files")
	}
}
