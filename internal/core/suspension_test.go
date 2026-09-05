package core

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

type approvalCompleter struct{}

func (approvalCompleter) CompletionWithTools(context.Context, []ChatMessage, []ToolDef) (*ChatCompletionResponse, error) {
	return &ChatCompletionResponse{Model: "test", Choices: []Choice{{
		Message: ChatMessage{Role: "assistant", ToolCalls: []ToolCall{{
			ID: "approval-call", Type: "function",
			Function: FunctionCall{Name: "mutate", Arguments: "{}"},
		}}},
		FinishReason: "tool_calls",
	}}}, nil
}

func TestApprovalSuspensionCheckpointsPreStepTranscript(t *testing.T) {
	store, err := NewSQLiteRunEventStoreDefault(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	loop, err := NewAgentLoop(AgentLoopConfig{
		Mode: ModeBuild, MaxSteps: 1, StepTimeout: time.Second,
		Completer: approvalCompleter{},
		Tools: NewRegistry(Tool{Name: "mutate", Description: "mutate", Risk: RiskMutating,
			Parameters: map[string]any{"type": "object"}, Run: func(context.Context, map[string]any) (string, error) {
				return "mutated", nil
			}}),
	}, store)
	if err != nil {
		t.Fatal(err)
	}
	_, err = loop.RunWithID(context.Background(), "approve this", "suspend-run")
	if !errors.Is(err, ErrSuspended) {
		t.Fatalf("run error = %v, want ErrSuspended", err)
	}
	info, err := store.GetRunInfo(context.Background(), "suspend-run")
	if err != nil {
		t.Fatal(err)
	}
	if info.Status != RunStatusAwaitingApproval {
		t.Fatalf("status = %s, want awaiting_approval", info.Status)
	}
	snap, _, err := NewCheckpointManager(store, DefaultCheckpointConfig()).LoadLatest(context.Background(), "suspend-run")
	if err != nil {
		t.Fatal(err)
	}
	if snap == nil {
		t.Fatal("approval suspension did not checkpoint")
	}
	if len(snap.AgentLoop.Messages) != 2 || snap.AgentLoop.Messages[0].Role != "system" ||
		snap.AgentLoop.Messages[1].Role != "user" || snap.AgentLoop.Messages[1].Content != "approve this" {
		t.Fatalf("checkpoint transcript = %#v, want system + original user message", snap.AgentLoop.Messages)
	}
	if n := countType(t, store, "suspend-run", RunEventRunCompleted) + countType(t, store, "suspend-run", RunEventRunFailed); n != 0 {
		t.Fatalf("suspended run has %d terminal events", n)
	}
}
