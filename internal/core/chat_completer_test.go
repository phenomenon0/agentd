package core

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// scriptedCompleter is deliberately not an HTTP client. It demonstrates the
// host seam Fabric will use: the loop supplies complete tool-call context and
// consumes the full assistant turn returned by a delegated implementation.
type scriptedCompleter struct {
	calls      atomic.Int32
	seenTools  []ToolDef
	seenToolOK atomic.Bool
}

func (c *scriptedCompleter) CompletionWithTools(_ context.Context, messages []ChatMessage, tools []ToolDef) (*ChatCompletionResponse, error) {
	call := c.calls.Add(1)
	if call == 1 {
		c.seenTools = append([]ToolDef(nil), tools...)
		return &ChatCompletionResponse{Model: "delegated", Choices: []Choice{{
			Message: ChatMessage{Role: "assistant", ToolCalls: []ToolCall{{
				ID: "mark-1", Type: "function", Function: FunctionCall{Name: "mark", Arguments: "{}"},
			}}},
			FinishReason: "tool_calls",
		}}}, nil
	}
	if len(messages) > 0 && messages[len(messages)-1].Role == "tool" && messages[len(messages)-1].Content == "marked" {
		c.seenToolOK.Store(true)
	}
	return &ChatCompletionResponse{Model: "delegated", Choices: []Choice{{
		Message: ChatMessage{Role: "assistant", Content: "completed by injected completer"}, FinishReason: "stop",
	}}}, nil
}

func TestAgentLoopUsesInjectedChatCompleterForToolCalls(t *testing.T) {
	store, err := NewSQLiteRunEventStoreDefault(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	completer := &scriptedCompleter{}
	var toolCalls atomic.Int32
	loop, err := NewAgentLoop(AgentLoopConfig{
		Mode: ModeAuto, MaxSteps: 2, StepTimeout: time.Second,
		// An unusable HTTP address makes an accidental fallback obvious.
		LLM:       LLMClientConfig{BaseURL: "http://127.0.0.1:1", Model: "ignored"},
		Completer: completer,
		Tools: NewRegistry(Tool{Name: "mark", Description: "mark a result", Parameters: map[string]any{"type": "object"},
			Risk: RiskSafe, Idempotent: true,
			Run: func(context.Context, map[string]any) (string, error) {
				toolCalls.Add(1)
				return "marked", nil
			}}),
	}, store)
	if err != nil {
		t.Fatal(err)
	}

	result, err := loop.RunWithID(context.Background(), "mark it", "injected-completer")
	if err != nil {
		t.Fatal(err)
	}
	if !result.Success || result.Output != "completed by injected completer" {
		t.Fatalf("result = %+v, want injected completer's final response", result)
	}
	if got := completer.calls.Load(); got != 2 {
		t.Errorf("completer calls = %d, want 2", got)
	}
	if toolCalls.Load() != 1 || !completer.seenToolOK.Load() {
		t.Errorf("tool calls = %d, completer received tool result = %t; want one completed tool round-trip", toolCalls.Load(), completer.seenToolOK.Load())
	}
	if len(completer.seenTools) != 1 || completer.seenTools[0].Function.Name != "mark" {
		t.Errorf("completer tool defs = %+v, want the mark definition", completer.seenTools)
	}
}

func TestAgentLoopFallsBackToConfiguredHTTPChatCompleter(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodPost || r.URL.Path != "/chat/completions" {
			t.Errorf("request = %s %s, want POST /chat/completions", r.Method, r.URL.Path)
		}
		var request ChatCompletionRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
		}
		if request.Model != "http-fallback" {
			t.Errorf("model = %q, want http-fallback", request.Model)
		}
		_ = json.NewEncoder(w).Encode(ChatCompletionResponse{Model: "http-fallback", Choices: []Choice{{
			Message: ChatMessage{Role: "assistant", Content: "completed by HTTP"}, FinishReason: "stop",
		}}})
	}))
	t.Cleanup(server.Close)

	store, err := NewSQLiteRunEventStoreDefault(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	loop, err := NewAgentLoop(AgentLoopConfig{
		Mode: ModeAuto, MaxSteps: 1, StepTimeout: time.Second,
		LLM: LLMClientConfig{BaseURL: server.URL, Model: "http-fallback", Timeout: time.Second},
	}, store)
	if err != nil {
		t.Fatal(err)
	}

	result, err := loop.RunWithID(context.Background(), "answer directly", "http-fallback")
	if err != nil {
		t.Fatal(err)
	}
	if !result.Success || result.Output != "completed by HTTP" {
		t.Fatalf("result = %+v, want configured HTTP response", result)
	}
	if requests.Load() != 1 {
		t.Errorf("HTTP requests = %d, want 1", requests.Load())
	}
}
