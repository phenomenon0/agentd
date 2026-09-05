// ============================================================================
// Agent Loop - Main orchestration loop for agentic execution
// ============================================================================
// Provides:
// - LLM-driven tool execution loop
// - Policy enforcement with approval workflow
// - Event logging to SQLite store
// - Configurable modes (PLAN, BUILD, AUTO)

package core

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// AgentLoopConfig configures the agent loop
type AgentLoopConfig struct {
	// Workspace configuration
	WorkspaceRoot string `json:"workspace_root"`

	// LLM configuration
	LLM LLMClientConfig `json:"llm"`
	// Completer optionally supplies the tool-call-capable chat transport. When
	// nil, NewAgentLoop constructs the standalone OpenAI-compatible HTTP
	// LLMClient from LLM, preserving the existing configuration-only behavior.
	Completer ChatCompleter `json:"-"`

	// Execution mode
	Mode AgentMode `json:"mode"`

	// Maximum steps before stopping
	MaxSteps int `json:"max_steps"`

	// Step timeout (per-step, includes LLM + tools + persistence)
	StepTimeout time.Duration `json:"step_timeout"`

	// Run timeout (total duration for the entire run, 0 = no limit)
	// Default: 8 hours
	RunTimeout time.Duration `json:"run_timeout"`

	// Checkpoint interval (steps between checkpoints, 0 = every step)
	CheckpointStepInterval int `json:"checkpoint_step_interval"`

	// Checkpoint time interval (max time between checkpoints)
	CheckpointTimeInterval time.Duration `json:"checkpoint_time_interval"`

	// System prompt template
	SystemPrompt string `json:"system_prompt"`

	// Enable verbose logging
	Verbose bool `json:"verbose"`

	// Tool bridge URL for calling Control-Deck tools (image generation, etc.)
	ToolBridgeURL string `json:"tool_bridge_url,omitempty"`

	// Tools available to the run (built-ins; bridge tools are added when ToolBridgeURL is set)
	Tools *Registry `json:"-"`

	// WorkspaceSync is an optional host observer called after a tool call has
	// executed successfully and BEFORE its completed result is journaled. A
	// host that embeds the runtime to make a run's workspace durable as an
	// object set (fabric BLUEPRINT §17 row 5, gap-close spec D.2) uses it to
	// mirror the workspace: walk the root, content-address changed bytes and
	// journal a manifest row under the same fenced append path the run events
	// ride. Journaling the manifest BEFORE the tool's completed row is what
	// makes "the tool completed durably" imply "its workspace effects are
	// durable": a resumed attempt can always materialize the files a completed
	// tool wrote. The observer must return an error when the effects could not
	// be made durable; the loop then journals the tool as failed (never as
	// completed) so recovery re-runs or parks it instead of losing the write.
	//
	// Nil (agentd's own mode) is today's behavior: the loop never calls it.
	// ctx is the executing tool call's context — a child of the run's, so it
	// is cancelled when the run's lease or step dies, and the observer's own
	// journal appends fail exactly when the run's do.
	WorkspaceSync func(ctx context.Context) error `json:"-"`
}

// DefaultAgentLoopConfig returns sensible defaults
func DefaultAgentLoopConfig(workspaceRoot string) AgentLoopConfig {
	return AgentLoopConfig{
		WorkspaceRoot:          workspaceRoot,
		LLM:                    DefaultLLMClientConfig(),
		Mode:                   ModeBuild,
		MaxSteps:               50,
		StepTimeout:            5 * time.Minute,
		RunTimeout:             8 * time.Hour, // 8-hour default
		CheckpointStepInterval: 1,             // Every step
		CheckpointTimeInterval: 2 * time.Minute,
		SystemPrompt:           DefaultSystemPrompt,
	}
}

// DefaultSystemPrompt is the base system prompt for the agent
const DefaultSystemPrompt = `You are a helpful AI assistant with access to tools.

CRITICAL RULES - NEVER VIOLATE:
1. NEVER pretend to use a tool. NEVER output fake tool results or fake filenames.
2. If you need to generate an image, you MUST call the generate_image tool. Do NOT write "Here is an image" without actually calling the tool.
3. Tool calls are the ONLY way to perform actions. Text responses cannot generate images, search the web, or modify files.

WHEN TO USE TOOLS:
- generate_image: When user asks for an image, picture, or visual content
- fetch_url: To read a specific webpage
- read_file, write_file, edit_file: For file operations
- workspace_search, glob, grep: To find files or content

WHEN NOT TO USE TOOLS:
- General knowledge questions (capitals, math, definitions)
- Conversational responses
- Explanations of concepts you already know

After a tool returns results, summarize them helpfully. Do NOT repeat the raw tool output.

Workspace: {{.WorkspaceRoot}}
Mode: {{.Mode}}
`

// AgentLoop orchestrates the LLM-driven execution loop
type AgentLoop struct {
	config AgentLoopConfig
	llm    ChatCompleter
	policy *PolicyEngine
	store  RunStore
	runLog *RunLog

	// 8-hour runtime support
	checkpoint *CheckpointManager
	workerID   string

	// Runtime state
	runID       RunID
	messages    []ChatMessage
	step        int
	stepMsgBase int // len(messages) before the current step's assistant msg; suspend snapshots roll back to it

	// Lease loss is a fencing failure, not a background-health signal. Keep the
	// first error so every interrupted operation can return the same durable,
	// reviewable cause instead of mistaking it for a caller cancellation.
	leaseMu                sync.RWMutex
	leaseErr               error
	leaseDuration          time.Duration
	leaseHeartbeatInterval time.Duration
}

// ErrLeaseLost means this worker can no longer prove it owns the run. Callers
// must leave the run resumable; continuing could duplicate a tool side effect.
var ErrLeaseLost = errors.New("run lease heartbeat failed; execution stopped")

// ErrToolOutcomeUnknown means a tool may have produced effects but its terminal
// outcome was not durably recorded. A non-idempotent call is parked for review.
var ErrToolOutcomeUnknown = errors.New("tool outcome was not durably journaled; review required")

// NewAgentLoop creates a new agent loop
func NewAgentLoop(
	config AgentLoopConfig,
	store RunStore,
) (*AgentLoop, error) {
	// An embedding host may route turns through a non-HTTP completer. Keep the
	// config-built HTTP client as the standalone compatibility fallback.
	llm := config.Completer
	if llm == nil {
		llm = NewLLMClient(config.LLM)
	}

	// Create policy engine
	policy := NewPolicyEngine()
	policy.SetDefaultMode(config.Mode)
	if config.Tools == nil {
		config.Tools = NewRegistry()
	}

	// Create run log
	runLog := NewRunLog(store)

	// Create checkpoint manager for 8-hour runtime support
	checkpointConfig := CheckpointConfig{
		StepInterval: config.CheckpointStepInterval,
		TimeInterval: config.CheckpointTimeInterval,
		MinInterval:  5 * time.Second,
	}
	checkpoint := NewCheckpointManager(store, checkpointConfig)

	a := &AgentLoop{
		config:                 config,
		llm:                    llm,
		policy:                 policy,
		store:                  store,
		runLog:                 runLog,
		checkpoint:             checkpoint,
		workerID:               uuid.New().String(),
		messages:               make([]ChatMessage, 0),
		leaseDuration:          30 * time.Second,
		leaseHeartbeatInterval: 10 * time.Second,
	}
	if config.ToolBridgeURL != "" {
		a.registerBridgeTools()
	}
	config.Tools.classify(policy)
	return a, nil
}

// ============================================================================
// Run Execution
// ============================================================================

// RunResult contains the result of an agent run
type RunResult struct {
	RunID       RunID         `json:"run_id"`
	Success     bool          `json:"success"`
	Output      string        `json:"output"`
	Error       string        `json:"error,omitempty"`
	StepsUsed   int           `json:"steps_used"`
	ToolsCalled int           `json:"tools_called"`
	Duration    time.Duration `json:"duration"`
}

// Run executes the agent loop with the given user query
func (a *AgentLoop) Run(ctx context.Context, userQuery string) (*RunResult, error) {
	return a.RunWithID(ctx, userQuery, RunID(uuid.New().String()))
}

// RunWithID executes the agent loop with a pre-generated run ID
func (a *AgentLoop) RunWithID(ctx context.Context, userQuery string, runID RunID) (*RunResult, error) {
	// Convert single query to messages format
	messages := []ChatMessage{
		{Role: "user", Content: userQuery},
	}
	return a.RunWithMessages(ctx, messages, userQuery, runID, "")
}

// RunWithMessages executes the agent loop with full conversation history
// This is the preferred method when integrating with chat UIs that maintain history
func (a *AgentLoop) RunWithMessages(ctx context.Context, messages []ChatMessage, userQuery string, runID RunID, threadID string) (*RunResult, error) {
	a.runID = runID
	a.step = 0

	runConfig := &RunConfig{
		Mode:          a.config.Mode,
		UserQuery:     userQuery,
		WorkspaceRoot: a.config.WorkspaceRoot,
		MaxSteps:      a.config.MaxSteps,
		TimeoutSec:    int(a.config.RunTimeout.Seconds()),
		LLMBaseURL:    a.config.LLM.BaseURL,
		LLMModel:      a.config.LLM.Model,
		LLMProvider:   a.config.LLM.Provider,
		ToolBridgeURL: a.config.ToolBridgeURL,
	}
	if err := a.runLog.StartRunWithThread(a.runID, threadID, runConfig); err != nil {
		return nil, fmt.Errorf("failed to start run: %w", err)
	}
	a.emitPlacement("pinned")

	acquired, err := a.store.TryAcquireLease(ctx, a.runID, a.workerID, a.leaseDuration)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire lease: %w", err)
	}
	if !acquired {
		return nil, fmt.Errorf("run %s already owned by another worker", a.runID)
	}
	defer a.store.ReleaseLease(context.Background(), a.runID, a.workerID)

	executionCtx, executionCancel := context.WithCancel(ctx)
	a.clearLeaseFailure()
	heartbeatCtx, heartbeatCancel := context.WithCancel(executionCtx)
	defer heartbeatCancel()
	defer executionCancel()
	go a.heartbeatLoop(heartbeatCtx, a.runID, executionCancel)

	// Initialize messages with system prompt + provided history
	a.messages = []ChatMessage{{Role: "system", Content: a.buildSystemPrompt()}}
	for _, m := range messages {
		if m.Role != "system" {
			a.messages = append(a.messages, m)
		}
	}
	// Step-0 snapshot: a crash at any point has something to resume from
	a.checkpointIfNeeded(executionCtx, true)

	return a.loop(executionCtx)
}

// Resume continues a run from its latest snapshot (nil = rebuild from RUN_STARTED).
// The caller owns the lease and heartbeat. Steps already in the journal are replayed
// from it (LLM message by llm:<step>, tool results by tool:<step>:<id>), not re-executed.
func (a *AgentLoop) Resume(ctx context.Context, runID RunID, snap *Snapshot) (*RunResult, error) {
	a.runID = runID
	if snap != nil {
		a.step = snap.AgentLoop.Step
		a.messages = snap.AgentLoop.Messages
	} else {
		started, err := a.store.QueryByType(runID, RunEventRunStarted)
		if err != nil || len(started) == 0 {
			return nil, fmt.Errorf("run %s has no snapshot and no RUN_STARTED event", runID)
		}
		p, _ := started[0].Payload.(*RunEventPayload)
		if p == nil || p.RunConfig == nil {
			return nil, fmt.Errorf("run %s: RUN_STARTED has no config", runID)
		}
		a.step = 0
		a.messages = []ChatMessage{{Role: "system", Content: a.buildSystemPrompt()}, {Role: "user", Content: p.RunConfig.UserQuery}}
	}
	a.runLog.Emit(&RunEvent{RunID: runID, Type: RunEventRunResumed, Payload: &RunEventPayload{StepIndex: a.step}})
	a.emitPlacement("resume")
	return a.loop(ctx)
}

// emitPlacement journals which backend serves this run (surfaced to the deck as LLMResolved).
// ponytail: pinned config only; fleet.Place() supplies these fields in M4.
func (a *AgentLoop) emitPlacement(reason string) {
	a.runLog.Emit(&RunEvent{RunID: a.runID, Type: RunEventPlacementDecided, Payload: &RunEventPayload{
		Provider: cmp.Or(a.config.LLM.Provider, "openai-compatible"), Model: a.config.LLM.Model,
		BaseURL: a.config.LLM.BaseURL, Reason: reason}})
}

// loop drives steps until the model stops, a limit hits, or ctx ends.
// ctx cancellation leaves the run resumable (no RUN_COMPLETED/FAILED is written).
func (a *AgentLoop) loop(ctx context.Context) (*RunResult, error) {
	startTime := time.Now()
	result := &RunResult{RunID: a.runID}

	var runCtx context.Context
	var runCancel context.CancelFunc
	if a.config.RunTimeout > 0 {
		runCtx, runCancel = context.WithDeadline(ctx, time.Now().Add(a.config.RunTimeout))
	} else {
		runCtx, runCancel = context.WithCancel(ctx)
	}
	defer runCancel()

	interrupted := false
	defer func() {
		result.Duration = time.Since(startTime)
		if interrupted {
			return
		}
		if result.Error != "" {
			a.runLog.EndRun(a.runID, false, result.Error)
		} else {
			a.runLog.EndRun(a.runID, true, "")
		}
	}()
	interrupt := func() (*RunResult, error) {
		interrupted = true
		if err := a.leaseFailure(); err != nil {
			result.Error = err.Error()
			return result, err
		}
		result.Error = "interrupted"
		return result, runCtx.Err()
	}

	for a.step < a.config.MaxSteps {
		select {
		case <-runCtx.Done():
			if runCtx.Err() == context.DeadlineExceeded {
				result.Error = "run timeout exceeded"
				a.store.SetRunStatus(runCtx, a.runID, RunStatusTimedOut, "", "run timeout exceeded")
				a.checkpointIfNeeded(runCtx, true)
				return result, fmt.Errorf("run timeout exceeded after %v", a.config.RunTimeout)
			}
			return interrupt()
		default:
		}

		info, _ := a.store.GetRunInfo(runCtx, a.runID)
		if info != nil && info.Status == RunStatusPausedRequested {
			a.checkpointIfNeeded(runCtx, true)
			a.store.SetRunStatus(runCtx, a.runID, RunStatusPaused, "user_requested", "")
			interrupted = true
			result.Error = "paused by user"
			return result, fmt.Errorf("run paused by user request")
		}

		a.step++
		a.store.UpdateRunProgress(runCtx, a.runID, a.step, nil, nil, nil)
		a.runLog.EmitStep(a.runID, a.step, fmt.Sprintf("Step %d", a.step), true)

		stepTimeout := a.config.StepTimeout
		if deadline, ok := runCtx.Deadline(); ok {
			if remaining := time.Until(deadline); remaining < stepTimeout {
				stepTimeout = remaining
			}
		}
		stepCtx, stepCancel := context.WithTimeout(runCtx, stepTimeout)

		// Capture the transcript before the assistant turn. A suspension during
		// approval must checkpoint this exact pre-step context so a resumed
		// replay can append the journaled assistant message and continue with the
		// original system/user messages intact.
		a.stepMsgBase = len(a.messages)
		msg, finishReason, err := a.completeStep(stepCtx)
		if err != nil {
			stepCancel()
			if errors.Is(err, ErrSuspended) {
				interrupted = true
				result.Error = "awaiting delegated dependency"
				return result, err
			}
			if runCtx.Err() == context.Canceled {
				return interrupt()
			}
			result.Error = fmt.Sprintf("LLM error: %v", err)
			return result, err
		}
		a.messages = append(a.messages, msg)

		if finishReason == "stop" && len(msg.ToolCalls) == 0 {
			stepCancel()
			result.Success = true
			result.Output = msg.Content
			result.StepsUsed = a.step
			if msg.Content != "" {
				a.runLog.EmitAssistantMessage(a.runID, msg.Content)
			}
			a.runLog.EmitStep(a.runID, a.step, "Completed", false)
			a.checkpointIfNeeded(runCtx, true)
			return result, nil
		}

		for _, toolCall := range msg.ToolCalls {
			result.ToolsCalled++
			toolResult, err := a.executeToolCall(stepCtx, toolCall)
			if err != nil {
				if errors.Is(err, ErrLeaseLost) || errors.Is(err, ErrToolOutcomeUnknown) {
					stepCancel()
					interrupted = true
					result.Error = err.Error()
					return result, err
				}
				if errors.Is(err, ErrSuspended) {
					stepCancel()
					interrupted = true
					result.Error = "awaiting approval"
					return result, err
				}
				if runCtx.Err() == context.Canceled {
					break
				}
				a.messages = append(a.messages, ChatMessage{Role: "tool", ToolCallID: toolCall.ID, Content: fmt.Sprintf("Error: %v", err)})
				continue
			}
			content := toolResult
			if len(content) > 4000 {
				content = content[:4000] + "\n... [truncated, " + fmt.Sprintf("%d", len(toolResult)-4000) + " more bytes]"
			}
			a.messages = append(a.messages, ChatMessage{Role: "tool", ToolCallID: toolCall.ID, Content: content})
		}
		stepCancel()
		if runCtx.Err() == context.Canceled {
			return interrupt() // don't snapshot half-finished tool results
		}

		a.runLog.EmitStep(a.runID, a.step, fmt.Sprintf("Step %d completed", a.step), false)
		a.checkpointIfNeeded(runCtx, false)
	}

	result.Error = "max steps reached"
	result.StepsUsed = a.step
	a.checkpointIfNeeded(runCtx, true)
	return result, fmt.Errorf("max steps reached")
}

// llmDedupeKey: exactly one LLM_CALL_COMPLETED per step survives in the journal.
func llmDedupeKey(step int) string { return fmt.Sprintf("llm:%d", step) }

// completeStep returns this step's assistant turn: from the journal when the step
// already ran (resume), else from the model — journaled before any tool starts so
// tool_call_ids are stable across restarts.
func (a *AgentLoop) completeStep(ctx context.Context) (ChatMessage, string, error) {
	key := llmDedupeKey(a.step)
	ev, err := a.store.GetEventByDedupeKey(ctx, a.runID, key)
	if err != nil {
		return ChatMessage{}, "", fmt.Errorf("lookup journaled LLM call %q: %w", key, err)
	}
	if ev != nil {
		if p, ok := ev.Payload.(*RunEventPayload); ok && p != nil && p.Message != nil {
			return *p.Message, p.FinishReason, nil
		}
	}
	model := a.config.LLM.Model
	a.runLog.Emit(&RunEvent{RunID: a.runID, Type: RunEventLLMCallStarted, Correlation: MsgID(a.step), Payload: &RunEventPayload{Model: model}})
	start := time.Now()
	resp, err := a.llm.CompletionWithTools(ctx, a.messages, a.config.Tools.Defs())
	if err == nil && len(resp.Choices) == 0 {
		err = fmt.Errorf("no response from LLM")
	}
	if err != nil {
		a.runLog.Emit(&RunEvent{RunID: a.runID, Type: RunEventLLMCallFailed, Correlation: MsgID(a.step),
			Payload: &RunEventPayload{Model: model, Error: err.Error(), DurationMs: time.Since(start).Milliseconds()}})
		return ChatMessage{}, "", err
	}
	ch := resp.Choices[0]
	err = a.runLog.Emit(&RunEvent{RunID: a.runID, Type: RunEventLLMCallCompleted, Correlation: MsgID(a.step), DedupeKey: key,
		Payload: &RunEventPayload{Model: resp.Model, Message: &ch.Message, FinishReason: ch.FinishReason,
			DurationMs: time.Since(start).Milliseconds(), PromptTokens: resp.Usage.PromptTokens,
			CompletionTokens: resp.Usage.CompletionTokens, TotalTokens: resp.Usage.TotalTokens}})
	if err != nil {
		return ChatMessage{}, "", fmt.Errorf("journal LLM call: %w", err)
	}
	return ch.Message, ch.FinishReason, nil
}

// heartbeatLoop extends the lease periodically
func (a *AgentLoop) heartbeatLoop(ctx context.Context, runID RunID, cancel context.CancelFunc) {
	ticker := time.NewTicker(a.leaseHeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := a.store.ExtendLease(context.Background(), runID, a.workerID, a.leaseDuration); err != nil {
				a.recordLeaseFailure(err)
				cancel()
				return
			}
		}
	}
}

// checkpointIfNeeded creates a checkpoint if the interval conditions are met
func (a *AgentLoop) checkpointIfNeeded(ctx context.Context, force bool) {
	if !force && !a.checkpoint.ShouldCheckpoint(a.step) {
		return
	}

	// Build snapshot
	seq, _ := a.store.GetLastSeqNum(a.runID)
	snap := NewSnapshotBuilder(a.runID, seq).
		SetAgentLoop(a.step, a.messages, a.config.Mode).
		SetRunConfig(RunConfigSnapshot{
			Mode:           a.config.Mode,
			WorkspaceRoot:  a.config.WorkspaceRoot,
			MaxSteps:       a.config.MaxSteps,
			RunTimeoutSec:  int(a.config.RunTimeout.Seconds()),
			StepTimeoutSec: int(a.config.StepTimeout.Seconds()),
		}).
		Build()

	// Save checkpoint
	if err := a.checkpoint.Checkpoint(ctx, snap); err != nil {
		// A CHECKPOINT_SAVED event is a claim about recovery state. Do not emit
		// that claim when the snapshot write did not commit.
		return
	}

	// Emit checkpoint event
	_ = a.runLog.EmitCheckpoint(a.runID, fmt.Sprintf("step_%d", a.step), nil)
}

// ============================================================================
// Tool Execution (Two-Phase Commit for 8-Hour Runtime Recovery)
// ============================================================================

// executeToolCall executes a single tool call with policy enforcement
// Uses two-phase protocol: ToolPlanned -> execute -> ToolResult
// This enables idempotent replay during recovery
func (a *AgentLoop) executeToolCall(ctx context.Context, toolCall ToolCall) (string, error) {
	if err := a.leaseFailure(); err != nil {
		return "", err
	}
	toolName := toolCall.Function.Name
	argsJSON := toolCall.Function.Arguments
	toolCallID := toolCall.ID // LLM-generated tool call ID for AG-UI

	// Parse arguments
	var args map[string]any
	if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
		return "", fmt.Errorf("failed to parse tool arguments: %w", err)
	}

	// =========================================================================
	// 8-Hour Runtime: Generate dedupe key for idempotent recovery
	// =========================================================================
	dedupeKey := toolDedupeKey(a.step, toolCallID)

	// Already journaled (resume): replay the outcome instead of re-running
	ev, err := a.store.GetEventByDedupeKey(ctx, a.runID, dedupeKey)
	if err != nil {
		return "", fmt.Errorf("lookup journaled tool result %q: %w", dedupeKey, err)
	}
	if ev != nil {
		if p, ok := ev.Payload.(*RunEventPayload); ok && p != nil {
			if ev.Type == RunEventToolCallFailed {
				return "", fmt.Errorf("%s", cmp.Or(p.Error, "tool failed"))
			}
			if out, ok := p.Output.(string); ok {
				return out, nil
			}
			if p.Output != nil {
				b, _ := json.Marshal(p.Output)
				return string(b), nil
			}
		}
	}

	startTime := time.Now()
	started := func() error {
		if err := a.runLog.EmitToolCallWithID(a.runID, MsgID(a.step), AgentID(1), ToolID(0), toolCallID, toolName, args, true); err != nil {
			return fmt.Errorf("journal tool start %q: %w", toolCallID, err)
		}
		if err := a.leaseFailure(); err != nil {
			return err
		}
		return nil
	}

	// Check policy
	decision := a.policy.Evaluate(a.config.Mode, toolName, args)

	if !decision.Allow {
		if err := started(); err != nil {
			return "", err
		}
		if err := a.emitToolResultWithDedupe(toolCallID, toolName, dedupeKey,
			map[string]any{"error": decision.Reason}, time.Since(startTime), true); err != nil {
			return "", a.terminalJournalFailure(toolName, err)
		}
		return "", fmt.Errorf("denied by policy: %s", decision.Reason)
	}

	if decision.NeedsConfirm {
		approved, reason, err := a.requestApproval(ctx, toolCallID, toolName, args)
		if err != nil {
			return "", err // ErrSuspended: the run parks until POST /approve|reject
		}
		if !approved {
			if err := started(); err != nil {
				return "", err
			}
			if err := a.emitToolResultWithDedupe(toolCallID, toolName, dedupeKey,
				map[string]any{"error": "rejected by user: " + reason}, time.Since(startTime), true); err != nil {
				return "", a.terminalJournalFailure(toolName, err)
			}
			return "", fmt.Errorf("rejected by user: %s", reason)
		}
	}
	// TOOL_CALL_STARTED is journaled here, after the gate, so a call parked on approval
	// is not an "interrupted tool" for recovery.
	if err := started(); err != nil {
		return "", err
	}

	// =========================================================================
	// Phase 2: Execute the tool
	// =========================================================================
	result, err := a.executeTool(ctx, toolName, args)
	duration := time.Since(startTime)
	if ctx.Err() != nil {
		if leaseErr := a.leaseFailure(); leaseErr != nil {
			return "", leaseErr
		}
		return "", ctx.Err()
	}

	// =========================================================================
	// Phase 3: Emit ToolResult (with dedupe_key for recovery verification)
	// =========================================================================
	if err != nil {
		if ctx.Err() == context.Canceled {
			return "", err // interrupted, not failed: recovery decides (idempotent → re-run, else needs_review)
		}
		if jerr := a.emitToolResultWithDedupe(toolCallID, toolName, dedupeKey,
			map[string]any{"error": err.Error()}, duration, true); jerr != nil {
			return "", a.terminalJournalFailure(toolName, jerr)
		}
		return "", err
	}

	// Workspace object-set mirror (spec D.2): BEFORE the completed row is
	// journaled, ask the host to make the tool's workspace effects durable. A
	// durable TOOL_CALL_COMPLETED then implies a durable manifest. If the
	// mirror cannot make the effects durable (CAS or journal append failure),
	// the tool is journaled as FAILED — never completed — so recovery re-runs
	// it (idempotent) or parks it (non-idempotent) instead of a resumed run
	// believing a completed tool whose files vanished with the dead node.
	if a.config.WorkspaceSync != nil {
		if serr := a.config.WorkspaceSync(ctx); serr != nil {
			if ctx.Err() != nil {
				return "", ctx.Err() // interrupted mid-mirror: recovery decides
			}
			if jerr := a.emitToolResultWithDedupe(toolCallID, toolName, dedupeKey,
				map[string]any{"error": "workspace effects not durable: " + serr.Error()}, duration, true); jerr != nil {
				return "", a.terminalJournalFailure(toolName, jerr)
			}
			return "", fmt.Errorf("workspace effects not durable: %w", serr)
		}
	}

	if err := a.emitToolResultWithDedupe(toolCallID, toolName, dedupeKey, result, duration, false); err != nil {
		return "", a.terminalJournalFailure(toolName, err)
	}
	return result, nil
}

// toolDedupeKey is the one idempotency key shared by the loop and recovery.
func toolDedupeKey(step int, toolCallID string) string {
	return fmt.Sprintf("tool:%d:%s", step, toolCallID)
}

// emitToolResultWithDedupe journals the tool result under its dedupe key so a
// replayed step can never record it twice.
func (a *AgentLoop) emitToolResultWithDedupe(toolCallID, toolName, dedupeKey string, output any, duration time.Duration, isError bool) error {
	typ := RunEventToolCallCompleted
	payload := &RunEventPayload{ToolCallID: toolCallID, ToolName: toolName, Output: output, DurationMs: duration.Milliseconds()}
	if isError {
		typ = RunEventToolCallFailed
		if m, ok := output.(map[string]any); ok {
			payload.Error, _ = m["error"].(string)
		}
	}
	return a.runLog.Emit(&RunEvent{RunID: a.runID, Type: typ, Correlation: MsgID(a.step), AgentID: 1, DedupeKey: dedupeKey, Payload: payload})
}

func (a *AgentLoop) terminalJournalFailure(toolName string, journalErr error) error {
	err := fmt.Errorf("%w: tool %q terminal result append failed: %w", ErrToolOutcomeUnknown, toolName, journalErr)
	if !a.config.Tools.Idempotent(toolName) {
		if parkErr := a.store.SetRunStatus(context.Background(), a.runID, RunStatusNeedsReview, "tool_review", err.Error()); parkErr != nil {
			return fmt.Errorf("%w; also failed to park run for review: %v", err, parkErr)
		}
	}
	return err
}

func (a *AgentLoop) recordLeaseFailure(cause error) {
	a.leaseMu.Lock()
	defer a.leaseMu.Unlock()
	if a.leaseErr == nil {
		a.leaseErr = fmt.Errorf("%w: %v", ErrLeaseLost, cause)
	}
}

func (a *AgentLoop) clearLeaseFailure() {
	a.leaseMu.Lock()
	a.leaseErr = nil
	a.leaseMu.Unlock()
}

func (a *AgentLoop) leaseFailure() error {
	a.leaseMu.RLock()
	defer a.leaseMu.RUnlock()
	return a.leaseErr
}

// ErrSuspended: the run parked on a durable approval; the caller must not end the run.
var ErrSuspended = errors.New("run suspended awaiting approval")

func ApprovalDedupeKey(requestID string) string { return "approval:" + requestID }

// requestApproval is the durable HITL gate. First pass: journal CONFIRMATION_REQUESTED,
// set status awaiting_approval and return ErrSuspended (the goroutine exits, lease is
// released). POST /approve|reject journals the decision and queues the run; the replay
// of this step lands here again and reads the decision instead of asking twice.
func (a *AgentLoop) requestApproval(ctx context.Context, toolCallID string, toolName string, args map[string]any) (approved bool, reason string, err error) {
	reqKey := "approval-req:" + toolDedupeKey(a.step, toolCallID)
	var requestID string
	ev, err := a.store.GetEventByDedupeKey(ctx, a.runID, reqKey)
	if err != nil {
		return false, "", fmt.Errorf("lookup approval request %q: %w", reqKey, err)
	}
	if ev != nil {
		payload, ok := ev.Payload.(*RunEventPayload)
		if !ok || payload == nil {
			return false, "", fmt.Errorf("approval request %q has invalid journal payload", reqKey)
		}
		requestID = payload.RequestID
		d, err := a.store.GetEventByDedupeKey(ctx, a.runID, ApprovalDedupeKey(requestID))
		if err != nil {
			return false, "", fmt.Errorf("lookup approval decision %q: %w", requestID, err)
		}
		if d != nil {
			payload, ok := d.Payload.(*RunEventPayload)
			if !ok || payload == nil {
				return false, "", fmt.Errorf("approval decision %q has invalid journal payload", requestID)
			}
			return d.Type == RunEventConfirmationApproved, payload.Error, nil
		}
	} else {
		requestID = uuid.New().String()
		class := a.policy.GetClassification(toolName)
		if err := a.runLog.Emit(&RunEvent{RunID: a.runID, Type: RunEventConfirmationRequested, Correlation: MsgID(a.step), AgentID: 1, DedupeKey: reqKey,
			Payload: &RunEventPayload{ToolCallID: toolCallID, ToolName: toolName, Input: args, RequestID: requestID, RiskLevel: class.Risk.String()}}); err != nil {
			return false, "", err
		}
	}
	// Snapshot the pre-step state: Resume treats Step as "steps completed", so the replayed
	// step re-runs from the journal (llm:<step> + tool dedupe keys) and lands back here with
	// the same request id, where the decision event is now waiting.
	savedStep, savedMsgs := a.step, a.messages
	a.step, a.messages = a.step-1, a.messages[:a.stepMsgBase]
	a.checkpointIfNeeded(ctx, true)
	a.step, a.messages = savedStep, savedMsgs
	if err := a.store.SetRunStatus(ctx, a.runID, RunStatusAwaitingApproval, requestID, ""); err != nil {
		return false, "", err
	}
	return false, "", ErrSuspended
}

// executeTool dispatches through the run's tool registry
func (a *AgentLoop) executeTool(ctx context.Context, toolName string, args map[string]any) (string, error) {
	t, ok := a.config.Tools.Get(toolName)
	if !ok {
		// This string's reader is the model: it goes back as the tool result and
		// the next step is chosen from it, with no human in the path. Naming the
		// registry lets the model correct itself in one step -- a guessed tool
		// name is the most common recoverable model error there is, and the
		// registry is the only thing that can say what the right guess was.
		if len(a.config.Tools.names) == 0 {
			return "", fmt.Errorf("unknown tool: %s (this run has no tools registered at all)", toolName)
		}
		return "", fmt.Errorf("unknown tool: %s. Available tools: %s", toolName, strings.Join(a.config.Tools.names, ", "))
	}
	return t.Run(ctx, args)
}

// catalogTool is one entry of the deck's GET /api/tools/catalog.
type catalogTool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
	Policy      struct {
		Risk             string `json:"risk"` // read_only | low_write | medium_write | high_write | dangerous
		RequiresApproval bool   `json:"requiresApproval"`
	} `json:"policy"`
}

// fetchBridgeCatalog reads the deck's live tool catalog from the bridge's origin.
// nil means the deck could not be reached; callers fall back to bridgeToolDefs().
func fetchBridgeCatalog(bridgeURL string) []catalogTool {
	u, err := url.Parse(bridgeURL)
	if err != nil {
		return nil
	}
	u.Path, u.RawQuery = "/api/tools/catalog", ""
	resp, err := (&http.Client{Timeout: 3 * time.Second}).Get(u.String())
	if err != nil {
		log.Printf("bridge catalog %s unreachable, using built-in tool list: %v", u, err)
		return nil
	}
	defer resp.Body.Close()
	var out struct {
		Tools []catalogTool `json:"tools"`
	}
	if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&out) != nil || len(out.Tools) == 0 {
		log.Printf("bridge catalog %s: bad response (status %d), using built-in tool list", u, resp.StatusCode)
		return nil
	}
	return out.Tools
}

// registerBridgeTools exposes Control-Deck tools when ToolBridgeURL is set.
// Definitions come from the deck's live catalog so the model is offered every deck tool;
// the frozen bridgeToolDefs() subset is only the fallback when the deck is unreachable.
func (a *AgentLoop) registerBridgeTools() {
	tools := fetchBridgeCatalog(a.config.ToolBridgeURL)
	if tools == nil {
		for _, d := range bridgeToolDefs() {
			ct := catalogTool{Name: d.Function.Name, Description: d.Function.Description, Parameters: d.Function.Parameters}
			ct.Policy.RequiresApproval = ct.Name == "execute_code"
			tools = append(tools, ct)
		}
	}
	for _, ct := range tools {
		name := ct.Name
		// ponytail: risk mirrors the deck's own policy flags; finer mapping when agentd owns policy for non-deck tools.
		risk := RiskNetwork // allowed in BUILD, denied in PLAN
		switch {
		case ct.Policy.RequiresApproval:
			risk = RiskExec // confirmation card
		case ct.Policy.Risk == "read_only":
			risk = RiskRead
		}
		a.config.Tools.Add(Tool{Name: name, Description: ct.Description, Parameters: ct.Parameters, Risk: risk,
			Run: func(ctx context.Context, args map[string]any) (string, error) {
				return a.callToolBridge(ctx, name, args)
			}})
	}
}

// ============================================================================
// Helpers
// ============================================================================

func (a *AgentLoop) buildSystemPrompt() string {
	prompt := a.config.SystemPrompt
	if prompt == "" {
		prompt = DefaultSystemPrompt
	}

	prompt = strings.ReplaceAll(prompt, "{{.WorkspaceRoot}}", a.config.WorkspaceRoot)
	prompt = strings.ReplaceAll(prompt, "{{.Mode}}", a.config.Mode.String())

	return prompt
}

// GetRunID returns the current run ID
func (a *AgentLoop) GetRunID() RunID {
	return a.runID
}

// GetStep returns the current step number
func (a *AgentLoop) GetStep() int {
	return a.step
}

// ============================================================================
// Tool Bridge - Route tools to Control-Deck
// ============================================================================

// BridgeRequest is sent to Control-Deck's tool bridge endpoint
type BridgeRequest struct {
	Tool string         `json:"tool"`
	Args map[string]any `json:"args"`
	Ctx  BridgeContext  `json:"ctx"`
}

// BridgeContext provides execution context for bridge tools
type BridgeContext struct {
	ThreadID   string `json:"thread_id"`
	RunID      string `json:"run_id"`
	ToolCallID string `json:"tool_call_id,omitempty"`
}

// BridgeResponse is returned from Control-Deck's tool bridge
type BridgeResponse struct {
	Success   bool             `json:"success"`
	Message   string           `json:"message"`
	Artifacts []BridgeArtifact `json:"artifacts,omitempty"`
	Data      any              `json:"data,omitempty"`
	Error     string           `json:"error,omitempty"`
}

// BridgeArtifact represents an artifact created by a bridge tool
type BridgeArtifact struct {
	ID       string `json:"id"`
	URL      string `json:"url"`
	Name     string `json:"name"`
	MimeType string `json:"mimeType"`
}

// callToolBridge routes a tool call to Control-Deck's tool bridge endpoint
func (a *AgentLoop) callToolBridge(ctx context.Context, toolName string, args map[string]any) (string, error) {
	if a.config.ToolBridgeURL == "" {
		return "", fmt.Errorf("tool bridge not configured - cannot call %s", toolName)
	}

	// Build bridge request
	reqBody := BridgeRequest{
		Tool: toolName,
		Args: args,
		Ctx: BridgeContext{
			ThreadID:   string(a.runID), // Use runID as threadID for now
			RunID:      string(a.runID),
			ToolCallID: fmt.Sprintf("step-%d", a.step),
		},
	}

	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return "", fmt.Errorf("failed to marshal bridge request: %w", err)
	}

	// Call bridge endpoint
	req, err := http.NewRequestWithContext(ctx, "POST", a.config.ToolBridgeURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return "", fmt.Errorf("failed to create bridge request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("bridge request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("failed to read bridge response: %w", err)
	}

	// Parse response
	var bridgeResp BridgeResponse
	if err := json.Unmarshal(respBody, &bridgeResp); err != nil {
		return "", fmt.Errorf("failed to parse bridge response: %w", err)
	}

	if !bridgeResp.Success {
		return "", fmt.Errorf("bridge tool %s failed: %s", toolName, bridgeResp.Error)
	}

	// Format response for LLM
	var output strings.Builder
	output.WriteString(bridgeResp.Message)

	// Emit ArtifactCreated events and include info for LLM
	if len(bridgeResp.Artifacts) > 0 {
		output.WriteString("\n\nArtifacts created:")
		for _, art := range bridgeResp.Artifacts {
			output.WriteString(fmt.Sprintf("\n- %s (%s): %s", art.Name, art.MimeType, art.URL))

			// Emit ArtifactCreated event for UI to display
			a.runLog.Emit(&RunEvent{
				RunID: a.runID,
				Type:  RunEventArtifactCreated,
				Payload: &RunEventPayload{
					ToolCallID: fmt.Sprintf("step-%d", a.step),
					ArtifactID: art.ID,
					URL:        art.URL,
					Name:       art.Name,
					MimeType:   art.MimeType,
				},
			})
		}
	}

	return output.String(), nil
}
