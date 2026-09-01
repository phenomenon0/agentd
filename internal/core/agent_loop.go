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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

// AgentLoopConfig configures the agent loop
type AgentLoopConfig struct {
	// Workspace configuration
	WorkspaceRoot string `json:"workspace_root"`

	// LLM configuration
	LLM LLMClientConfig `json:"llm"`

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
	llm    *LLMClient
	policy *PolicyEngine
	broker *ApprovalBroker
	store  *SQLiteRunEventStore
	runLog *RunLog

	// 8-hour runtime support
	checkpoint *CheckpointManager
	workerID   string

	// Runtime state
	runID    RunID
	messages []ChatMessage
	step     int
}

// NewAgentLoop creates a new agent loop
func NewAgentLoop(
	config AgentLoopConfig,
	store *SQLiteRunEventStore,
	broker *ApprovalBroker,
) (*AgentLoop, error) {
	// Create LLM client
	llm := NewLLMClient(config.LLM)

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
		config:     config,
		llm:        llm,
		policy:     policy,
		broker:     broker,
		store:      store,
		runLog:     runLog,
		checkpoint: checkpoint,
		workerID:   uuid.New().String(),
		messages:   make([]ChatMessage, 0),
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
	startTime := time.Now()
	a.runID = runID
	a.step = 0

	result := &RunResult{
		RunID: a.runID,
	}

	// =========================================================================
	// 8-Hour Runtime: Create run-level context with deadline
	// =========================================================================
	var runCtx context.Context
	var runCancel context.CancelFunc
	if a.config.RunTimeout > 0 {
		runDeadline := time.Now().Add(a.config.RunTimeout)
		runCtx, runCancel = context.WithDeadline(ctx, runDeadline)
	} else {
		runCtx, runCancel = context.WithCancel(ctx)
	}
	defer runCancel()

	// =========================================================================
	// Start run first (creates the run record in the database)
	// =========================================================================
	runConfig := &RunConfig{
		Mode:          a.config.Mode,
		UserQuery:     userQuery,
		WorkspaceRoot: a.config.WorkspaceRoot,
		MaxSteps:      a.config.MaxSteps,
		TimeoutSec:    int(a.config.RunTimeout.Seconds()),
	}
	if err := a.runLog.StartRunWithThread(a.runID, threadID, runConfig); err != nil {
		return nil, fmt.Errorf("failed to start run: %w", err)
	}

	// =========================================================================
	// 8-Hour Runtime: Acquire lease for this run (now that it exists)
	// =========================================================================
	acquired, err := a.store.TryAcquireLease(runCtx, a.runID, a.workerID, 30*time.Second)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire lease: %w", err)
	}
	if !acquired {
		return nil, fmt.Errorf("run %s already owned by another worker", a.runID)
	}
	defer a.store.ReleaseLease(context.Background(), a.runID, a.workerID)

	// Start heartbeat goroutine
	heartbeatCtx, heartbeatCancel := context.WithCancel(runCtx)
	defer heartbeatCancel()
	go a.heartbeatLoop(heartbeatCtx, a.runID)

	defer func() {
		result.Duration = time.Since(startTime)
		if result.Error != "" {
			a.runLog.EndRun(a.runID, false, result.Error)
		} else {
			a.runLog.EndRun(a.runID, true, "")
		}
	}()

	// Initialize messages with system prompt + provided history
	systemPrompt := a.buildSystemPrompt()
	a.messages = []ChatMessage{
		{Role: "system", Content: systemPrompt},
	}
	// Append the conversation history (filtering out any existing system messages)
	for _, m := range messages {
		if m.Role != "system" {
			a.messages = append(a.messages, m)
		}
	}

	// Main execution loop
	for a.step < a.config.MaxSteps {
		// =====================================================================
		// 8-Hour Runtime: Check run context (timeout/cancellation)
		// =====================================================================
		select {
		case <-runCtx.Done():
			if runCtx.Err() == context.DeadlineExceeded {
				result.Error = "run timeout exceeded"
				a.store.SetRunStatus(runCtx, a.runID, RunStatusTimedOut, "", "run timeout exceeded")
				// Checkpoint before exiting
				a.checkpointIfNeeded(runCtx, true)
				return result, fmt.Errorf("run timeout exceeded after %v", a.config.RunTimeout)
			}
			result.Error = "cancelled"
			return result, runCtx.Err()
		default:
		}

		// =====================================================================
		// 8-Hour Runtime: Check for pause request
		// =====================================================================
		info, _ := a.store.GetRunInfo(runCtx, a.runID)
		if info != nil && info.Status == RunStatusPausedRequested {
			// Checkpoint and pause
			a.checkpointIfNeeded(runCtx, true)
			a.store.SetRunStatus(runCtx, a.runID, RunStatusPaused, "user_requested", "")
			result.Error = "paused by user"
			return result, fmt.Errorf("run paused by user request")
		}

		a.step++

		// Update progress
		a.store.UpdateRunProgress(runCtx, a.runID, a.step, nil, nil, nil)

		// Emit step started
		a.runLog.EmitStep(a.runID, a.step, fmt.Sprintf("Step %d", a.step), true)

		// =====================================================================
		// 8-Hour Runtime: Create step context that wraps EVERYTHING
		// Clamp to remaining run time if less than step timeout
		// =====================================================================
		stepTimeout := a.config.StepTimeout
		if deadline, ok := runCtx.Deadline(); ok {
			remaining := time.Until(deadline)
			if remaining < stepTimeout {
				stepTimeout = remaining
			}
		}
		stepCtx, stepCancel := context.WithTimeout(runCtx, stepTimeout)

		// Call LLM (under stepCtx)
		resp, err := a.llm.CompletionWithTools(stepCtx, a.messages, a.config.Tools.Defs())

		if err != nil {
			stepCancel()
			result.Error = fmt.Sprintf("LLM error: %v", err)
			return result, err
		}

		if len(resp.Choices) == 0 {
			stepCancel()
			result.Error = "no response from LLM"
			return result, fmt.Errorf("no response from LLM")
		}

		choice := resp.Choices[0]
		msg := choice.Message

		// Add assistant message to history
		a.messages = append(a.messages, msg)

		// Check if we're done
		if choice.FinishReason == "stop" && len(msg.ToolCalls) == 0 {
			stepCancel()
			result.Success = true
			result.Output = msg.Content
			result.StepsUsed = a.step

			// Emit assistant text message for AG-UI clients
			if msg.Content != "" {
				a.runLog.EmitAssistantMessage(a.runID, msg.Content)
			}

			a.runLog.EmitStep(a.runID, a.step, "Completed", false)

			// Final checkpoint
			a.checkpointIfNeeded(runCtx, true)
			return result, nil
		}

		// Process tool calls (under stepCtx)
		for _, toolCall := range msg.ToolCalls {
			result.ToolsCalled++

			// Execute tool with stepCtx (not parent ctx)
			toolResult, err := a.executeToolCall(stepCtx, toolCall)
			if err != nil {
				// Add error result to messages
				a.messages = append(a.messages, ChatMessage{
					Role:       "tool",
					ToolCallID: toolCall.ID,
					Content:    fmt.Sprintf("Error: %v", err),
				})
				continue
			}

			// Add tool result to messages (truncate if too long to save context)
			content := toolResult
			if len(content) > 4000 {
				content = content[:4000] + "\n... [truncated, " + fmt.Sprintf("%d", len(toolResult)-4000) + " more bytes]"
			}
			a.messages = append(a.messages, ChatMessage{
				Role:       "tool",
				ToolCallID: toolCall.ID,
				Content:    content,
			})
		}

		stepCancel() // Release step context after all operations

		a.runLog.EmitStep(a.runID, a.step, fmt.Sprintf("Step %d completed", a.step), false)

		// =====================================================================
		// 8-Hour Runtime: Checkpoint if needed
		// =====================================================================
		a.checkpointIfNeeded(runCtx, false)
	}

	result.Error = "max steps reached"
	result.StepsUsed = a.step

	// Final checkpoint
	a.checkpointIfNeeded(runCtx, true)
	return result, fmt.Errorf("max steps reached")
}

// heartbeatLoop extends the lease periodically
func (a *AgentLoop) heartbeatLoop(ctx context.Context, runID RunID) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := a.store.ExtendLease(context.Background(), runID, a.workerID, 30*time.Second); err != nil {
				return // Lost lease, exit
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
		// Log error but don't fail the run
		_ = err
	}

	// Emit checkpoint event
	a.runLog.EmitCheckpoint(a.runID, fmt.Sprintf("step_%d", a.step), nil)
}

// ============================================================================
// Tool Execution (Two-Phase Commit for 8-Hour Runtime Recovery)
// ============================================================================

// executeToolCall executes a single tool call with policy enforcement
// Uses two-phase protocol: ToolPlanned -> execute -> ToolResult
// This enables idempotent replay during recovery
func (a *AgentLoop) executeToolCall(ctx context.Context, toolCall ToolCall) (string, error) {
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

	// Check if this tool call was already completed (recovery scenario)
	if exists, _ := a.store.HasDedupeKey(ctx, a.runID, dedupeKey); exists {
		// Tool already executed - retrieve cached result
		event, err := a.store.GetEventByDedupeKey(ctx, a.runID, dedupeKey)
		if err == nil && event != nil && event.Type == RunEventToolCallCompleted {
			if payload, ok := event.Payload.(*RunEventPayload); ok && payload != nil {
				if output, ok := payload.Output.(string); ok {
					return output, nil
				}
				// Try to serialize output
				if payload.Output != nil {
					outputBytes, _ := json.Marshal(payload.Output)
					return string(outputBytes), nil
				}
			}
		}
		// If we can't retrieve the result, we'll re-execute (better than failing)
	}

	// =========================================================================
	// Phase 1: Emit ToolPlanned (with dedupe_key)
	// =========================================================================
	a.runLog.EmitToolCallWithID(a.runID, MsgID(a.step), AgentID(1), ToolID(0), toolCallID, toolName, args, true)

	startTime := time.Now()

	// Check policy
	decision := a.policy.Evaluate(a.config.Mode, toolName, args)

	if !decision.Allow {
		a.emitToolResultWithDedupe(toolCallID, toolName, dedupeKey,
			map[string]any{"error": decision.Reason}, time.Since(startTime), true)
		return "", fmt.Errorf("denied by policy: %s", decision.Reason)
	}

	if decision.NeedsConfirm {
		// Request approval
		approved, err := a.requestApproval(ctx, toolCallID, toolName, args)
		if err != nil {
			return "", fmt.Errorf("approval failed: %w", err)
		}
		if !approved {
			a.emitToolResultWithDedupe(toolCallID, toolName, dedupeKey,
				map[string]any{"error": "rejected by user"}, time.Since(startTime), true)
			return "", fmt.Errorf("rejected by user")
		}
	}

	// =========================================================================
	// Phase 2: Execute the tool
	// =========================================================================
	result, err := a.executeTool(ctx, toolName, args)
	duration := time.Since(startTime)

	// =========================================================================
	// Phase 3: Emit ToolResult (with dedupe_key for recovery verification)
	// =========================================================================
	if err != nil {
		a.emitToolResultWithDedupe(toolCallID, toolName, dedupeKey,
			map[string]any{"error": err.Error()}, duration, true)
		return "", err
	}

	a.emitToolResultWithDedupe(toolCallID, toolName, dedupeKey, result, duration, false)
	return result, nil
}

// toolDedupeKey is the one idempotency key shared by the loop and recovery.
func toolDedupeKey(step int, toolCallID string) string {
	return fmt.Sprintf("tool:%d:%s", step, toolCallID)
}

// emitToolResultWithDedupe journals the tool result under its dedupe key so a
// replayed step can never record it twice.
func (a *AgentLoop) emitToolResultWithDedupe(toolCallID, toolName, dedupeKey string, output any, duration time.Duration, isError bool) {
	typ := RunEventToolCallCompleted
	payload := &RunEventPayload{ToolCallID: toolCallID, ToolName: toolName, Output: output, DurationMs: duration.Milliseconds()}
	if isError {
		typ = RunEventToolCallFailed
		if m, ok := output.(map[string]any); ok {
			payload.Error, _ = m["error"].(string)
		}
	}
	a.runLog.Emit(&RunEvent{RunID: a.runID, Type: typ, Correlation: MsgID(a.step), AgentID: 1, DedupeKey: dedupeKey, Payload: payload})
}

// requestApproval requests user approval for a tool call
func (a *AgentLoop) requestApproval(ctx context.Context, toolCallID string, toolName string, args map[string]any) (bool, error) {
	if a.broker == nil {
		// No broker, auto-approve in BUILD mode
		if a.config.Mode == ModeBuild {
			return true, nil
		}
		return false, fmt.Errorf("no approval broker configured")
	}

	// Get file path if applicable
	filePath := ""
	if path, ok := args["path"].(string); ok {
		filePath = path
	}

	// Get tool classification for risk level
	class := a.policy.GetClassification(toolName)

	// Create approval request
	req := &ApprovalRequest{
		RunID:       a.runID,
		RequestID:   uuid.New().String(),
		ToolName:    toolName,
		ToolArgs:    args,
		RiskLevel:   class.Risk,
		Description: class.Description,
		FilePath:    filePath,
		CreatedAt:   time.Now(),
		Timeout:     5 * time.Minute,
	}

	// Emit confirmation requested event with tool call ID for AG-UI
	a.runLog.Emit(&RunEvent{
		RunID: a.runID,
		Type:  RunEventConfirmationRequested,
		Payload: &RunEventPayload{
			ToolCallID: toolCallID,
			ToolName:   toolName,
			Input:      args,
		},
	})

	// Block waiting for approval
	resp, err := a.broker.RequestApproval(ctx, req)
	if err != nil {
		return false, err
	}

	// Log the confirmation result
	a.runLog.EmitConfirmation(a.runID, AgentID(1), resp.Approved, resp.Reason)

	return resp.Approved, nil
}

// executeTool dispatches through the run's tool registry
func (a *AgentLoop) executeTool(ctx context.Context, toolName string, args map[string]any) (string, error) {
	t, ok := a.config.Tools.Get(toolName)
	if !ok {
		return "", fmt.Errorf("unknown tool: %s", toolName)
	}
	return t.Run(ctx, args)
}

// registerBridgeTools exposes Control-Deck tools when ToolBridgeURL is set.
func (a *AgentLoop) registerBridgeTools() {
	for _, d := range bridgeToolDefs() {
		name := d.Function.Name
		risk := RiskNetwork
		if name == "execute_code" {
			risk = RiskExec
		}
		a.config.Tools.Add(Tool{Name: name, Description: d.Function.Description, Parameters: d.Function.Parameters, Risk: risk,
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
