package core

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"
)

// ============================================================================
// Run Log - Event Sourcing for Agent Runs
// ============================================================================
// This module provides:
// - RunID for tracking complete agent runs
// - Canonical event types (RUN_STARTED, STEP_STARTED, TOOL_CALL, etc.)
// - Append-only event log for audit and replay
// - Checkpoint persistence
// - Event bus for real-time subscriptions

// RunID uniquely identifies an agent run
type RunID string

const InvalidRunID RunID = ""

// RunEventType defines canonical event types for agent runs
type RunEventType string

const (
	// Run lifecycle events
	RunEventRunStarted   RunEventType = "RUN_STARTED"
	RunEventRunCompleted RunEventType = "RUN_COMPLETED"
	RunEventRunFailed    RunEventType = "RUN_FAILED"
	RunEventRunCancelled RunEventType = "RUN_CANCELLED"
	RunEventRunResumed   RunEventType = "RUN_RESUMED"

	// Step events
	RunEventStepStarted   RunEventType = "STEP_STARTED"
	RunEventStepCompleted RunEventType = "STEP_COMPLETED"
	RunEventStepFailed    RunEventType = "STEP_FAILED"

	// Tool events
	RunEventToolCallStarted   RunEventType = "TOOL_CALL_STARTED"
	RunEventToolCallCompleted RunEventType = "TOOL_CALL_COMPLETED"
	RunEventToolCallFailed    RunEventType = "TOOL_CALL_FAILED"
	RunEventToolChunkReceived RunEventType = "TOOL_CHUNK_RECEIVED"

	// File events
	RunEventFileWritten        RunEventType = "FILE_WRITTEN"
	RunEventFileRead           RunEventType = "FILE_READ"
	RunEventPatchApplied       RunEventType = "PATCH_APPLIED"
	RunEventDiagnosticsUpdated RunEventType = "DIAGNOSTICS_UPDATED"

	// LLM events
	RunEventLLMCallStarted   RunEventType = "LLM_CALL_STARTED"
	RunEventLLMCallCompleted RunEventType = "LLM_CALL_COMPLETED"
	RunEventLLMCallFailed    RunEventType = "LLM_CALL_FAILED"
	RunEventPlacementDecided RunEventType = "PLACEMENT_DECIDED" // which backend/model serves the run (AG-UI LLMResolved)

	// Text message events (AG-UI compatible)
	RunEventTextMessageStart   RunEventType = "TEXT_MESSAGE_START"
	RunEventTextMessageContent RunEventType = "TEXT_MESSAGE_CONTENT"
	RunEventTextMessageEnd     RunEventType = "TEXT_MESSAGE_END"

	// Mode events
	RunEventModeChanged           RunEventType = "MODE_CHANGED"
	RunEventConfirmationRequested RunEventType = "CONFIRMATION_REQUESTED"
	RunEventConfirmationApproved  RunEventType = "CONFIRMATION_APPROVED"
	RunEventConfirmationDenied    RunEventType = "CONFIRMATION_DENIED"

	// Checkpoint events
	RunEventCheckpointSaved RunEventType = "CHECKPOINT_SAVED"

	// Artifact events (AG-UI compatible)
	RunEventArtifactCreated RunEventType = "ArtifactCreated"
)

// knownRunEventTypes is the journal's vocabulary as a set, and it is the trust
// boundary for foreign tapes: POST /runs/{id}/events accepts only these names.
// The corpus exists to compare one task across harnesses, so an event that does
// not land in a shared vocabulary is an event nothing can be compared against --
// better refused at the door, with the list, than stored as a string no query
// will ever group on.
//
// TestEventVocabularyIsComplete keeps this in step with the const block above,
// failing in both directions, so a type added to one and not the other is a
// test failure rather than a silent 400 at someone's first foreign append.
var knownRunEventTypes = map[RunEventType]bool{
	RunEventRunStarted: true, RunEventRunCompleted: true, RunEventRunFailed: true,
	RunEventRunCancelled: true, RunEventRunResumed: true,
	RunEventStepStarted: true, RunEventStepCompleted: true, RunEventStepFailed: true,
	RunEventToolCallStarted: true, RunEventToolCallCompleted: true,
	RunEventToolCallFailed: true, RunEventToolChunkReceived: true,
	RunEventFileWritten: true, RunEventFileRead: true, RunEventPatchApplied: true,
	RunEventDiagnosticsUpdated: true,
	RunEventLLMCallStarted:     true, RunEventLLMCallCompleted: true,
	RunEventLLMCallFailed: true, RunEventPlacementDecided: true,
	RunEventTextMessageStart: true, RunEventTextMessageContent: true,
	RunEventTextMessageEnd: true,
	RunEventModeChanged:    true, RunEventConfirmationRequested: true,
	RunEventConfirmationApproved: true, RunEventConfirmationDenied: true,
	RunEventCheckpointSaved: true,
	RunEventArtifactCreated: true,
}

// IsKnownRunEventType reports whether t is in the journal's vocabulary.
func IsKnownRunEventType(t RunEventType) bool { return knownRunEventTypes[t] }

// RunEventTypeNames returns the accepted vocabulary, sorted, so a rejection can
// tell the caller what IS allowed rather than only that its guess was wrong.
func RunEventTypeNames() []string {
	names := make([]string, 0, len(knownRunEventTypes))
	for t := range knownRunEventTypes {
		names = append(names, string(t))
	}
	sort.Strings(names)
	return names
}

// RunEvent represents a single event in a run log
type RunEvent struct {
	RunID        RunID          `json:"run_id"`
	SeqNum       uint64         `json:"seq_num"` // Monotonic sequence number within run
	Type         RunEventType   `json:"type"`
	Timestamp    time.Time      `json:"timestamp"`
	Correlation  MsgID          `json:"correlation,omitempty"` // Links to messages
	Conversation ConvID         `json:"conversation,omitempty"`
	AgentID      AgentID        `json:"agent_id,omitempty"`
	ToolID       ToolID         `json:"tool_id,omitempty"`
	DedupeKey    string         `json:"dedupe_key,omitempty"` // idempotency key; UNIQUE per run when set
	Payload      any            `json:"payload,omitempty"`
	Metadata     map[string]any `json:"metadata,omitempty"`

	// RawPayload is what was actually stored, before it was narrowed into
	// RunEventPayload. Set on read only (scanEvents); ignored on write.
	//
	// A foreign harness posts its own vocabulary -- Claude Code's
	// permission_decision and hook_event_name, Hermes's environment, whatever
	// OMP turns out to carry -- and the typed struct has no field for any of
	// it. Append stores those keys verbatim, so the tape is complete on disk;
	// without this the only way back to them from Go is raw SQL, and a corpus
	// that can only be mined by leaving the language is a corpus that will be
	// mined with whatever fields someone whitelisted in 2026.
	RawPayload json.RawMessage `json:"-"`
}

// RunEventPayload contains typed event data
type RunEventPayload struct {
	// Run events
	RunConfig    *RunConfig `json:"run_config,omitempty"`
	Error        string     `json:"error,omitempty"`
	CancelReason string     `json:"cancel_reason,omitempty"`

	// Step events
	StepIndex       int    `json:"step_index,omitempty"`
	StepDescription string `json:"step_description,omitempty"`

	// Tool events
	ToolCallID string     `json:"tool_call_id,omitempty"` // LLM-generated tool call ID for AG-UI
	ToolName   string     `json:"tool_name,omitempty"`
	Input      any        `json:"input,omitempty"`
	Output     any        `json:"output,omitempty"`
	Chunk      *ToolChunk `json:"chunk,omitempty"`
	DurationMs int64      `json:"duration_ms,omitempty"`

	// File events
	Path        string `json:"path,omitempty"`
	Content     string `json:"content,omitempty"`
	SHA256      string `json:"sha256,omitempty"`
	BackupPath  string `json:"backup_path,omitempty"`
	DiffSummary string `json:"diff_summary,omitempty"`

	// LLM events
	Model            string       `json:"model,omitempty"`
	PromptTokens     int          `json:"prompt_tokens,omitempty"`
	CompletionTokens int          `json:"completion_tokens,omitempty"`
	TotalTokens      int          `json:"total_tokens,omitempty"`
	Message          *ChatMessage `json:"message,omitempty"` // LLM_CALL_COMPLETED: the assistant turn, replayed on resume
	FinishReason     string       `json:"finish_reason,omitempty"`
	Provider         string       `json:"provider,omitempty"`   // PLACEMENT_DECIDED
	BaseURL          string       `json:"base_url,omitempty"`   // PLACEMENT_DECIDED
	Reason           string       `json:"reason,omitempty"`     // PLACEMENT_DECIDED: pinned | resume
	RequestID        string       `json:"request_id,omitempty"` // CONFIRMATION_*: approval id the UI must send back
	RiskLevel        string       `json:"risk_level,omitempty"` // CONFIRMATION_REQUESTED

	// Mode events
	OldMode  AgentMode      `json:"old_mode,omitempty"`
	NewMode  AgentMode      `json:"new_mode,omitempty"`
	Decision PolicyDecision `json:"decision,omitempty"`

	// Checkpoint events
	CheckpointID string `json:"checkpoint_id,omitempty"`
	State        any    `json:"state,omitempty"`

	// Text message events (AG-UI compatible)
	MessageID string `json:"message_id,omitempty"`
	Role      string `json:"role,omitempty"` // "assistant", "user", "system"
	Delta     string `json:"delta,omitempty"`

	// Artifact events (AG-UI compatible)
	ArtifactID string `json:"artifact_id,omitempty"`
	URL        string `json:"url,omitempty"`
	Name       string `json:"name,omitempty"`
	MimeType   string `json:"mime_type,omitempty"`
}

// RunConfig describes a run's initial configuration
type RunConfig struct {
	Mode           AgentMode `json:"mode"`
	UserQuery      string    `json:"user_query"`
	InitialAgentID AgentID   `json:"initial_agent_id"`
	WorkspaceRoot  string    `json:"workspace_root"`
	TimeoutSec     int       `json:"timeout_sec,omitempty"`
	MaxSteps       int       `json:"max_steps,omitempty"`
	AllowedTools   []string  `json:"allowed_tools,omitempty"`
	DeniedTools    []string  `json:"denied_tools,omitempty"`
	// Journaled so a resume can rebuild the same loop (api key is never persisted)
	LLMBaseURL    string `json:"llm_base_url,omitempty"`
	LLMModel      string `json:"llm_model,omitempty"`
	LLMProvider   string `json:"llm_provider,omitempty"`
	ToolBridgeURL string `json:"tool_bridge_url,omitempty"`
}

// RunLog provides append-only event logging for agent runs
type RunLog struct {
	mu       sync.RWMutex
	handlers []RunEventHandler

	// Storage backend (could be file, database, etc.)
	store RunEventStore
}

// RunEventHandler processes events in real-time
type RunEventHandler func(event *RunEvent) error

// RunEventStore provides persistent storage for events
type RunEventStore interface {
	Append(event *RunEvent) error
	Query(runID RunID, fromSeq uint64, limit int) ([]*RunEvent, error)
	QueryByType(runID RunID, eventType RunEventType) ([]*RunEvent, error)
	QueryByCorrelation(correlation MsgID) ([]*RunEvent, error)
	GetLastSeqNum(runID RunID) (uint64, error)
	Close() error
}

// RunStore is the durable surface an agent runtime needs from its journal:
// the event stream (RunEventStore) plus the run-row, lease, dedupe, tail and
// snapshot operations the loop, recovery and server call. SQLiteRunEventStore
// implements it today; a ledger-backed store — agentd on fabric, fabric
// BLUEPRINT §17 row 5, NORTHSTAR.md — implements the same surface against the
// fabric's task ledger, which is why no SQLite-only semantic may leak into
// it: a store that cannot answer GetEventByDedupeKey cannot replay, one that
// cannot lease cannot fence.
type RunStore interface {
	RunEventStore
	TailChannel(ctx context.Context, runID RunID, fromSeq uint64, pollInterval time.Duration) <-chan *RunEvent
	GetRunStatus(runID RunID) (string, error)
	ListRuns(status string, limit int) ([]*RunInfo, error)
	TryAcquireLease(ctx context.Context, runID RunID, owner string, duration time.Duration) (bool, error)
	ExtendLease(ctx context.Context, runID RunID, owner string, duration time.Duration) error
	ReleaseLease(ctx context.Context, runID RunID, owner string) error
	FindRecoverableRuns(ctx context.Context) ([]RunID, error)
	GetRunInfo(ctx context.Context, runID RunID) (*RunInfo, error)
	UpdateRunProgress(ctx context.Context, runID RunID, step int, status *RunStatus, waitingReason, lastError *string) error
	SetRunStatus(ctx context.Context, runID RunID, status RunStatus, waitingReason, lastError string) error
	SaveSnapshot(ctx context.Context, runID RunID, seq uint64, schemaVersion int, codec string, blob []byte) error
	LoadLatestSnapshot(ctx context.Context, runID RunID) (seq uint64, schemaVersion int, codec string, blob []byte, err error)
	GetEventByDedupeKey(ctx context.Context, runID RunID, dedupeKey string) (*RunEvent, error)
}

// NewRunLog creates a new run log
func NewRunLog(store RunEventStore) *RunLog {
	return &RunLog{
		handlers: make([]RunEventHandler, 0),
		store:    store,
	}
}

// AddHandler registers an event handler for real-time processing
func (rl *RunLog) AddHandler(handler RunEventHandler) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	rl.handlers = append(rl.handlers, handler)
}

// Emit emits an event to the log
func (rl *RunLog) Emit(event *RunEvent) error {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	// Set timestamp if not provided
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}

	// Persist; the store assigns SeqNum
	if rl.store != nil {
		if err := rl.store.Append(event); err != nil {
			return fmt.Errorf("failed to persist event: %w", err)
		}
	}

	// Notify handlers
	for _, handler := range rl.handlers {
		go func(h RunEventHandler) {
			_ = h(event) // Ignore handler errors
		}(handler)
	}

	return nil
}

// StartRun starts a new run and emits RUN_STARTED event
func (rl *RunLog) StartRun(runID RunID, config *RunConfig) error {
	return rl.StartRunWithThread(runID, "", config)
}

// StartRunWithThread starts a new run with a thread ID for correlation
// Thread ID allows grouping multiple runs in the same conversation/session
func (rl *RunLog) StartRunWithThread(runID RunID, threadID string, config *RunConfig) error {
	metadata := map[string]any{}
	if threadID != "" {
		metadata["thread_id"] = threadID
	}

	event := &RunEvent{
		RunID:    runID,
		Type:     RunEventRunStarted,
		Payload:  &RunEventPayload{RunConfig: config},
		Metadata: metadata,
	}
	return rl.Emit(event)
}

// EndRun ends a run with completion status
func (rl *RunLog) EndRun(runID RunID, success bool, errorMsg string) error {
	eventType := RunEventRunCompleted
	payload := &RunEventPayload{}
	// Usage is summed from the journal so it survives a resume (replayed steps make no new calls).
	if calls, err := rl.store.QueryByType(runID, RunEventLLMCallCompleted); err == nil {
		for _, ev := range calls {
			if p, ok := ev.Payload.(*RunEventPayload); ok && p != nil {
				payload.PromptTokens += p.PromptTokens
				payload.CompletionTokens += p.CompletionTokens
				payload.TotalTokens += p.TotalTokens
			}
		}
	}

	if !success {
		eventType = RunEventRunFailed
		payload.Error = errorMsg
	}

	event := &RunEvent{
		RunID:   runID,
		Type:    eventType,
		Payload: payload,
	}
	return rl.Emit(event)
}

// EmitStep emits a step event
func (rl *RunLog) EmitStep(runID RunID, stepIndex int, description string, started bool) error {
	eventType := RunEventStepCompleted
	if started {
		eventType = RunEventStepStarted
	}

	event := &RunEvent{
		RunID: runID,
		Type:  eventType,
		Payload: &RunEventPayload{
			StepIndex:       stepIndex,
			StepDescription: description,
		},
	}
	return rl.Emit(event)
}

// EmitToolCall emits a tool call event
func (rl *RunLog) EmitToolCall(runID RunID, correlation MsgID, agentID AgentID, toolID ToolID, toolName string, input any, started bool) error {
	return rl.EmitToolCallWithID(runID, correlation, agentID, toolID, "", toolName, input, started)
}

// EmitToolCallWithID emits a tool call event with the LLM's tool call ID for AG-UI compatibility
func (rl *RunLog) EmitToolCallWithID(runID RunID, correlation MsgID, agentID AgentID, toolID ToolID, toolCallID string, toolName string, input any, started bool) error {
	eventType := RunEventToolCallCompleted
	if started {
		eventType = RunEventToolCallStarted
	}

	event := &RunEvent{
		RunID:       runID,
		Type:        eventType,
		Correlation: correlation,
		AgentID:     agentID,
		ToolID:      toolID,
		Payload: &RunEventPayload{
			ToolCallID: toolCallID,
			ToolName:   toolName,
			Input:      input,
		},
	}
	return rl.Emit(event)
}

// EmitToolResult emits a tool result event
func (rl *RunLog) EmitToolResult(runID RunID, correlation MsgID, agentID AgentID, toolID ToolID, output any, duration time.Duration, failed bool) error {
	return rl.EmitToolResultWithID(runID, correlation, agentID, toolID, "", output, duration, failed)
}

// EmitToolResultWithID emits a tool result event with the LLM's tool call ID for AG-UI compatibility
func (rl *RunLog) EmitToolResultWithID(runID RunID, correlation MsgID, agentID AgentID, toolID ToolID, toolCallID string, output any, duration time.Duration, failed bool) error {
	eventType := RunEventToolCallCompleted
	payload := &RunEventPayload{
		ToolCallID: toolCallID,
		Output:     output,
		DurationMs: duration.Milliseconds(),
	}

	if failed {
		eventType = RunEventToolCallFailed
	}

	event := &RunEvent{
		RunID:       runID,
		Type:        eventType,
		Correlation: correlation,
		AgentID:     agentID,
		ToolID:      toolID,
		Payload:     payload,
	}
	return rl.Emit(event)
}

// EmitToolChunk emits a tool chunk event
func (rl *RunLog) EmitToolChunk(runID RunID, correlation MsgID, agentID AgentID, toolID ToolID, chunk *ToolChunk) error {
	event := &RunEvent{
		RunID:       runID,
		Type:        RunEventToolChunkReceived,
		Correlation: correlation,
		AgentID:     agentID,
		ToolID:      toolID,
		Payload:     &RunEventPayload{Chunk: chunk},
	}
	return rl.Emit(event)
}

// EmitFileOperation emits a file operation event
func (rl *RunLog) EmitFileOperation(runID RunID, agentID AgentID, operation string, path, content, sha256, backupPath string) error {
	var eventType RunEventType
	switch operation {
	case "read":
		eventType = RunEventFileRead
	case "write":
		eventType = RunEventFileWritten
	case "patch":
		eventType = RunEventPatchApplied
	default:
		return fmt.Errorf("unknown file operation: %s", operation)
	}

	event := &RunEvent{
		RunID:   runID,
		Type:    eventType,
		AgentID: agentID,
		Payload: &RunEventPayload{
			Path:       path,
			Content:    content,
			SHA256:     sha256,
			BackupPath: backupPath,
		},
	}
	return rl.Emit(event)
}

// EmitModeChange emits a mode change event
func (rl *RunLog) EmitModeChange(runID RunID, agentID AgentID, oldMode, newMode AgentMode) error {
	event := &RunEvent{
		RunID:   runID,
		Type:    RunEventModeChanged,
		AgentID: agentID,
		Payload: &RunEventPayload{
			OldMode: oldMode,
			NewMode: newMode,
		},
	}
	return rl.Emit(event)
}

// EmitConfirmation emits a confirmation event
func (rl *RunLog) EmitConfirmation(runID RunID, agentID AgentID, requestID string, approved bool, reason string) error {
	eventType := RunEventConfirmationApproved
	if !approved {
		eventType = RunEventConfirmationDenied
	}

	event := &RunEvent{
		RunID:   runID,
		Type:    eventType,
		AgentID: agentID,
		Payload: &RunEventPayload{
			RequestID: requestID,
			Error:     reason, // Reuse error field for reason
		},
	}
	return rl.Emit(event)
}

// EmitCheckpoint emits a checkpoint event
func (rl *RunLog) EmitCheckpoint(runID RunID, checkpointID string, state any) error {
	event := &RunEvent{
		RunID: runID,
		Type:  RunEventCheckpointSaved,
		Payload: &RunEventPayload{
			CheckpointID: checkpointID,
			State:        state,
		},
	}
	return rl.Emit(event)
}

// EmitTextMessage emits AG-UI compatible text message events
func (rl *RunLog) EmitTextMessageStart(runID RunID, messageID, role string) error {
	return rl.Emit(&RunEvent{
		RunID: runID,
		Type:  RunEventTextMessageStart,
		Payload: &RunEventPayload{
			MessageID: messageID,
			Role:      role,
		},
	})
}

func (rl *RunLog) EmitTextMessageContent(runID RunID, messageID, delta string) error {
	return rl.Emit(&RunEvent{
		RunID: runID,
		Type:  RunEventTextMessageContent,
		Payload: &RunEventPayload{
			MessageID: messageID,
			Delta:     delta,
		},
	})
}

func (rl *RunLog) EmitTextMessageEnd(runID RunID, messageID string) error {
	return rl.Emit(&RunEvent{
		RunID: runID,
		Type:  RunEventTextMessageEnd,
		Payload: &RunEventPayload{
			MessageID: messageID,
		},
	})
}

// EmitAssistantMessage is a convenience method that emits start, content, and end for a complete message
func (rl *RunLog) EmitAssistantMessage(runID RunID, content string) error {
	messageID := fmt.Sprintf("msg-%d", time.Now().UnixNano())
	if err := rl.EmitTextMessageStart(runID, messageID, "assistant"); err != nil {
		return err
	}
	if err := rl.EmitTextMessageContent(runID, messageID, content); err != nil {
		return err
	}
	return rl.EmitTextMessageEnd(runID, messageID)
}

// GetRunStatus returns the current status of a run
func (rl *RunLog) GetRunStatus(runID RunID) (RunEventType, error) {
	rl.mu.RLock()
	defer rl.mu.RUnlock()

	events, err := rl.store.Query(runID, 0, 1000)
	if err != nil {
		return "", err
	}

	// Find the most recent run lifecycle event
	var lastStatus RunEventType
	for i := len(events) - 1; i >= 0; i-- {
		event := events[i]
		switch event.Type {
		case RunEventRunStarted, RunEventRunCompleted, RunEventRunFailed, RunEventRunCancelled:
			lastStatus = event.Type
		}
	}

	return lastStatus, nil
}

// GetRunEvents returns all events for a run.
//
// ponytail: capped at the first 1000 events, silently. Every stat derived from
// this -- and every count in RunStats -- is therefore a floor, not a total, for
// a run longer than that. The live journal holds 202 events across all runs, so
// paginating today would be building for a ceiling nothing is near; the cap is
// named here rather than removed so the first caller that hits it knows why its
// numbers stopped growing.
func (rl *RunLog) GetRunEvents(runID RunID) ([]*RunEvent, error) {
	rl.mu.RLock()
	defer rl.mu.RUnlock()
	return rl.store.Query(runID, 0, 1000)
}

// GetRunStats returns statistics for a run
func (rl *RunLog) GetRunStats(runID RunID) (*RunStats, error) {
	events, err := rl.GetRunEvents(runID)
	if err != nil {
		return nil, err
	}

	stats := &RunStats{RunID: runID}

	for _, event := range events {
		switch event.Type {
		case RunEventRunStarted:
			stats.StartTime = event.Timestamp
			if payload, ok := event.Payload.(*RunEventPayload); ok && payload.RunConfig != nil {
				stats.Mode = payload.RunConfig.Mode
				stats.UserQuery = payload.RunConfig.UserQuery
			}
		case RunEventRunCompleted:
			stats.EndTime = event.Timestamp
			stats.Success = true
		case RunEventRunFailed:
			stats.EndTime = event.Timestamp
			stats.Success = false
			if payload, ok := event.Payload.(*RunEventPayload); ok {
				stats.Error = payload.Error
			}
		case RunEventStepCompleted:
			stats.StepsCompleted++
		case RunEventToolCallStarted:
			// The histogram counts ATTEMPTS, not completions. In the live
			// journal 10 tool calls started, 5 completed and 2 failed: the
			// other 3 were requested and never resolved (a confirmation nobody
			// answered). A histogram keyed on completions calls those three
			// runs tool-free, which is the opposite of what happened. Attempts
			// minus ToolsCalled minus ToolsFailed is that unresolved tail.
			//
			// It also replaces FilesModified as the answer to "what did this
			// run touch": nothing emits FILE_WRITTEN, so that counter is
			// structurally zero, while every tool call names its tool here.
			if payload, ok := event.Payload.(*RunEventPayload); ok && payload.ToolName != "" {
				if stats.ToolCalls == nil {
					stats.ToolCalls = map[string]int{}
				}
				stats.ToolCalls[payload.ToolName]++
			}
		case RunEventToolCallCompleted:
			stats.ToolsCalled++
		case RunEventToolCallFailed:
			stats.ToolsFailed++
		case RunEventFileWritten:
			stats.FilesModified++
		case RunEventLLMCallCompleted:
			stats.LLMCalls++
			if payload, ok := event.Payload.(*RunEventPayload); ok {
				stats.TotalTokens += payload.TotalTokens
			}
		}
	}

	if !stats.StartTime.IsZero() && !stats.EndTime.IsZero() {
		stats.Duration = stats.EndTime.Sub(stats.StartTime)
	}

	return stats, nil
}

// RunStats contains aggregated statistics for a run
type RunStats struct {
	RunID          RunID          `json:"run_id"`
	Mode           AgentMode      `json:"mode"`
	UserQuery      string         `json:"user_query"`
	StartTime      time.Time      `json:"start_time"`
	EndTime        time.Time      `json:"end_time"`
	Duration       time.Duration  `json:"duration"`
	Success        bool           `json:"success"`
	Error          string         `json:"error,omitempty"`
	StepsCompleted int            `json:"steps_completed"`
	ToolsCalled    int            `json:"tools_called"`
	ToolsFailed    int            `json:"tools_failed"`
	ToolCalls      map[string]int `json:"tool_calls,omitempty"`
	FilesModified  int            `json:"files_modified"`
	LLMCalls       int            `json:"llm_calls"`
	TotalTokens    int            `json:"total_tokens"`
}

// ============================================================================
// JSON Serialization Helpers
// ============================================================================

// MarshalJSON implements json.Marshaler for RunEvent
func (e *RunEvent) MarshalJSON() ([]byte, error) {
	// Create a copy with payload as raw JSON
	aux := struct {
		RunID        RunID           `json:"run_id"`
		SeqNum       uint64          `json:"seq_num"`
		Type         RunEventType    `json:"type"`
		Timestamp    time.Time       `json:"timestamp"`
		Correlation  MsgID           `json:"correlation,omitempty"`
		Conversation ConvID          `json:"conversation,omitempty"`
		AgentID      AgentID         `json:"agent_id,omitempty"`
		ToolID       ToolID          `json:"tool_id,omitempty"`
		DedupeKey    string          `json:"dedupe_key,omitempty"`
		Payload      json.RawMessage `json:"payload,omitempty"`
		Metadata     map[string]any  `json:"metadata,omitempty"`
	}{
		RunID:        e.RunID,
		SeqNum:       e.SeqNum,
		Type:         e.Type,
		Timestamp:    e.Timestamp,
		Correlation:  e.Correlation,
		Conversation: e.Conversation,
		AgentID:      e.AgentID,
		ToolID:       e.ToolID,
		DedupeKey:    e.DedupeKey,
		Metadata:     e.Metadata,
	}

	if e.Payload != nil {
		payloadBytes, err := json.Marshal(e.Payload)
		if err != nil {
			return nil, err
		}
		aux.Payload = payloadBytes
	}

	return json.Marshal(aux)
}

// UnmarshalJSON implements json.Unmarshaler for RunEvent
func (e *RunEvent) UnmarshalJSON(data []byte) error {
	aux := struct {
		RunID        RunID           `json:"run_id"`
		SeqNum       uint64          `json:"seq_num"`
		Type         RunEventType    `json:"type"`
		Timestamp    time.Time       `json:"timestamp"`
		Correlation  MsgID           `json:"correlation,omitempty"`
		Conversation ConvID          `json:"conversation,omitempty"`
		AgentID      AgentID         `json:"agent_id,omitempty"`
		ToolID       ToolID          `json:"tool_id,omitempty"`
		DedupeKey    string          `json:"dedupe_key,omitempty"`
		Payload      json.RawMessage `json:"payload,omitempty"`
		Metadata     map[string]any  `json:"metadata,omitempty"`
	}{}

	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}

	e.RunID = aux.RunID
	e.SeqNum = aux.SeqNum
	e.Type = aux.Type
	e.Timestamp = aux.Timestamp
	e.Correlation = aux.Correlation
	e.Conversation = aux.Conversation
	e.AgentID = aux.AgentID
	e.ToolID = aux.ToolID
	e.DedupeKey = aux.DedupeKey
	e.Metadata = aux.Metadata

	if len(aux.Payload) > 0 {
		var payload RunEventPayload
		if err := json.Unmarshal(aux.Payload, &payload); err != nil {
			return err
		}
		e.Payload = &payload
	}

	return nil
}
