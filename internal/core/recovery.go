// ============================================================================
// RecoveryService - Automatic run recovery for 8-hour runtime support
// ============================================================================
// Provides:
// - Startup scan for interrupted runs
// - Lease-based ownership with automatic takeover
// - Snapshot restoration and event replay
// - Idempotent tool execution handling
// - Stuck run detection and alerting

package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
)

// ============================================================================
// Recovery Configuration
// ============================================================================

// RecoveryConfig configures the recovery service
type RecoveryConfig struct {
	// Worker ID for this process (defaults to UUID)
	WorkerID string

	// Lease duration for run ownership
	LeaseDuration time.Duration

	// Heartbeat interval (should be < LeaseDuration/3)
	HeartbeatInterval time.Duration

	// Scan interval for finding recoverable runs
	ScanInterval time.Duration

	// Maximum concurrent recoveries
	MaxConcurrentRecoveries int

	// Stuck detection threshold (no heartbeat for this duration)
	StuckThreshold time.Duration

	// Default approval timeout
	DefaultApprovalTimeout time.Duration

	// Tools decides which interrupted tool calls are safe to re-run (nil = none)
	Tools *Registry
}

// DefaultRecoveryConfig returns sensible defaults
func DefaultRecoveryConfig() RecoveryConfig {
	return RecoveryConfig{
		WorkerID:                uuid.New().String(),
		LeaseDuration:           30 * time.Second,
		HeartbeatInterval:       10 * time.Second,
		ScanInterval:            15 * time.Second,
		MaxConcurrentRecoveries: 4,
		StuckThreshold:          60 * time.Second,
		DefaultApprovalTimeout:  24 * time.Hour,
	}
}

// ============================================================================
// Recovery Service
// ============================================================================

// RecoveryService manages automatic run recovery
type RecoveryService struct {
	config     RecoveryConfig
	store      *SQLiteRunEventStore
	checkpoint *CheckpointManager

	// Callbacks for run execution
	onRunReady func(ctx context.Context, runID RunID, snapshot *Snapshot, afterSeq uint64) error

	mu         sync.Mutex
	running    bool
	cancel     context.CancelFunc
	wg         sync.WaitGroup
	recovering map[RunID]bool // Currently recovering runs
}

// NewRecoveryService creates a new recovery service
func NewRecoveryService(store *SQLiteRunEventStore, checkpoint *CheckpointManager, config RecoveryConfig) *RecoveryService {
	if config.WorkerID == "" {
		config.WorkerID = uuid.New().String()
	}
	return &RecoveryService{
		config:     config,
		store:      store,
		checkpoint: checkpoint,
		recovering: make(map[RunID]bool),
	}
}

// SetRunHandler sets the callback for when a run is ready to execute
func (rs *RecoveryService) SetRunHandler(handler func(ctx context.Context, runID RunID, snapshot *Snapshot, afterSeq uint64) error) {
	rs.onRunReady = handler
}

// Start begins the recovery service
func (rs *RecoveryService) Start(ctx context.Context) error {
	rs.mu.Lock()
	if rs.running {
		rs.mu.Unlock()
		return fmt.Errorf("recovery service already running")
	}

	ctx, cancel := context.WithCancel(ctx)
	rs.cancel = cancel
	rs.running = true
	rs.mu.Unlock()

	// Initial scan on startup
	if err := rs.scanAndRecover(ctx); err != nil {
		// Log but don't fail startup
		_ = err
	}

	// Start periodic scan
	rs.wg.Add(1)
	go rs.scanLoop(ctx)

	return nil
}

// Stop shuts down the recovery service
func (rs *RecoveryService) Stop() {
	rs.mu.Lock()
	if !rs.running {
		rs.mu.Unlock()
		return
	}
	rs.cancel()
	rs.running = false
	rs.mu.Unlock()

	rs.wg.Wait()
}

// scanLoop periodically scans for recoverable runs
func (rs *RecoveryService) scanLoop(ctx context.Context) {
	defer rs.wg.Done()

	ticker := time.NewTicker(rs.config.ScanInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := rs.scanAndRecover(ctx); err != nil {
				// Log error but continue
				_ = err
			}
		}
	}
}

// scanAndRecover finds and recovers interrupted runs
func (rs *RecoveryService) scanAndRecover(ctx context.Context) error {
	runIDs, err := rs.store.FindRecoverableRuns(ctx)
	if err != nil {
		return fmt.Errorf("find recoverable runs: %w", err)
	}

	// Limit concurrent recoveries
	sem := make(chan struct{}, rs.config.MaxConcurrentRecoveries)

	for _, runID := range runIDs {
		// Check if already recovering
		rs.mu.Lock()
		if rs.recovering[runID] {
			rs.mu.Unlock()
			continue
		}
		rs.recovering[runID] = true
		rs.mu.Unlock()

		// Acquire semaphore
		select {
		case <-ctx.Done():
			return ctx.Err()
		case sem <- struct{}{}:
		}

		// Recover in goroutine
		rs.wg.Add(1)
		go func(rid RunID) {
			defer rs.wg.Done()
			defer func() { <-sem }()
			defer func() {
				rs.mu.Lock()
				delete(rs.recovering, rid)
				rs.mu.Unlock()
			}()

			if err := rs.recoverRun(ctx, rid); err != nil {
				// Log error
				_ = err
			}
		}(runID)
	}

	return nil
}

// recoverRun attempts to recover a single run
func (rs *RecoveryService) recoverRun(ctx context.Context, runID RunID) error {
	// Try to acquire lease
	acquired, err := rs.store.TryAcquireLease(ctx, runID, rs.config.WorkerID, rs.config.LeaseDuration)
	if err != nil {
		return fmt.Errorf("acquire lease: %w", err)
	}
	if !acquired {
		return nil // Another worker got it
	}

	// Load latest snapshot
	snapshot, afterSeq, err := rs.checkpoint.LoadLatest(ctx, runID)
	if err != nil {
		rs.store.ReleaseLease(ctx, runID, rs.config.WorkerID)
		return fmt.Errorf("load snapshot: %w", err)
	}

	// If no snapshot, we need to start from the beginning
	if snapshot == nil {
		afterSeq = 0
	}

	// Replay events after snapshot to find incomplete tool calls
	events, err := rs.store.Query(runID, afterSeq+1, 0)
	if err != nil {
		rs.store.ReleaseLease(ctx, runID, rs.config.WorkerID)
		return fmt.Errorf("query events: %w", err)
	}

	// Analyze events for incomplete tool calls
	analysis := rs.analyzeEvents(events)

	// Handle incomplete non-idempotent tools
	if len(analysis.IncompleteNonIdempotent) > 0 {
		// Mark as needs_review
		reason := fmt.Sprintf("incomplete non-idempotent tools: %v", analysis.IncompleteNonIdempotent)
		if err := rs.store.SetRunStatus(ctx, runID, RunStatusNeedsReview, "tool_review", reason); err != nil {
			rs.store.ReleaseLease(ctx, runID, rs.config.WorkerID)
			return err
		}
		rs.store.ReleaseLease(ctx, runID, rs.config.WorkerID)
		return nil // Wait for human review
	}

	// Update snapshot with completed tools from replay
	if snapshot != nil {
		for dedupeKey, outputHash := range analysis.CompletedTools {
			snapshot.AgentLoop.CompletedTools[dedupeKey] = outputHash
		}
		// Remove completed tools from pending
		snapshot.AgentLoop.PendingToolCalls = filterPendingTools(
			snapshot.AgentLoop.PendingToolCalls,
			analysis.CompletedTools,
		)
	}

	// Call run handler if set
	if rs.onRunReady != nil {
		// Create a context with the lease heartbeat
		runCtx, runCancel := context.WithCancel(ctx)
		defer runCancel()

		// Start heartbeat
		go rs.heartbeatLoop(runCtx, runID)

		// Execute the run
		if err := rs.onRunReady(runCtx, runID, snapshot, afterSeq); err != nil {
			// Mark run as failed
			rs.store.SetRunStatus(ctx, runID, RunStatusFailed, "", err.Error())
		}
	}

	return nil
}

// heartbeatLoop extends the lease periodically
func (rs *RecoveryService) heartbeatLoop(ctx context.Context, runID RunID) {
	ticker := time.NewTicker(rs.config.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := rs.store.ExtendLease(ctx, runID, rs.config.WorkerID, rs.config.LeaseDuration); err != nil {
				return // Lost lease
			}
		}
	}
}

// ============================================================================
// Event Analysis
// ============================================================================

// EventAnalysis contains the result of analyzing replay events
type EventAnalysis struct {
	// Tools that completed (dedupe_key -> output_hash)
	CompletedTools map[string]string

	// Tools that were planned but never completed (and are idempotent)
	IncompleteIdempotent []ToolCallSnapshot

	// Tools that were planned but never completed (and are NOT idempotent)
	IncompleteNonIdempotent []ToolCallSnapshot

	// Last step completed
	LastStep int

	// Last sequence number
	LastSeq uint64
}

// analyzeEvents examines events to determine recovery state
func (rs *RecoveryService) analyzeEvents(events []*RunEvent) *EventAnalysis {
	analysis := &EventAnalysis{
		CompletedTools: make(map[string]string),
	}

	// Track planned vs completed tools
	plannedTools := make(map[string]ToolCallSnapshot) // dedupe_key -> tool info

	for _, event := range events {
		analysis.LastSeq = event.SeqNum

		switch event.Type {
		case RunEventStepStarted:
			// Track step
			if payload, ok := event.Payload.(*RunEventPayload); ok && payload != nil {
				analysis.LastStep = payload.StepIndex
			}

		case RunEventToolCallStarted:
			// Tool was planned
			if payload, ok := event.Payload.(*RunEventPayload); ok && payload != nil {
				dedupeKey := toolDedupeKey(int(event.Correlation), payload.ToolCallID)
				plannedTools[dedupeKey] = ToolCallSnapshot{
					ToolCallID: payload.ToolCallID,
					ToolName:   payload.ToolName,
					Arguments:  mustMarshal(payload.Input),
					DedupeKey:  dedupeKey,
					StartedAt:  event.Timestamp.Unix(),
				}
			}

		case RunEventToolCallCompleted:
			// Tool completed
			if payload, ok := event.Payload.(*RunEventPayload); ok && payload != nil {
				dedupeKey := toolDedupeKey(int(event.Correlation), payload.ToolCallID)
				outputHash := rs.hashOutput(payload.Output)
				analysis.CompletedTools[dedupeKey] = outputHash
				delete(plannedTools, dedupeKey)
			}

		case RunEventToolCallFailed:
			// Tool failed - treat as completed (with error)
			if payload, ok := event.Payload.(*RunEventPayload); ok && payload != nil {
				dedupeKey := toolDedupeKey(int(event.Correlation), payload.ToolCallID)
				analysis.CompletedTools[dedupeKey] = "error:" + payload.Error
				delete(plannedTools, dedupeKey)
			}
		}
	}

	// Classify remaining planned tools
	for _, tc := range plannedTools {
		if rs.isToolIdempotent(tc.ToolName) {
			analysis.IncompleteIdempotent = append(analysis.IncompleteIdempotent, tc)
		} else {
			analysis.IncompleteNonIdempotent = append(analysis.IncompleteNonIdempotent, tc)
		}
	}

	return analysis
}

// hashOutput creates a hash of tool output for verification
func (rs *RecoveryService) hashOutput(output any) string {
	data, _ := json.Marshal(output)
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:8])
}

// isToolIdempotent asks the tool registry whether an interrupted call may be re-run.
func (rs *RecoveryService) isToolIdempotent(toolName string) bool {
	return rs.config.Tools != nil && rs.config.Tools.Idempotent(toolName)
}

// filterPendingTools removes completed tools from the pending list
func filterPendingTools(pending []ToolCallSnapshot, completed map[string]string) []ToolCallSnapshot {
	var result []ToolCallSnapshot
	for _, tc := range pending {
		if _, done := completed[tc.DedupeKey]; !done {
			result = append(result, tc)
		}
	}
	return result
}

// mustMarshal marshals to JSON or returns empty
func mustMarshal(v any) json.RawMessage {
	if v == nil {
		return nil
	}
	data, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	return data
}

// ============================================================================
// Run State Helpers
// ============================================================================

// MarkRunAwaitingApproval sets a run to await approval with timeout
func (rs *RecoveryService) MarkRunAwaitingApproval(ctx context.Context, runID RunID, approvalID string, timeout time.Duration) error {
	if timeout == 0 {
		timeout = rs.config.DefaultApprovalTimeout
	}

	reason := fmt.Sprintf("approval:%s:expires:%d", approvalID, time.Now().Add(timeout).Unix())
	return rs.store.SetRunStatus(ctx, runID, RunStatusAwaitingApproval, reason, "")
}

// ResumeRunAfterApproval resumes a run after approval
func (rs *RecoveryService) ResumeRunAfterApproval(ctx context.Context, runID RunID) error {
	return rs.store.SetRunStatus(ctx, runID, RunStatusQueued, "", "")
}

// MarkRunPaused marks a run as paused
func (rs *RecoveryService) MarkRunPaused(ctx context.Context, runID RunID) error {
	return rs.store.SetRunStatus(ctx, runID, RunStatusPaused, "user_requested", "")
}

// MarkRunPauseRequested marks a run to pause at next safe boundary
func (rs *RecoveryService) MarkRunPauseRequested(ctx context.Context, runID RunID) error {
	return rs.store.SetRunStatus(ctx, runID, RunStatusPausedRequested, "", "")
}

// IsPauseRequested checks if a pause has been requested
func (rs *RecoveryService) IsPauseRequested(ctx context.Context, runID RunID) (bool, error) {
	info, err := rs.store.GetRunInfo(ctx, runID)
	if err != nil {
		return false, err
	}
	return info.Status == RunStatusPausedRequested, nil
}

// WorkerID returns this worker's ID
func (rs *RecoveryService) WorkerID() string {
	return rs.config.WorkerID
}
