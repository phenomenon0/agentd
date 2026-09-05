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
	"errors"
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
	store      RunStore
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
func NewRecoveryService(store RunStore, checkpoint *CheckpointManager, config RecoveryConfig) *RecoveryService {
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
// ErrLeaseHeld: another worker (or a not-yet-expired lease from a dead one) owns the run.
var ErrLeaseHeld = errors.New("run lease held by another worker; retry after it expires")

// RecoverNow resumes one run synchronously and returns when it ends or is interrupted.
func (rs *RecoveryService) RecoverNow(ctx context.Context, runID RunID) error {
	return rs.recoverRun(ctx, runID)
}

// analyze loads the latest snapshot and classifies every tool call journaled after it.
func (rs *RecoveryService) analyze(ctx context.Context, runID RunID) (*Snapshot, uint64, *EventAnalysis, error) {
	snapshot, afterSeq, err := rs.checkpoint.LoadLatest(ctx, runID)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("load snapshot: %w", err)
	}
	if snapshot == nil {
		afterSeq = 0
	}
	events, err := rs.store.Query(runID, afterSeq+1, 0)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("query events: %w", err)
	}
	return snapshot, afterSeq, rs.analyzeEvents(events), nil
}

// FailInterruptedTools journals TOOL_CALL_FAILED for every non-idempotent tool call a
// crash left half-done (so resume replays it as failed instead of re-running it),
// then queues the run. This is the human "needs_review" decision.
func (rs *RecoveryService) FailInterruptedTools(ctx context.Context, runID RunID) ([]string, error) {
	_, _, analysis, err := rs.analyze(ctx, runID)
	if err != nil {
		return nil, err
	}
	const reason = "interrupted by restart; not re-run"
	var failed []string
	for _, tc := range analysis.IncompleteNonIdempotent {
		err := rs.store.Append(&RunEvent{
			RunID: runID, Type: RunEventToolCallFailed, AgentID: 1,
			Correlation: MsgID(tc.Step), DedupeKey: tc.DedupeKey,
			Payload: &RunEventPayload{ToolCallID: tc.ToolCallID, ToolName: tc.ToolName,
				Error: reason, Output: map[string]any{"error": reason}},
		})
		if err != nil && !errors.Is(err, ErrDuplicateEvent) {
			return failed, err
		}
		failed = append(failed, tc.ToolName)
	}
	return failed, rs.store.SetRunStatus(ctx, runID, RunStatusQueued, "", "")
}

func (rs *RecoveryService) recoverRun(ctx context.Context, runID RunID) error {
	// Refuse before the lease, not after: recovery resumes agentd's own loop
	// from its own snapshot, and there is no loop to resume for a tape another
	// harness wrote. Without this the attempt fails deep inside onRunReady and
	// the failure is written back as SetRunStatus(failed) below -- inventing an
	// outcome for a run agentd never drove, on the two columns (status,
	// last_error) the cross-harness corpus is graded on. The sweep already
	// filters these out (FindRecoverableRuns); this guard is what protects the
	// explicit callers -- resume, approve, reject -- where one mistyped run id
	// would otherwise poison a row permanently.
	if info, err := rs.store.GetRunInfo(ctx, runID); err == nil && info != nil &&
		info.Harness != "" && info.Harness != "agentd" {
		return fmt.Errorf("run %s was recorded by harness %q, not driven by agentd: there is no agentd loop to resume", runID, info.Harness)
	}

	// Try to acquire lease
	acquired, err := rs.store.TryAcquireLease(ctx, runID, rs.config.WorkerID, rs.config.LeaseDuration)
	if err != nil {
		return fmt.Errorf("acquire lease: %w", err)
	}
	if !acquired {
		return ErrLeaseHeld
	}
	// The handler runs under this recovery lease. Always release it when the
	// handler returns, including a deliberate suspension; otherwise a parked
	// run waits for the full TTL before another worker can resume it.
	defer func() { _ = rs.store.ReleaseLease(context.Background(), runID, rs.config.WorkerID) }()

	snapshot, afterSeq, analysis, err := rs.analyze(ctx, runID)
	if err != nil {
		return err
	}

	// Handle incomplete non-idempotent tools
	if len(analysis.IncompleteNonIdempotent) > 0 {
		// Mark as needs_review
		reason := fmt.Sprintf("incomplete non-idempotent tools: %v", analysis.IncompleteNonIdempotent)
		if err := rs.store.SetRunStatus(ctx, runID, RunStatusNeedsReview, "tool_review", reason); err != nil {
			return err
		}
		return nil // Wait for human review
	}

	// Update snapshot with completed tools from replay
	if snapshot != nil {
		if snapshot.AgentLoop.CompletedTools == nil { // omitempty drops the empty map on the way through JSON
			snapshot.AgentLoop.CompletedTools = make(map[string]string)
		}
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

		// A failed renewal fences this worker. Cancel the handler immediately and
		// preserve the cause so it cannot be mistaken for a normal shutdown.
		leaseLost := make(chan error, 1)
		go func() {
			if err := rs.heartbeatLoop(runCtx, runID); err != nil {
				leaseLost <- err
				runCancel()
			}
		}()

		// Execute the run; ctx cancellation is an interruption, not a failure
		if err := rs.onRunReady(runCtx, runID, snapshot, afterSeq); err != nil {
			select {
			case leaseErr := <-leaseLost:
				return leaseErr
			default:
			}
			if errors.Is(err, context.Canceled) {
				return err
			}
			// A delegated child/approval deliberately yielded the fabric attempt;
			// this is resumable state, not a failed agent run. Let the host park
			// the outer task without overwriting the durable run status.
			if errors.Is(err, ErrSuspended) {
				return err
			}
			rs.store.SetRunStatus(ctx, runID, RunStatusFailed, "", err.Error())
			return err
		}
		select {
		case leaseErr := <-leaseLost:
			return leaseErr
		default:
		}
	}

	return nil
}

// heartbeatLoop extends the lease periodically. Its error is returned to the
// foreground recovery owner, which must stop rather than continue unfenced.
func (rs *RecoveryService) heartbeatLoop(ctx context.Context, runID RunID) error {
	ticker := time.NewTicker(rs.config.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := rs.store.ExtendLease(context.Background(), runID, rs.config.WorkerID, rs.config.LeaseDuration); err != nil {
				return fmt.Errorf("%w: %v", ErrLeaseLost, err)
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
					Step:       int(event.Correlation),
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
