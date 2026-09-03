// ============================================================================
// Snapshot - State serialization for 8-hour runtime checkpoint/recovery
// ============================================================================
// Provides:
// - Versioned snapshot format for forward compatibility
// - GZIP + Cowrie compression
// - Size limit enforcement (10MB max)
// - Atomic checkpoint creation

package core

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"
)

// ============================================================================
// Snapshot Schema (Version 1)
// ============================================================================

const (
	SnapshotSchemaVersion = 1
	SnapshotCodec         = "gzip+json"
	SnapshotMaxSize       = 10 * 1024 * 1024 // 10MB after compression
)

// Snapshot represents the complete recoverable state of a run
type Snapshot struct {
	SchemaVersion int    `json:"schema_version"`
	RunID         RunID  `json:"run_id"`
	Seq           uint64 `json:"seq"`        // Event seq at snapshot time
	CreatedAt     int64  `json:"created_at"` // Unix timestamp

	// Core state components
	AgentLoop AgentLoopSnapshot `json:"agent_loop"`
	UserState json.RawMessage   `json:"user_state,omitempty"`
	RunConfig RunConfigSnapshot `json:"run_config"`
}

// AgentLoopSnapshot captures the agent loop execution state
type AgentLoopSnapshot struct {
	Step             int                `json:"step"`
	Messages         []ChatMessage      `json:"messages"`
	PendingToolCalls []ToolCallSnapshot `json:"pending_tool_calls,omitempty"`
	CompletedTools   map[string]string  `json:"completed_tools,omitempty"` // dedupe_key -> output_hash
	Mode             AgentMode          `json:"mode"`
}

// ToolCallSnapshot captures a tool call for recovery
type ToolCallSnapshot struct {
	ToolCallID string          `json:"tool_call_id"`
	ToolName   string          `json:"tool_name"`
	Arguments  json.RawMessage `json:"arguments"`
	DedupeKey  string          `json:"dedupe_key"`
	StartedAt  int64           `json:"started_at,omitempty"`
	Step       int             `json:"step,omitempty"`
}

// RunConfigSnapshot captures run configuration
type RunConfigSnapshot struct {
	Mode           AgentMode `json:"mode"`
	WorkspaceRoot  string    `json:"workspace_root"`
	MaxSteps       int       `json:"max_steps"`
	RunTimeoutSec  int       `json:"run_timeout_sec"`
	StepTimeoutSec int       `json:"step_timeout_sec"`
	AllowedTools   []string  `json:"allowed_tools,omitempty"`
	DeniedTools    []string  `json:"denied_tools,omitempty"`
}

// ============================================================================
// Snapshot Serialization
// ============================================================================

// MarshalSnapshot serializes a snapshot with gzip compression
func MarshalSnapshot(snap *Snapshot) ([]byte, int, error) {
	// Set metadata
	snap.SchemaVersion = SnapshotSchemaVersion
	snap.CreatedAt = time.Now().Unix()

	// Serialize to JSON
	raw, err := json.Marshal(snap)
	if err != nil {
		return nil, 0, fmt.Errorf("marshal snapshot: %w", err)
	}

	// Secrets never survive in snapshot bytes either: redact between marshal
	// and compress, with the same rules Append applies to event payloads
	// (spec C.2.7 — messages can carry tool outputs, and this blob is durable).
	raw = redactJSON(raw)

	// Compress with gzip
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		return nil, 0, fmt.Errorf("gzip write: %w", err)
	}
	if err := zw.Close(); err != nil {
		return nil, 0, fmt.Errorf("gzip close: %w", err)
	}

	size := buf.Len()
	if size > SnapshotMaxSize {
		return nil, size, fmt.Errorf("snapshot too large: %d bytes (max %d)", size, SnapshotMaxSize)
	}

	return buf.Bytes(), size, nil
}

// UnmarshalSnapshot deserializes a gzipped snapshot
func UnmarshalSnapshot(data []byte) (*Snapshot, error) {
	// Decompress
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("gzip reader: %w", err)
	}
	defer zr.Close()

	raw, err := io.ReadAll(zr)
	if err != nil {
		return nil, fmt.Errorf("gzip read: %w", err)
	}

	// Deserialize
	var snap Snapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, fmt.Errorf("unmarshal snapshot: %w", err)
	}

	return &snap, nil
}

// ============================================================================
// CheckpointManager
// ============================================================================

// CheckpointConfig configures checkpoint behavior
type CheckpointConfig struct {
	// Checkpoint after every N steps (0 = every step)
	StepInterval int

	// Checkpoint after N duration since last checkpoint
	TimeInterval time.Duration

	// Minimum time between checkpoints (to avoid thrashing)
	MinInterval time.Duration
}

// DefaultCheckpointConfig returns sensible defaults
func DefaultCheckpointConfig() CheckpointConfig {
	return CheckpointConfig{
		StepInterval: 1,               // Every step
		TimeInterval: 2 * time.Minute, // Or every 2 minutes
		MinInterval:  5 * time.Second, // At least 5s apart
	}
}

// CheckpointManager handles periodic state snapshots
type CheckpointManager struct {
	config CheckpointConfig
	store  RunStore

	mu              sync.Mutex
	lastCheckpoint  time.Time
	lastStep        int
	checkpointCount int
}

// NewCheckpointManager creates a new checkpoint manager
func NewCheckpointManager(store RunStore, config CheckpointConfig) *CheckpointManager {
	return &CheckpointManager{
		config: config,
		store:  store,
	}
}

// ShouldCheckpoint returns true if a checkpoint should be taken
func (cm *CheckpointManager) ShouldCheckpoint(currentStep int) bool {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	now := time.Now()

	// Skip time-based checks if we've never checkpointed (use step-based only initially)
	hasCheckpointed := !cm.lastCheckpoint.IsZero()

	// Enforce minimum interval (only if we have checkpointed before)
	if hasCheckpointed && now.Sub(cm.lastCheckpoint) < cm.config.MinInterval {
		return false
	}

	// Check step interval
	stepsSince := currentStep - cm.lastStep
	if cm.config.StepInterval > 0 && stepsSince >= cm.config.StepInterval {
		return true
	}

	// Check time interval (only if we have checkpointed before)
	if hasCheckpointed && cm.config.TimeInterval > 0 && now.Sub(cm.lastCheckpoint) >= cm.config.TimeInterval {
		return true
	}

	return false
}

// Checkpoint creates and stores a snapshot
func (cm *CheckpointManager) Checkpoint(ctx context.Context, snap *Snapshot) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	// Serialize snapshot
	blob, size, err := MarshalSnapshot(snap)
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}

	// Store in database
	if err := cm.store.SaveSnapshot(ctx, snap.RunID, snap.Seq, SnapshotSchemaVersion, SnapshotCodec, blob); err != nil {
		return fmt.Errorf("save snapshot: %w", err)
	}

	// Update state
	cm.lastCheckpoint = time.Now()
	cm.lastStep = snap.AgentLoop.Step
	cm.checkpointCount++

	// Log checkpoint (could emit event too)
	_ = size // Could log size for monitoring

	return nil
}

// LoadLatest loads the most recent snapshot for a run
func (cm *CheckpointManager) LoadLatest(ctx context.Context, runID RunID) (*Snapshot, uint64, error) {
	seq, schemaVersion, codec, blob, err := cm.store.LoadLatestSnapshot(ctx, runID)
	if err != nil {
		return nil, 0, err
	}
	if blob == nil {
		return nil, 0, nil // No snapshot exists
	}

	// Validate schema version
	if schemaVersion > SnapshotSchemaVersion {
		return nil, 0, fmt.Errorf("snapshot schema version %d not supported (max %d)", schemaVersion, SnapshotSchemaVersion)
	}

	// Validate codec
	if codec != SnapshotCodec && codec != "gzip+cowrie" {
		return nil, 0, fmt.Errorf("snapshot codec %q not supported", codec)
	}

	snap, err := UnmarshalSnapshot(blob)
	if err != nil {
		return nil, 0, err
	}

	return snap, seq, nil
}

// Stats returns checkpoint statistics
func (cm *CheckpointManager) Stats() (count int, lastTime time.Time) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.checkpointCount, cm.lastCheckpoint
}

// ============================================================================
// Snapshot Builder (Helper for creating snapshots)
// ============================================================================

// SnapshotBuilder helps construct snapshots from agent state
type SnapshotBuilder struct {
	snap *Snapshot
}

// NewSnapshotBuilder creates a new snapshot builder
func NewSnapshotBuilder(runID RunID, seq uint64) *SnapshotBuilder {
	return &SnapshotBuilder{
		snap: &Snapshot{
			SchemaVersion: SnapshotSchemaVersion,
			RunID:         runID,
			Seq:           seq,
			CreatedAt:     time.Now().Unix(),
			AgentLoop: AgentLoopSnapshot{
				CompletedTools: make(map[string]string),
			},
		},
	}
}

// SetAgentLoop sets the agent loop state
func (sb *SnapshotBuilder) SetAgentLoop(step int, messages []ChatMessage, mode AgentMode) *SnapshotBuilder {
	sb.snap.AgentLoop.Step = step
	sb.snap.AgentLoop.Messages = messages
	sb.snap.AgentLoop.Mode = mode
	return sb
}

// AddPendingToolCall adds a pending tool call
func (sb *SnapshotBuilder) AddPendingToolCall(tc ToolCallSnapshot) *SnapshotBuilder {
	sb.snap.AgentLoop.PendingToolCalls = append(sb.snap.AgentLoop.PendingToolCalls, tc)
	return sb
}

// MarkToolCompleted marks a tool as completed (for dedupe)
func (sb *SnapshotBuilder) MarkToolCompleted(dedupeKey, outputHash string) *SnapshotBuilder {
	sb.snap.AgentLoop.CompletedTools[dedupeKey] = outputHash
	return sb
}

// SetUserState sets the user state
func (sb *SnapshotBuilder) SetUserState(state any) *SnapshotBuilder {
	if state == nil {
		return sb
	}
	data, err := json.Marshal(state)
	if err == nil {
		sb.snap.UserState = data
	}
	return sb
}

// SetRunConfig sets run configuration
func (sb *SnapshotBuilder) SetRunConfig(config RunConfigSnapshot) *SnapshotBuilder {
	sb.snap.RunConfig = config
	return sb
}

// Build returns the completed snapshot
func (sb *SnapshotBuilder) Build() *Snapshot {
	return sb.snap
}
