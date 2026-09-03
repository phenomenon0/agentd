// Package facade is the public surface of the agentd runtime for hosts
// outside this module — concretely fabric's adapters/agentd (fabric
// BLUEPRINT §17 row 5, NORTHSTAR.md). Everything that executes a run lives in
// internal/; Go's internal rule keeps those packages importable only from
// this module, and this package is the door: the type aliases and thin
// wrappers below re-export the surface a host needs to embed the runtime
// against any store that implements RunStore.
//
// The rule for what belongs here: if the ledger-backed adapter or the
// in-process harness must name it to drive the four resume/approval tests
// unchanged (resume_test.go, approval_test.go), it is exported here; if a
// host only ever sees it as a value behind an interface, it is not.
package facade

import (
	"context"

	"github.com/phenomenon0/agentd/internal/core"
	"github.com/phenomenon0/agentd/internal/tools"
)

// ---- types: the wire shapes of a run -------------------------------------

type (
	RunID           = core.RunID
	RunEvent        = core.RunEvent
	RunEventType    = core.RunEventType
	RunEventPayload = core.RunEventPayload
	RunStatus       = core.RunStatus
	RunInfo         = core.RunInfo
	RunConfig       = core.RunConfig
	RunResult       = core.RunResult
	Snapshot        = core.Snapshot
	ChatMessage     = core.ChatMessage
	ToolCall        = core.ToolCall
	FunctionCall    = core.FunctionCall
	Tool            = core.Tool
	AgentMode       = core.AgentMode
	ToolRisk        = core.ToolRisk
	MsgID           = core.MsgID
	AgentID         = core.AgentID
	ConvID          = core.ConvID
	ToolID          = core.ToolID

	AgentLoop           = core.AgentLoop
	AgentLoopConfig     = core.AgentLoopConfig
	RecoveryService     = core.RecoveryService
	RecoveryConfig      = core.RecoveryConfig
	CheckpointManager   = core.CheckpointManager
	CheckpointConfig    = core.CheckpointConfig
	LLMClientConfig     = core.LLMClientConfig
	SQLiteRunEventStore = core.SQLiteRunEventStore

	RunStore      = core.RunStore
	RunEventStore = core.RunEventStore
)

// Run constants the host needs to read a run's state and drive recovery.
const (
	RunStatusCompleted        = core.RunStatusCompleted
	RunStatusFailed           = core.RunStatusFailed
	RunStatusNeedsReview      = core.RunStatusNeedsReview
	RunStatusAwaitingApproval = core.RunStatusAwaitingApproval
	RunStatusCancelled        = core.RunStatusCancelled
)

// Event types a host filters the journal by.
const (
	RunEventRunStarted            = core.RunEventRunStarted
	RunEventRunCompleted          = core.RunEventRunCompleted
	RunEventRunFailed             = core.RunEventRunFailed
	RunEventLLMCallCompleted      = core.RunEventLLMCallCompleted
	RunEventToolCallCompleted     = core.RunEventToolCallCompleted
	RunEventConfirmationRequested = core.RunEventConfirmationRequested
)

// Policy knobs the host must name when constructing a run.
const (
	ModeAuto = core.ModeAuto
	RiskSafe = core.RiskSafe
)

// The run handler signature RecoveryService calls when a run is ready to
// resume (the host rebuilds the loop and calls Resume).
type RunHandler = func(ctx context.Context, runID RunID, snapshot *Snapshot, afterSeq uint64) error

// ---- constructors (thin wrappers; the runtime stays in internal/) ---------

// NewSQLiteRunEventStoreDefault opens the local SQLite journal — agentd's own
// mode. A fabric host passes a RunStore implementation over the fabric's task
// ledger instead.
func NewSQLiteRunEventStoreDefault(dbPath string) (*SQLiteRunEventStore, error) {
	return core.NewSQLiteRunEventStoreDefault(dbPath)
}

// NewAgentLoop builds one run's loop over the given store.
func NewAgentLoop(config AgentLoopConfig, store RunStore) (*AgentLoop, error) {
	return core.NewAgentLoop(config, store)
}

// NewRecoveryService builds the crash/approval recovery engine over a store.
func NewRecoveryService(store RunStore, checkpoint *CheckpointManager, config RecoveryConfig) *RecoveryService {
	return core.NewRecoveryService(store, checkpoint, config)
}

// NewCheckpointManager builds the snapshot accelerator over a store.
func NewCheckpointManager(store RunStore, config CheckpointConfig) *CheckpointManager {
	return core.NewCheckpointManager(store, config)
}

func DefaultRecoveryConfig() RecoveryConfig     { return core.DefaultRecoveryConfig() }
func DefaultCheckpointConfig() CheckpointConfig { return core.DefaultCheckpointConfig() }

// NewRegistry builds the per-run tool registry in insertion order (stable
// tool list, prefix-cache friendly).
func NewRegistry(ts ...Tool) *core.Registry { return core.NewRegistry(ts...) }

// Builtins returns agentd's built-in tool set (workspace, web, bash, ...).
func Builtins(wsRoot string) []Tool {
	return tools.Builtins(nil)
}

// ---- the loop's own methods the host calls (opaque handle) -----------------
// AgentLoop is an alias of core.AgentLoop, so Run / RunWithID / RunWithMessages
// / Resume / GetRunID and RecoveryService's RecoverNow / FailInterruptedTools /
// ResumeRunAfterApproval / SetRunHandler are usable directly on the aliased
// types. NewAgentLoop above is the only constructor.
