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
	RunID                  = core.RunID
	RunEvent               = core.RunEvent
	RunEventType           = core.RunEventType
	RunEventPayload        = core.RunEventPayload
	RunStatus              = core.RunStatus
	RunInfo                = core.RunInfo
	RunConfig              = core.RunConfig
	RunResult              = core.RunResult
	Snapshot               = core.Snapshot
	ChatMessage            = core.ChatMessage
	ToolCall               = core.ToolCall
	FunctionCall           = core.FunctionCall
	ToolDef                = core.ToolDef
	ToolFunctionDef        = core.ToolFunctionDef
	ChatCompleter          = core.ChatCompleter
	ChatCompletionResponse = core.ChatCompletionResponse
	Choice                 = core.Choice
	Usage                  = core.Usage
	Tool                   = core.Tool
	AgentMode              = core.AgentMode
	ToolRisk               = core.ToolRisk
	MsgID                  = core.MsgID
	AgentID                = core.AgentID
	ConvID                 = core.ConvID
	ToolID                 = core.ToolID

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

	// Secrets vault surface (gap-close spec C.2): the same interface a
	// SQLite-less / ledger-backed store implements against its own
	// run_secrets table, so no SQLite-only semantic leaks through the facade.
	SecretStore = core.SecretStore
	SecretState = core.SecretState

	// VaultCrypto is the run_secrets wire format itself. A host with its own
	// vault home (fabric's ledger vault) seals and opens through this rather
	// than re-deriving the format: the two homes must decrypt each other's
	// rows, so there is exactly one implementation and no hand-kept copy.
	VaultCrypto = core.VaultCrypto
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

// Secrets-vault names a host shares with agentd: the key_name agentd writes
// for the LLM api key at start, and the per-row states the resume path reads.
const (
	VaultKeyLLMAPIKey = core.VaultKeyLLMAPIKey
	SecretAbsent      = core.SecretAbsent
	SecretLive        = core.SecretLive
	SecretRevoked     = core.SecretRevoked
)

// ErrVaultDisabled is what a vault-less Seal/SaveSecret returns; a host
// matches it with errors.Is to tell "no wrap key mounted" from a real fault.
var ErrVaultDisabled = core.ErrVaultDisabled

// ErrSuspended is returned when a run deliberately yields its fabric attempt
// (approval or delegated dependency). Hosts must let this propagate without
// ending the run; the durable ledger supplies the later resume.
var ErrSuspended = core.ErrSuspended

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

// NewVaultCrypto binds the vault format to wrapping-key material of any
// length (spec C.2.3). Empty material returns nil — a disabled vault, whose
// Seal fails closed with ErrVaultDisabled.
func NewVaultCrypto(material []byte) *VaultCrypto {
	return core.NewVaultCrypto(material)
}

// NewSQLiteRunEventStoreWithWrapKey opens the local SQLite journal with the
// run_secrets vault enabled under the given wrapping-key material (spec C.2.3;
// agentd standalone: AGENTD_WRAP_KEY / a mounted key file). Pass nil for a
// vault-less store, where SaveSecret fails closed with ErrVaultDisabled.
func NewSQLiteRunEventStoreWithWrapKey(dbPath string, wrapKey []byte) (*SQLiteRunEventStore, error) {
	cfg := core.DefaultSQLiteStoreConfig(dbPath)
	cfg.WrapKey = wrapKey
	return core.NewSQLiteRunEventStore(cfg)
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

// Builtins returns agentd's built-in tool set (workspace, web, bash, ...),
// jailed to wsRoot.
//
// It returns an error rather than a bare slice because the jail is the whole
// point: tools.Builtins(nil) yields the same tool *names* with no workspace
// behind them, which is what internal/server passes to RecoveryService (names
// only; it never runs one). Handed to a host that does run them, every file
// tool dereferences ws.Root and panics. A host outside this module cannot
// build a core.Workspace itself — internal/ is closed to it — so this is the
// only door, and it has to open onto the jailed set or none.
func Builtins(wsRoot string) ([]Tool, error) {
	ws, err := core.NewWorkspace(core.DefaultWorkspaceConfig(wsRoot))
	if err != nil {
		return nil, err
	}
	return tools.Builtins(ws), nil
}

// ---- the loop's own methods the host calls (opaque handle) -----------------
// AgentLoop is an alias of core.AgentLoop, so Run / RunWithID / RunWithMessages
// / Resume / GetRunID and RecoveryService's RecoverNow / FailInterruptedTools /
// ResumeRunAfterApproval / SetRunHandler are usable directly on the aliased
// types. NewAgentLoop above is the only constructor.
