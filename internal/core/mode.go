package core

import (
	"fmt"
	"sync"
)

// ============================================================================
// Agent Mode & Capability Gating
// ============================================================================
// This module provides the "plan vs build" safety surface that prevents agents
// from turning into unconstrained shell scripts. Every tool execution is gated
// by mode + risk classification.

// AgentMode controls what operations an agent run is allowed to perform
type AgentMode int

const (
	// ModePlan is read-only mode - no mutations, no network, no exec
	// Use for exploration, analysis, and generating plans
	ModePlan AgentMode = iota

	// ModeBuild allows mutations but requires confirmation for risky ops
	// The default for interactive sessions
	ModeBuild

	// ModeAuto allows all operations without confirmation
	// Use with caution - only for trusted automated pipelines
	ModeAuto
)

func (m AgentMode) String() string {
	switch m {
	case ModePlan:
		return "PLAN"
	case ModeBuild:
		return "BUILD"
	case ModeAuto:
		return "AUTO"
	default:
		return "UNKNOWN"
	}
}

// ParseAgentMode parses a string into an AgentMode
func ParseAgentMode(s string) AgentMode {
	switch s {
	case "PLAN", "plan":
		return ModePlan
	case "BUILD", "build":
		return ModeBuild
	case "AUTO", "auto":
		return ModeAuto
	default:
		return ModeBuild // Default to BUILD
	}
}

// ============================================================================
// Tool Risk Classification
// ============================================================================

// ToolRisk classifies the risk level of a tool operation
type ToolRisk int

const (
	// RiskSafe - no side effects (e.g., get current time)
	RiskSafe ToolRisk = iota

	// RiskRead - reads data but doesn't modify (e.g., read file, query db)
	RiskRead

	// RiskMutating - modifies files or data (e.g., write file, edit, patch)
	RiskMutating

	// RiskExec - executes arbitrary code (e.g., shell, code_exec)
	RiskExec

	// RiskNetwork - makes network requests (e.g., http fetch, llm call)
	RiskNetwork

	// RiskHigh - combines multiple risks or is irreversible (e.g., rm -rf, db drop)
	RiskHigh
)

func (r ToolRisk) String() string {
	switch r {
	case RiskSafe:
		return "SAFE"
	case RiskRead:
		return "READ"
	case RiskMutating:
		return "MUTATING"
	case RiskExec:
		return "EXEC"
	case RiskNetwork:
		return "NETWORK"
	case RiskHigh:
		return "HIGH"
	default:
		return "UNKNOWN"
	}
}

// ============================================================================
// Tool Classification (extended ToolEntry metadata)
// ============================================================================

// ToolClassification provides fine-grained risk metadata for a tool
type ToolClassification struct {
	Risk       ToolRisk // Primary risk classification
	IsMutating bool     // true if tool can modify filesystem/state
	IsNetwork  bool     // true if tool makes network requests
	IsExec     bool     // true if tool executes arbitrary code
	IsHighRisk bool     // true if operation is irreversible/dangerous

	// RequiresWorkspace indicates the tool operates on workspace files
	// and should be subject to path jailing
	RequiresWorkspace bool

	// Description for audit/confirmation dialogs
	Description string
}

// DefaultClassification returns a safe default classification
func DefaultClassification() ToolClassification {
	return ToolClassification{
		Risk:        RiskSafe,
		Description: "unknown tool",
	}
}

// ============================================================================
// Policy Decision
// ============================================================================

// PolicyDecision is the result of evaluating a tool call against the current mode
type PolicyDecision struct {
	Allow        bool   // true if the operation is allowed
	NeedsConfirm bool   // true if user confirmation is required
	Reason       string // explanation for the decision
}

// Allowed returns a PolicyDecision that allows the operation
func Allowed() PolicyDecision {
	return PolicyDecision{Allow: true}
}

// Denied returns a PolicyDecision that denies the operation
func Denied(reason string) PolicyDecision {
	return PolicyDecision{Allow: false, Reason: reason}
}

// NeedsConfirmation returns a PolicyDecision that requires user confirmation
func NeedsConfirmation(reason string) PolicyDecision {
	return PolicyDecision{Allow: true, NeedsConfirm: true, Reason: reason}
}

// ============================================================================
// Policy Engine
// ============================================================================

// PolicyEngine evaluates tool calls against the current mode and classification
type PolicyEngine struct {
	mu sync.RWMutex

	// Default mode for new runs
	defaultMode AgentMode

	// Tool classifications (by tool name)
	classifications map[string]ToolClassification

	// Per-mode tool allowlists (if set, only these tools are allowed in that mode)
	modeAllowlists map[AgentMode]map[string]bool

	// Per-mode tool denylists (these tools are always denied in that mode)
	modeDenylists map[AgentMode]map[string]bool

	// Confirmation callback (for BUILD mode)
	confirmCallback func(toolName string, input any, classification ToolClassification) bool
}

// NewPolicyEngine creates a new policy engine with sensible defaults
func NewPolicyEngine() *PolicyEngine {
	pe := &PolicyEngine{
		defaultMode:     ModeBuild,
		classifications: make(map[string]ToolClassification),
		modeAllowlists:  make(map[AgentMode]map[string]bool),
		modeDenylists:   make(map[AgentMode]map[string]bool),
	}

	// Initialize default denylists
	pe.modeDenylists[ModePlan] = make(map[string]bool)
	pe.modeDenylists[ModeBuild] = make(map[string]bool)
	pe.modeDenylists[ModeAuto] = make(map[string]bool)

	return pe
}

// SetDefaultMode sets the default mode for new runs
func (pe *PolicyEngine) SetDefaultMode(mode AgentMode) {
	pe.mu.Lock()
	defer pe.mu.Unlock()
	pe.defaultMode = mode
}

// DefaultMode returns the default mode
func (pe *PolicyEngine) DefaultMode() AgentMode {
	pe.mu.RLock()
	defer pe.mu.RUnlock()
	return pe.defaultMode
}

// RegisterClassification registers the risk classification for a tool
func (pe *PolicyEngine) RegisterClassification(toolName string, class ToolClassification) {
	pe.mu.Lock()
	defer pe.mu.Unlock()
	pe.classifications[toolName] = class
}

// GetClassification returns the classification for a tool
func (pe *PolicyEngine) GetClassification(toolName string) ToolClassification {
	pe.mu.RLock()
	defer pe.mu.RUnlock()
	if class, ok := pe.classifications[toolName]; ok {
		return class
	}
	return DefaultClassification()
}

// DenyInMode adds a tool to the denylist for a specific mode
func (pe *PolicyEngine) DenyInMode(mode AgentMode, toolNames ...string) {
	pe.mu.Lock()
	defer pe.mu.Unlock()
	if pe.modeDenylists[mode] == nil {
		pe.modeDenylists[mode] = make(map[string]bool)
	}
	for _, name := range toolNames {
		pe.modeDenylists[mode][name] = true
	}
}

// AllowOnlyInMode sets an allowlist for a mode (only these tools are allowed)
func (pe *PolicyEngine) AllowOnlyInMode(mode AgentMode, toolNames ...string) {
	pe.mu.Lock()
	defer pe.mu.Unlock()
	pe.modeAllowlists[mode] = make(map[string]bool)
	for _, name := range toolNames {
		pe.modeAllowlists[mode][name] = true
	}
}

// SetConfirmCallback sets the callback for BUILD mode confirmations
func (pe *PolicyEngine) SetConfirmCallback(cb func(toolName string, input any, classification ToolClassification) bool) {
	pe.mu.Lock()
	defer pe.mu.Unlock()
	pe.confirmCallback = cb
}

// Evaluate checks if a tool call is allowed under the given mode
func (pe *PolicyEngine) Evaluate(mode AgentMode, toolName string, input any) PolicyDecision {
	pe.mu.RLock()
	defer pe.mu.RUnlock()

	class := pe.classifications[toolName]
	if class.Risk == 0 && class.Description == "" {
		class = DefaultClassification()
	}

	// Check explicit denylist first
	if denylist, ok := pe.modeDenylists[mode]; ok {
		if denylist[toolName] {
			return Denied(fmt.Sprintf("tool %q is explicitly denied in %s mode", toolName, mode))
		}
	}

	// Check allowlist if set
	if allowlist, ok := pe.modeAllowlists[mode]; ok && len(allowlist) > 0 {
		if !allowlist[toolName] {
			return Denied(fmt.Sprintf("tool %q is not in allowlist for %s mode", toolName, mode))
		}
	}

	// Mode-specific policy evaluation
	switch mode {
	case ModePlan:
		return pe.evaluatePlanMode(toolName, class)
	case ModeBuild:
		return pe.evaluateBuildMode(toolName, class, input)
	case ModeAuto:
		return pe.evaluateAutoMode(toolName, class)
	default:
		return Denied("unknown mode")
	}
}

// evaluatePlanMode - read-only, no mutations/exec/network
func (pe *PolicyEngine) evaluatePlanMode(toolName string, class ToolClassification) PolicyDecision {
	switch class.Risk {
	case RiskSafe, RiskRead:
		return Allowed()
	case RiskMutating:
		return Denied(fmt.Sprintf("tool %q is mutating; not allowed in PLAN mode", toolName))
	case RiskExec:
		return Denied(fmt.Sprintf("tool %q executes code; not allowed in PLAN mode", toolName))
	case RiskNetwork:
		return Denied(fmt.Sprintf("tool %q makes network requests; not allowed in PLAN mode", toolName))
	case RiskHigh:
		return Denied(fmt.Sprintf("tool %q is high-risk; not allowed in PLAN mode", toolName))
	default:
		// Unknown risk - deny by default in plan mode
		return Denied(fmt.Sprintf("tool %q has unknown risk; denied in PLAN mode", toolName))
	}
}

// evaluateBuildMode - mutations allowed but may need confirmation
func (pe *PolicyEngine) evaluateBuildMode(toolName string, class ToolClassification, input any) PolicyDecision {
	switch class.Risk {
	case RiskSafe, RiskRead:
		return Allowed()
	case RiskMutating:
		return NeedsConfirmation(fmt.Sprintf("tool %q will modify files/data", toolName))
	case RiskExec:
		return NeedsConfirmation(fmt.Sprintf("tool %q will execute code", toolName))
	case RiskNetwork:
		// Network is generally allowed in BUILD mode (for LLM calls etc)
		return Allowed()
	case RiskHigh:
		return NeedsConfirmation(fmt.Sprintf("tool %q is high-risk and may be irreversible", toolName))
	default:
		return NeedsConfirmation(fmt.Sprintf("tool %q has unknown risk", toolName))
	}
}

// evaluateAutoMode - everything allowed (use with caution)
func (pe *PolicyEngine) evaluateAutoMode(toolName string, class ToolClassification) PolicyDecision {
	// Even in AUTO mode, we might want to log high-risk operations
	return Allowed()
}
