package core

import "context"

// Tool is one callable exposed to the model. Risk drives PolicyEngine;
// Idempotent tells recovery whether an interrupted call may be re-run.
type Tool struct {
	Name        string
	Description string
	Parameters  map[string]any // JSON Schema for the arguments object
	Risk        ToolRisk
	Idempotent  bool
	Run         func(ctx context.Context, args map[string]any) (string, error)
}

// Registry is the per-run tool set. Insertion order is kept so the tool list
// sent to the model is stable across steps (prefix cache friendly).
type Registry struct {
	names []string
	tools map[string]Tool
}

func NewRegistry(tools ...Tool) *Registry {
	r := &Registry{tools: map[string]Tool{}}
	for _, t := range tools {
		r.Add(t)
	}
	return r
}

func (r *Registry) Add(t Tool) {
	if _, ok := r.tools[t.Name]; !ok {
		r.names = append(r.names, t.Name)
	}
	r.tools[t.Name] = t
}

func (r *Registry) Get(name string) (Tool, bool) {
	t, ok := r.tools[name]
	return t, ok
}

func (r *Registry) Idempotent(name string) bool {
	t, ok := r.tools[name]
	return ok && t.Idempotent
}

// Defs renders the registry as OpenAI-style tool definitions.
func (r *Registry) Defs() []ToolDef {
	defs := make([]ToolDef, 0, len(r.names))
	for _, n := range r.names {
		t := r.tools[n]
		defs = append(defs, MakeToolDef(t.Name, t.Description, t.Parameters))
	}
	return defs
}

// classify registers every tool's risk with the policy engine.
func (r *Registry) classify(pe *PolicyEngine) {
	for _, n := range r.names {
		t := r.tools[n]
		pe.RegisterClassification(t.Name, ToolClassification{
			Risk:        t.Risk,
			IsMutating:  t.Risk == RiskMutating,
			IsExec:      t.Risk == RiskExec,
			IsNetwork:   t.Risk == RiskNetwork,
			IsHighRisk:  t.Risk == RiskHigh,
			Description: t.Description,
		})
	}
}
