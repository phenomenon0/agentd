// Package hub exposes research and search services to agentd agents as
// core.Tool instances — each exposed "in the way that makes sense" for the
// underlying system:
//
//   - duma_discover / duma_research / duma_research_status talk to DUMA's
//     local research service (duma/serve.py): multi-source scholarly/model/
//     news discovery across the 18-source registry, and verified research
//     runs (deliberate loop) with per-task status/report polling.
//   - corpus_search talks to the Mini-Exa corpus engine on :8099 (pure
//     retrieval candidates — never evidence by itself).
//   - deepdata_search talks to the DeepData vector server (base configurable,
//     default the canary :18082). Best-effort REST; surfaces the server's
//     own error text when it is down or its schema differs.
//   - dsh_agent shells out to the DeepSeek Harness headless profile
//     (`dsh --profile headless "<task>"`) — a full harness agent session
//     (multi-provider llm-pi-ai routing, subagents) answering one task.
//
// Tool defs are also exported as OpenAI-style JSON (tools.json) so any other
// agent runtime (hermes, HAL-class, etc.) can consume the same surface
// without importing agentd.
package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"time"

	"github.com/phenomenon0/agentd/internal/core"
)

// --------------------------------------------------------------------------
// defaults
// --------------------------------------------------------------------------

const (
	DefaultDumaBase     = "http://127.0.0.1:8910"
	DefaultCorpusBase   = "http://127.0.0.1:8099"
	DefaultDeepDataBase = "http://127.0.0.1:18082"
)

func strArgs(m map[string]any, keys ...string) (string, bool) {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if s, ok2 := v.(string); ok2 && s != "" {
				return s, true
			}
		}
	}
	return "", false
}

func intArgs(m map[string]any, keys ...string) int {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			switch n := v.(type) {
			case float64:
				return int(n)
			case int:
				return n
			}
		}
	}
	return 0
}

func postJSON(ctx context.Context, url string, body any, timeout time.Duration) (string, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, http.MethodPost, url,
		bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "agentd-hub/0.1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("http %d: %s", resp.StatusCode,
			strings.TrimSpace(string(raw))[:min(300, len(raw))])
	}
	return string(raw), nil
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func jmap(s string) (map[string]any, error) {
	var d map[string]any
	if err := json.Unmarshal([]byte(s), &d); err != nil {
		return nil, err
	}
	return d, nil
}

// --------------------------------------------------------------------------
// DUMA service tools
// --------------------------------------------------------------------------

func toolDumaDiscover() core.Tool {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"query": map[string]any{"type": "string",
				"description": "research query (plain language)"},
			"sources": map[string]any{"type": "string",
				"description": "comma list; default all enabled (arxiv,openalex," + "crossref,europepmc,pubmed,hfhub,github,zenodo,gdelt,hn,...)"},
		},
		"required": []string{"query"},
	}
	return core.Tool{
		Name:        "duma_discover",
		Description: "Multi-source scholarly/model/news/dataset discovery across " + "DUMA's source registry. Returns candidates (URL+title) for a query " + "— retrieval, not verified evidence. For verified research use " + "duma_research.",
		Parameters:  schema,
		Risk:        core.RiskNetwork,
		Idempotent:  true,
		Run: func(ctx context.Context, args map[string]any) (string, error) {
			q, _ := strArgs(args, "query")
			base, _ := strArgs(args, "base")
			if base == "" {
				base = DefaultDumaBase
			}
			src, _ := strArgs(args, "sources")
			body := map[string]any{"query": q}
			if src != "" {
				body["sources"] = strings.Split(src, ",")
			}
			return postJSON(ctx, strings.TrimRight(base, "/")+"/search",
				body, 90*time.Second)
		},
	}
}

func toolDumaResearch() core.Tool {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"brief": map[string]any{"type": "string",
				"description": "research brief/question to investigate"},
			"loop": map[string]any{"type": "boolean",
				"description": "use the deliberate loop (hypothesize/adversary/" + "act) instead of the standard brief run; default false"},
			"sources": map[string]any{"type": "string",
				"description": "extra scholarly transports for the loop"},
		},
		"required": []string{"brief"},
	}
	return core.Tool{
		Name:        "duma_research",
		Description: "Start a DUMA verified-research run (claims -> evidence -> " + "report) in the background. Returns a task id; poll with " + "duma_research_status.",
		Parameters:  schema,
		Risk:        core.RiskNetwork,
		Idempotent:  true,
		Run: func(ctx context.Context, args map[string]any) (string, error) {
			brief, _ := strArgs(args, "brief")
			base, _ := strArgs(args, "base")
			if base == "" {
				base = DefaultDumaBase
			}
			body := map[string]any{"brief": brief, "loop": false}
			if v, ok := args["loop"].(bool); ok {
				body["loop"] = v
			}
			if s, ok := strArgs(args, "sources"); ok {
				body["sources"] = strings.Split(s, ",")
			}
			return postJSON(ctx, strings.TrimRight(base, "/")+"/research",
				body, 30*time.Second)
		},
	}
}

func toolDumaResearchStatus() core.Tool {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"task_id": map[string]any{"type": "string",
				"description": "task id from duma_research"},
		},
		"required": []string{"task_id"},
	}
	return core.Tool{
		Name:        "duma_research_status",
		Description: "Poll a DUMA research task: running/failed/done, verdict, " + "claim count, and (when done) the report markdown.",
		Parameters:  schema,
		Risk:        core.RiskNetwork,
		Idempotent:  true,
		Run: func(ctx context.Context, args map[string]any) (string, error) {
			id, _ := strArgs(args, "task_id")
			base, _ := strArgs(args, "base")
			if base == "" {
				base = DefaultDumaBase
			}
			cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(cctx, http.MethodGet,
				strings.TrimRight(base, "/")+"/research/"+id, nil)
			if err != nil {
				return "", err
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return "", err
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
			if resp.StatusCode >= 300 {
				return "", fmt.Errorf("http %d: %s", resp.StatusCode,
					strings.TrimSpace(string(raw))[:min(200, len(raw))])
			}
			return string(raw), nil
		},
	}
}

// --------------------------------------------------------------------------
// Mini-Exa corpus tool
// --------------------------------------------------------------------------

func toolCorpusSearch() core.Tool {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"query": map[string]any{"type": "string"},
			"top_k": map[string]any{"type": "integer", "default": 8},
		},
		"required": []string{"query"},
	}
	return core.Tool{
		Name:        "corpus_search",
		Description: "Retrieve chunk candidates from the local Mini-Exa corpus " + "engine (:8099). Candidates only — treat as retrieval, verify " + "before asserting facts.",
		Parameters:  schema,
		Risk:        core.RiskNetwork,
		Idempotent:  true,
		Run: func(ctx context.Context, args map[string]any) (string, error) {
			q, _ := strArgs(args, "query")
			base, _ := strArgs(args, "base")
			if base == "" {
				base = DefaultCorpusBase
			}
			k := intArgs(args, "top_k")
			if k <= 0 {
				k = 8
			}
			return postJSON(ctx, strings.TrimRight(base, "/")+"/search",
				map[string]any{"query": q, "top_k": k}, 60*time.Second)
		},
	}
}

// --------------------------------------------------------------------------
// DeepData vector tool (best effort; surfaces server errors honestly)
// --------------------------------------------------------------------------

func toolDeepDataSearch() core.Tool {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"query": map[string]any{"type": "string"},
			"top_k": map[string]any{"type": "integer", "default": 5},
			"base": map[string]any{"type": "string",
				"description": "DeepData base URL (default the :18082 canary)"},
		},
		"required": []string{"query"},
	}
	return core.Tool{
		Name:        "deepdata_search",
		Description: "Vector search against DeepData. If the server is down or " + "the payload schema differs, the server's own error text is " + "returned (never guessed results).",
		Parameters:  schema,
		Risk:        core.RiskNetwork,
		Idempotent:  true,
		Run: func(ctx context.Context, args map[string]any) (string, error) {
			q, _ := strArgs(args, "query")
			base, _ := strArgs(args, "base")
			if base == "" {
				base = DefaultDeepDataBase
			}
			k := intArgs(args, "top_k")
			if k <= 0 {
				k = 5
			}
			body := map[string]any{"query": q, "top_k": k}
			for _, p := range []string{"/search", "/v2/search",
				"/v1/search"} {
				out, err := postJSON(ctx, strings.TrimRight(base, "/")+p,
					body, 30*time.Second)
				if err == nil {
					return out, nil
				}
				if strings.Contains(err.Error(), "404") {
					continue
				}
				return "", fmt.Errorf("deepdata %s: %w", p, err)
			}
			return "", fmt.Errorf("deepdata: no known search route answered "+"at %s (server down or different schema); start the canary "+"and retry", base)
		},
	}
}

// --------------------------------------------------------------------------
// DSH agent tool: full harness session for one task
// --------------------------------------------------------------------------

func toolDSHAgent() core.Tool {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"task": map[string]any{"type": "string",
				"description": "one task for a full DSH harness agent (it has " + "subagents and multi-provider model routing)"},
		},
		"required": []string{"task"},
	}
	return core.Tool{
		Name:        "dsh_agent",
		Description: "Run one full DeepSeek Harness agent session " + "(`dsh --profile headless \"<task>\"`): multi-provider LLM routing, " + "tool access, subagents. Returns the final message. Expensive; " + "use for tasks that need a whole agent, not single lookups.",
		Parameters:  schema,
		Risk:        core.RiskHigh,
		Idempotent:  false,
		Run: func(ctx context.Context, args map[string]any) (string, error) {
			task, _ := strArgs(args, "task")
			cctx, cancel := context.WithTimeout(ctx, 20*time.Minute)
			defer cancel()
			cmd := exec.CommandContext(cctx, "dsh", "--profile", "headless",
				task)
			var so, se bytes.Buffer
			cmd.Stdout = &so
			cmd.Stderr = &se
			if err := cmd.Run(); err != nil {
				return "", fmt.Errorf("dsh headless: %w; stderr: %s", err,
					strings.TrimSpace(se.String())[:min(600,
						len(se.String()))])
			}
			return so.String(), nil
		},
	}
}

// Tools returns the full hub registry set.
func Tools() []core.Tool {
	return []core.Tool{
		toolDumaDiscover(),
		toolDumaResearch(),
		toolDumaResearchStatus(),
		toolCorpusSearch(),
		toolDeepDataSearch(),
		toolDSHAgent(),
	}
}

// JSONDefs renders the OpenAI-style tool definitions (for registries other
// than agentd's, e.g. hermes/HAL-class agents).
func JSONDefs() []map[string]any {
	out := make([]map[string]any, 0)
	r := core.NewRegistry(Tools()...)
	for _, d := range r.Defs() {
		f := d.Function
		out = append(out, map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        f.Name,
				"description": f.Description,
				"parameters":  f.Parameters,
			},
		})
	}
	return out
}
