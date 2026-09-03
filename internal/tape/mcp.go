package tape

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
)

// The MCP surface exists so that an agent with no hook and no adapter -- any
// MCP-capable client on this machine -- can still reach the corpus.
//
// Its most valuable tools are the READ ones. A hook is a better writer than a
// tool call will ever be, because a hook is involuntary: the agent cannot
// forget it, skip it, or summarize itself flatteringly. What an agent genuinely
// wants to CHOOSE to do is ask the corpus a question -- has anyone run this
// task before, which harness finished it, what did it cost -- and that is the
// half that closes the loop. Harnesses write by reflex; agents read on purpose.
//
// Every call here goes over HTTP to the local agentd rather than opening the
// journal directly. That is deliberate: the guards that refuse a foreign write
// into an agentd-driven run live in handleAppendEvents, and a second door into
// the same table would be a second door with no lock on it.

const mcpProtocolVersion = "2024-11-05"

type mcpRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type mcpError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// ServeMCP runs the stdio JSON-RPC loop until in is exhausted.
func ServeMCP(ctx context.Context, baseURL string, in io.Reader, out io.Writer) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 0, 64*1024), 4<<20) // matches the server batch cap
	enc := json.NewEncoder(out)

	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var req mcpRequest
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			continue // an unparseable line has no id to answer on
		}
		// Notifications carry no id and must draw no response at all; replying
		// to one makes a strict client drop the connection.
		if len(req.ID) == 0 {
			continue
		}

		result, rpcErr := mcpDispatch(ctx, baseURL, req)
		resp := map[string]any{"jsonrpc": "2.0", "id": req.ID}
		if rpcErr != nil {
			resp["error"] = rpcErr
		} else {
			resp["result"] = result
		}
		if err := enc.Encode(resp); err != nil {
			return err
		}
	}
	return sc.Err()
}

func mcpDispatch(ctx context.Context, baseURL string, req mcpRequest) (any, *mcpError) {
	switch req.Method {
	case "initialize":
		return map[string]any{
			"protocolVersion": mcpProtocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": "agentd-tape", "version": "0.1.0"},
		}, nil

	case "tools/list":
		return map[string]any{"tools": mcpTools}, nil

	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, &mcpError{Code: -32602, Message: err.Error()}
		}
		text, err := mcpCall(ctx, baseURL, p.Name, p.Arguments)
		if err != nil {
			// Tool failures are reported in-band with isError so the model can
			// read and correct them; only protocol faults use the error channel.
			return map[string]any{
				"content": []any{map[string]any{"type": "text", "text": err.Error()}},
				"isError": true,
			}, nil
		}
		return map[string]any{"content": []any{map[string]any{"type": "text", "text": text}}}, nil
	}
	return nil, &mcpError{Code: -32601, Message: "unknown method " + req.Method}
}

var mcpTools = []map[string]any{
	{
		"name": "tape_compare",
		"description": "Compare how different harnesses did on the same task. Returns one row per " +
			"(task_id, harness, status) with a count. This is the grading query: a task_id is only " +
			"shared when a caller set AGENTD_TASK_ID, so rows with an empty task_id were captured but not graded.",
		"inputSchema": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"task_id": map[string]any{"type": "string", "description": "restrict to one task fingerprint"},
			},
		},
	},
	{
		"name":        "tape_runs",
		"description": "List recorded runs, newest first, across every harness. Includes the failure reason when a run failed.",
		"inputSchema": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"harness": map[string]any{"type": "string", "description": "e.g. hermes, claude-code, agentd"},
				"status":  map[string]any{"type": "string", "description": "running, completed, failed, cancelled"},
				"limit":   map[string]any{"type": "integer", "description": "default 50"},
			},
		},
	},
	{
		"name": "tape_append",
		"description": "Record events for a run this agentd did not drive. Prefer a hook where one exists: " +
			"a hook cannot be forgotten and this can. Refused for runs agentd drives itself.",
		"inputSchema": map[string]any{
			"type":     "object",
			"required": []string{"run_id", "harness", "events"},
			"properties": map[string]any{
				"run_id":  map[string]any{"type": "string", "description": "the harness's own stable id for this episode"},
				"harness": map[string]any{"type": "string", "description": "lowercase name, e.g. cursor, omp"},
				"task_id": map[string]any{"type": "string", "description": "grading key; omit if this run is not part of a comparison"},
				"events": map[string]any{
					"type":        "array",
					"description": "each {type, payload?, metadata?, dedupe_key?}; unknown payload keys are kept verbatim",
					"items":       map[string]any{"type": "object"},
				},
			},
		},
	},
}

func mcpCall(ctx context.Context, baseURL, name string, raw json.RawMessage) (string, error) {
	switch name {
	case "tape_runs":
		var a struct {
			Harness string `json:"harness"`
			Status  string `json:"status"`
			Limit   int    `json:"limit"`
		}
		json.Unmarshal(raw, &a)
		if a.Limit <= 0 {
			a.Limit = 50
		}
		// status is a server-side filter, harness is not -- so when a harness is
		// named the window has to be widened and cut here, or limit would mean
		// "rows scanned" and an agent asking for 20 hermes runs would silently
		// get 2 because the newest 20 rows happened to be Claude's.
		// ponytail: scans the whole corpus; push harness into the query if the
		// tape ever outgrows a single scan.
		window := a.Limit
		if a.Harness != "" {
			window = 5000
		}
		runs, err := fetchRuns(ctx, baseURL, a.Status, window)
		if err != nil {
			return "", err
		}
		var b strings.Builder
		n := 0
		for _, r := range runs {
			if a.Harness != "" && r.Harness != a.Harness {
				continue
			}
			fmt.Fprintf(&b, "%-38s %-12s %-10s %s\n", r.RunID, orDash(r.Harness), r.Status, r.LastError)
			if n++; n == a.Limit {
				break
			}
		}
		return orEmpty(b.String(), "no runs recorded"), nil

	case "tape_compare":
		var a struct {
			TaskID string `json:"task_id"`
		}
		json.Unmarshal(raw, &a)
		runs, err := fetchRuns(ctx, baseURL, "", 5000)
		if err != nil {
			return "", err
		}
		counts := map[string]int{}
		for _, r := range runs {
			if a.TaskID != "" && r.TaskID != a.TaskID {
				continue
			}
			counts[orDash(r.TaskID)+"\x00"+orDash(r.Harness)+"\x00"+r.Status]++
		}
		keys := make([]string, 0, len(counts))
		for k := range counts {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var b strings.Builder
		fmt.Fprintf(&b, "%-24s %-14s %-10s %s\n", "task", "harness", "status", "runs")
		for _, k := range keys {
			f := strings.Split(k, "\x00")
			fmt.Fprintf(&b, "%-24s %-14s %-10s %d\n", f[0], f[1], f[2], counts[k])
		}
		return b.String(), nil

	case "tape_append":
		var a struct {
			RunID   string  `json:"run_id"`
			Harness string  `json:"harness"`
			TaskID  string  `json:"task_id"`
			Events  []Event `json:"events"`
		}
		if err := json.Unmarshal(raw, &a); err != nil {
			return "", err
		}
		res, err := Post(ctx, baseURL, Batch{RunID: a.RunID, Harness: a.Harness, TaskID: a.TaskID, Events: a.Events})
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("appended %d, %d already present (last_seq %d)", res.Appended, res.Duplicates, res.LastSeq), nil
	}
	return "", fmt.Errorf("unknown tool %q", name)
}

// runRow is the listing shape handleListRuns returns.
type runRow struct {
	RunID     string `json:"run_id"`
	Status    string `json:"status"`
	LastError string `json:"last_error"`
	TaskID    string `json:"task_id"`
	Harness   string `json:"harness"`
}

func fetchRuns(ctx context.Context, baseURL, status string, limit int) ([]runRow, error) {
	u := fmt.Sprintf("%s/runs?limit=%d", baseURL, limit)
	if status != "" {
		u += "&status=" + status
	}
	req, err := http.NewRequestWithContext(ctx, "GET", u, nil)
	if err != nil {
		return nil, err
	}
	if tok := os.Getenv("AGENTD_TOKEN"); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("agentd unreachable at %s: %w", baseURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("agentd %s", resp.Status)
	}
	var body struct {
		Runs []runRow `json:"runs"`
	}
	return body.Runs, json.NewDecoder(resp.Body).Decode(&body)
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func orEmpty(s, empty string) string {
	if strings.TrimSpace(s) == "" {
		return empty
	}
	return s
}
