package tools

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"

	"github.com/phenomenon0/agentd/internal/core"
)

// Builtins returns the file, shell and web tools, jailed to ws.
func Builtins(ws *core.Workspace) []core.Tool {
	return []core.Tool{
		{Name: "read_file", Description: "Read the contents of a file", Risk: core.RiskRead, Idempotent: true,
			Parameters: schema([]string{"path"}, "path", "Path to the file to read (relative to workspace)"),
			Run:        func(_ context.Context, a map[string]any) (string, error) { return readFile(ws, a) }},
		{Name: "write_file", Description: "Write content to a file (creates or overwrites)", Risk: core.RiskMutating, Idempotent: true,
			Parameters: schema([]string{"path", "content"}, "path", "Path to the file to write (relative to workspace)", "content", "Content to write to the file"),
			Run:        func(_ context.Context, a map[string]any) (string, error) { return writeFile(ws, a) }},
		{Name: "edit_file", Description: "Edit a file by replacing specific text. Use read_file first to see current content.", Risk: core.RiskMutating,
			Parameters: schema([]string{"path", "old_text", "new_text"}, "path", "Path to the file to edit", "old_text", "Exact text to find and replace", "new_text", "Text to replace with"),
			Run:        func(_ context.Context, a map[string]any) (string, error) { return editFile(ws, a) }},
		{Name: "glob", Description: "Find files matching a pattern in the workspace", Risk: core.RiskRead, Idempotent: true,
			Parameters: schema([]string{"pattern"}, "pattern", "Glob pattern to match files (e.g. **/*.go, src/**/*.ts)"),
			Run:        func(_ context.Context, a map[string]any) (string, error) { return glob(ws, a) }},
		{Name: "grep", Description: "Search file contents in the workspace with a regex", Risk: core.RiskRead, Idempotent: true,
			Parameters: schema([]string{"pattern"}, "pattern", "Regex to search for", "path", "File or directory to search (default: whole workspace)"),
			Run:        func(_ context.Context, a map[string]any) (string, error) { return grep(ws, a) }},
		{Name: "workspace_search", Description: "Fast text search across the workspace. Use this instead of reading many files to find relevant code.", Risk: core.RiskRead, Idempotent: true,
			Parameters: schema([]string{"query"}, "query", "Search pattern (supports regex)", "glob", "File pattern filter (e.g. *.go, *.py)"),
			Run:        func(ctx context.Context, a map[string]any) (string, error) { return workspaceSearch(ctx, ws, a) }},
		{Name: "bash", Description: "Execute a shell command in the workspace", Risk: core.RiskExec,
			Parameters: schema([]string{"command"}, "command", "Shell command to execute"),
			Run:        func(ctx context.Context, a map[string]any) (string, error) { return bash(ctx, ws, a) }},
		{Name: "fetch_url", Description: "Fetch and read content from a specific URL", Risk: core.RiskNetwork, Idempotent: true,
			Parameters: schema([]string{"url"}, "url", "URL to fetch (must be http or https)"),
			Run:        fetchURL},
	}
}

// schema builds an object schema of string properties from name/description pairs.
func schema(required []string, kv ...string) map[string]any {
	props := map[string]any{}
	for i := 0; i+1 < len(kv); i += 2 {
		props[kv[i]] = map[string]any{"type": "string", "description": kv[i+1]}
	}
	return map[string]any{"type": "object", "properties": props, "required": required}
}

func arg(a map[string]any, k string) (string, error) {
	v, ok := a[k].(string)
	if !ok {
		return "", fmt.Errorf("%s is required", k)
	}
	return v, nil
}

func readFile(ws *core.Workspace, a map[string]any) (string, error) {
	path, err := arg(a, "path")
	if err != nil {
		return "", err
	}
	safe, err := core.ValidatePath(ws.Root, path)
	if err != nil {
		return "", err
	}
	r, err := ws.ReadText(safe, 0, 0, 0)
	if err != nil {
		return "", err
	}
	const maxRead = 50 * 1024
	if len(r.Content) > maxRead {
		return r.Content[:maxRead] + "\n\n... [truncated, file exceeds 50KB]", nil
	}
	return r.Content, nil
}

func writeFile(ws *core.Workspace, a map[string]any) (string, error) {
	path, err := arg(a, "path")
	if err != nil {
		return "", err
	}
	content, err := arg(a, "content")
	if err != nil {
		return "", err
	}
	safe, err := core.ValidatePath(ws.Root, path)
	if err != nil {
		return "", err
	}
	r, err := ws.WriteText(safe, content, true)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("File written: %s (backup: %s)", path, r.BackupPath), nil
}

func editFile(ws *core.Workspace, a map[string]any) (string, error) {
	path, err := arg(a, "path")
	if err != nil {
		return "", err
	}
	oldText, err := arg(a, "old_text")
	if err != nil {
		return "", err
	}
	newText, err := arg(a, "new_text")
	if err != nil {
		return "", err
	}
	safe, err := core.ValidatePath(ws.Root, path)
	if err != nil {
		return "", err
	}
	r, err := ws.ReadText(safe, 0, 0, 0)
	if err != nil {
		return "", err
	}
	if !strings.Contains(r.Content, oldText) {
		return "", fmt.Errorf("old_text not found in file")
	}
	w, err := ws.WriteText(safe, strings.Replace(r.Content, oldText, newText, 1), true)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("File edited: %s (backup: %s)", path, w.BackupPath), nil
}

func glob(ws *core.Workspace, a map[string]any) (string, error) {
	pattern, err := arg(a, "pattern")
	if err != nil {
		return "", err
	}
	r, err := ws.Glob(pattern, 500)
	if err != nil {
		return "", err
	}
	if len(r.Matches) == 0 {
		return "No files found matching pattern", nil
	}
	return strings.Join(r.Matches, "\n"), nil
}

func grep(ws *core.Workspace, a map[string]any) (string, error) {
	pattern, err := arg(a, "pattern")
	if err != nil {
		return "", err
	}
	paths := []string{"."}
	if p, ok := a["path"].(string); ok && p != "" {
		paths = []string{p}
	}
	r, err := ws.Grep(pattern, paths, true, 200, 0)
	if err != nil {
		return "", err
	}
	if len(r.Matches) == 0 {
		return "No matches found", nil
	}
	var out strings.Builder
	for _, m := range r.Matches {
		fmt.Fprintf(&out, "%s:%d: %s\n", m.Path, m.Line, m.Text)
	}
	return out.String(), nil
}

func workspaceSearch(ctx context.Context, ws *core.Workspace, a map[string]any) (string, error) {
	query, err := arg(a, "query")
	if err != nil {
		return "", err
	}
	pattern, _ := a["glob"].(string)
	maxResults := 20
	if mr, ok := a["max_results"].(float64); ok {
		maxResults = int(mr)
	}
	r, err := core.WorkspaceSearch(ctx, ws.Root, query, pattern, maxResults)
	if err != nil {
		return "", err
	}
	if r.Error != "" {
		return "", fmt.Errorf("search error: %s", r.Error)
	}
	if len(r.Results) == 0 {
		return "No matches found for: " + query, nil
	}
	var out strings.Builder
	fmt.Fprintf(&out, "Found %d matches for %q:\n\n", r.TotalHits, query)
	for _, m := range r.Results {
		fmt.Fprintf(&out, "%s:%d: %s\n", m.File, m.Line, m.Content)
	}
	if r.Truncated {
		out.WriteString("\n(Results truncated)")
	}
	return out.String(), nil
}

func bash(ctx context.Context, ws *core.Workspace, a map[string]any) (string, error) {
	command, err := arg(a, "command")
	if err != nil {
		return "", err
	}
	cmd := exec.CommandContext(ctx, "bash", "-c", command)
	cmd.Dir = ws.Root
	// Scrubbed env + no-network user namespace: the subprocess half of egress deny-by-default.
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + ws.Root, "LANG=C.UTF-8"}
	enforced := nsSupported()
	if enforced {
		if err := applyNamespaces(cmd, false); err != nil {
			return "", fmt.Errorf("namespace setup failed: %w", err)
		}
	}
	out, err := cmd.CombinedOutput()
	suffix := ""
	if !enforced {
		suffix = "\n[egress_enforced:false]" // fail loud: userns unavailable, network not cut
	}
	if err != nil {
		return "", fmt.Errorf("command failed: %w\nOutput: %s%s", err, out, suffix)
	}
	return string(out) + suffix, nil
}

// nsSupported probes once whether no-network user namespaces actually work on this host.
var nsSupported = sync.OnceValue(func() bool {
	probe := exec.Command("true")
	if err := applyNamespaces(probe, false); err != nil {
		return false
	}
	return probe.Run() == nil
})

func fetchURL(ctx context.Context, a map[string]any) (string, error) {
	url, err := arg(a, "url")
	if err != nil {
		return "", err
	}
	r, err := core.FetchURL(ctx, url, core.DefaultWebToolsConfig())
	if err != nil {
		return "", err
	}
	if r.Error != "" {
		return "", fmt.Errorf("fetch error: %s", r.Error)
	}
	var out strings.Builder
	if r.Title != "" {
		fmt.Fprintf(&out, "Title: %s\n", r.Title)
	}
	fmt.Fprintf(&out, "URL: %s\n", r.URL)
	if r.Truncated {
		fmt.Fprintf(&out, "(Content truncated, fetched %d bytes)\n", r.BytesFetched)
	}
	out.WriteString("\n--- Content ---\n")
	out.WriteString(r.Content)
	return out.String(), nil
}
