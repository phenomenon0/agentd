// ============================================================================
// Workspace Tools - Search and File Operations
// ============================================================================
// Provides workspace_search (ripgrep-based) and path sandboxing

package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
)

// ============================================================================
// Workspace Search
// ============================================================================

// WorkspaceSearchResult represents a single search match
type WorkspaceSearchResult struct {
	File    string `json:"file"`
	Line    int    `json:"line"`
	Content string `json:"content"`
}

// WorkspaceSearchResponse represents the full search response
type WorkspaceSearchResponse struct {
	Query     string                  `json:"query"`
	Results   []WorkspaceSearchResult `json:"results"`
	TotalHits int                     `json:"total_hits"`
	Truncated bool                    `json:"truncated"`
	Error     string                  `json:"error,omitempty"`
}

// WorkspaceSearch searches files in the workspace using ripgrep or grep
func WorkspaceSearch(ctx context.Context, workspaceRoot, query, glob string, maxResults int) (*WorkspaceSearchResponse, error) {
	if maxResults <= 0 {
		maxResults = 20
	}
	if maxResults > 100 {
		maxResults = 100
	}

	// Try ripgrep first (faster, better output)
	results, err := searchWithRipgrep(ctx, workspaceRoot, query, glob, maxResults)
	if err == nil {
		return results, nil
	}

	// Fallback to grep
	return searchWithGrep(ctx, workspaceRoot, query, glob, maxResults)
}

// searchWithRipgrep uses rg for fast searching
func searchWithRipgrep(ctx context.Context, workspaceRoot, query, glob string, maxResults int) (*WorkspaceSearchResponse, error) {
	// Check if rg is available
	_, err := exec.LookPath("rg")
	if err != nil {
		return nil, fmt.Errorf("ripgrep not found: %w", err)
	}

	args := []string{
		"--json",
		"--max-count", fmt.Sprintf("%d", maxResults*2), // Get more to account for context
		"--no-heading",
		"--line-number",
	}

	// Add glob filter if specified
	if glob != "" {
		args = append(args, "--glob", glob)
	}

	// Add query and path
	args = append(args, query, workspaceRoot)

	cmd := exec.CommandContext(ctx, "rg", args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err = cmd.Run()
	// rg returns exit code 1 if no matches, which is not an error for us
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok && exitErr.ExitCode() == 1 {
			// No matches found
			return &WorkspaceSearchResponse{
				Query:   query,
				Results: []WorkspaceSearchResult{},
			}, nil
		}
		return nil, fmt.Errorf("ripgrep failed: %w (stderr: %s)", err, stderr.String())
	}

	// Parse JSON output
	results := make([]WorkspaceSearchResult, 0, maxResults)
	lines := strings.Split(stdout.String(), "\n")

	for _, line := range lines {
		if line == "" {
			continue
		}
		if len(results) >= maxResults {
			break
		}

		var rgMsg struct {
			Type string `json:"type"`
			Data struct {
				Path struct {
					Text string `json:"text"`
				} `json:"path"`
				Lines struct {
					Text string `json:"text"`
				} `json:"lines"`
				LineNumber int `json:"line_number"`
			} `json:"data"`
		}

		if err := json.Unmarshal([]byte(line), &rgMsg); err != nil {
			continue
		}

		if rgMsg.Type == "match" {
			// Make path relative to workspace
			relPath, _ := filepath.Rel(workspaceRoot, rgMsg.Data.Path.Text)
			if relPath == "" {
				relPath = rgMsg.Data.Path.Text
			}

			results = append(results, WorkspaceSearchResult{
				File:    relPath,
				Line:    rgMsg.Data.LineNumber,
				Content: strings.TrimSpace(rgMsg.Data.Lines.Text),
			})
		}
	}

	return &WorkspaceSearchResponse{
		Query:     query,
		Results:   results,
		TotalHits: len(results),
		Truncated: len(lines) > maxResults,
	}, nil
}

// searchWithGrep falls back to grep when ripgrep is not available
func searchWithGrep(ctx context.Context, workspaceRoot, query, glob string, maxResults int) (*WorkspaceSearchResponse, error) {
	args := []string{
		"-rn",                                 // recursive, line numbers
		"--include=" + sanitizeGlob(glob),     // file pattern
		"-m", fmt.Sprintf("%d", maxResults*2), // max matches per file
		query,
		workspaceRoot,
	}

	// If no glob specified, search all files
	if glob == "" {
		args = []string{
			"-rn",
			"-m", fmt.Sprintf("%d", maxResults*2),
			query,
			workspaceRoot,
		}
	}

	cmd := exec.CommandContext(ctx, "grep", args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok && exitErr.ExitCode() == 1 {
			// No matches found
			return &WorkspaceSearchResponse{
				Query:   query,
				Results: []WorkspaceSearchResult{},
			}, nil
		}
		return nil, fmt.Errorf("grep failed: %w", err)
	}

	// Parse grep output (format: file:line:content)
	results := make([]WorkspaceSearchResult, 0, maxResults)
	lines := strings.Split(stdout.String(), "\n")

	for _, line := range lines {
		if line == "" {
			continue
		}
		if len(results) >= maxResults {
			break
		}

		parts := strings.SplitN(line, ":", 3)
		if len(parts) < 3 {
			continue
		}

		lineNum := 0
		fmt.Sscanf(parts[1], "%d", &lineNum)

		// Make path relative
		relPath, _ := filepath.Rel(workspaceRoot, parts[0])
		if relPath == "" {
			relPath = parts[0]
		}

		results = append(results, WorkspaceSearchResult{
			File:    relPath,
			Line:    lineNum,
			Content: strings.TrimSpace(parts[2]),
		})
	}

	return &WorkspaceSearchResponse{
		Query:     query,
		Results:   results,
		TotalHits: len(results),
		Truncated: len(lines) > maxResults,
	}, nil
}

// sanitizeGlob converts a user glob to a safe grep include pattern
func sanitizeGlob(glob string) string {
	if glob == "" {
		return "*"
	}
	// Remove any path traversal attempts
	glob = strings.ReplaceAll(glob, "..", "")
	glob = strings.ReplaceAll(glob, "/", "")
	return glob
}

// ============================================================================
// Path Sandboxing
// ============================================================================

// ValidatePath ensures a path is within the workspace and safe
func ValidatePath(workspaceRoot, path string) (string, error) {
	// Reject absolute paths that don't start with workspace
	if filepath.IsAbs(path) {
		if !strings.HasPrefix(path, workspaceRoot) {
			return "", fmt.Errorf("absolute path must be within workspace: %s", path)
		}
		return filepath.Clean(path), nil
	}

	// Make relative path absolute
	absPath := filepath.Join(workspaceRoot, path)
	absPath = filepath.Clean(absPath)

	// Verify it's still within workspace (catches ../ traversal)
	if !strings.HasPrefix(absPath, workspaceRoot) {
		return "", fmt.Errorf("path escapes workspace: %s", path)
	}

	return absPath, nil
}

// IsPathWithinWorkspace checks if a path is within the workspace
func IsPathWithinWorkspace(workspaceRoot, path string) bool {
	_, err := ValidatePath(workspaceRoot, path)
	return err == nil
}
