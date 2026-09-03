package core

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gobwas/glob"
)

// ============================================================================
// Workspace - Safe file operations with path jailing
// ============================================================================
// The Workspace abstraction provides:
// - Path jailing (prevent escape via ../ or symlinks)
// - Binary file detection
// - Secret content guards
// - Ignore pattern matching (gitignore + agentignore)
// - Atomic writes with backups
// - Size limits

// Workspace represents a sandboxed directory for file operations
type Workspace struct {
	mu sync.RWMutex

	// Root is the absolute path to the workspace root directory
	Root string

	// MaxReadBytes limits how much data can be read in a single operation
	MaxReadBytes int64

	// MaxWriteBytes limits how much data can be written in a single operation
	MaxWriteBytes int64

	// MaxFileSize limits individual file size for operations
	MaxFileSize int64

	// BackupDir is where backups are stored (relative to Root)
	BackupDir string

	// IgnorePatterns are glob patterns for files/dirs to ignore
	// These are loaded from .gitignore and .agentignore
	ignorePatterns []glob.Glob
	ignoreRaw      []string

	// SecretPatterns are regex patterns that indicate secret content
	secretPatterns []*regexp.Regexp

	// Allowlist of paths (if set, only these paths are accessible)
	Allowlist []string

	// Denylist of paths (always inaccessible)
	Denylist []string
}

// WorkspaceConfig configures workspace creation
type WorkspaceConfig struct {
	Root          string
	MaxReadBytes  int64
	MaxWriteBytes int64
	MaxFileSize   int64
	BackupDir     string
	Allowlist     []string
	Denylist      []string
}

// DefaultWorkspaceConfig returns sensible defaults
func DefaultWorkspaceConfig(root string) WorkspaceConfig {
	return WorkspaceConfig{
		Root:          root,
		MaxReadBytes:  10 * 1024 * 1024,  // 10MB per read
		MaxWriteBytes: 10 * 1024 * 1024,  // 10MB per write
		MaxFileSize:   100 * 1024 * 1024, // 100MB max file
		BackupDir:     ".agentscope/backups",
		Denylist: []string{
			".git",
			".env",
			".env.*",
			"*.pem",
			"*.key",
			"*_rsa",
			"*_dsa",
			"*_ecdsa",
			"*_ed25519",
			"id_rsa*",
			"id_dsa*",
			"id_ecdsa*",
			"id_ed25519*",
			"*.p12",
			"*.pfx",
			".aws/credentials",
			".ssh/*",
			"secrets.*",
			"*.secret",
			".npmrc",
			".pypirc",
		},
	}
}

// NewWorkspace creates a workspace with the given config
func NewWorkspace(cfg WorkspaceConfig) (*Workspace, error) {
	// Ensure root exists and is absolute
	absRoot, err := filepath.Abs(cfg.Root)
	if err != nil {
		return nil, fmt.Errorf("invalid workspace root: %w", err)
	}

	// Verify root exists and is a directory
	info, err := os.Stat(absRoot)
	if err != nil {
		return nil, fmt.Errorf("workspace root not accessible: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("workspace root is not a directory: %s", absRoot)
	}

	ws := &Workspace{
		Root:          absRoot,
		MaxReadBytes:  cfg.MaxReadBytes,
		MaxWriteBytes: cfg.MaxWriteBytes,
		MaxFileSize:   cfg.MaxFileSize,
		BackupDir:     cfg.BackupDir,
		Allowlist:     cfg.Allowlist,
		Denylist:      cfg.Denylist,
	}

	// Load ignore patterns
	ws.loadIgnorePatterns()

	// Load secret patterns
	ws.loadSecretPatterns()

	return ws, nil
}

// ============================================================================
// Path Safety
// ============================================================================

// SafePath validates and resolves a path, ensuring it's within the workspace
// Returns the absolute path if valid, or an error if the path escapes the workspace
func (ws *Workspace) SafePath(path string) (string, error) {
	ws.mu.RLock()
	defer ws.mu.RUnlock()

	return ws.safePath(path)
}

func (ws *Workspace) safePath(path string) (string, error) {
	// Handle empty path
	if path == "" {
		return ws.Root, nil
	}

	// SECURITY: Check for null bytes (can truncate paths in C-based syscalls)
	if strings.ContainsRune(path, '\x00') {
		return "", fmt.Errorf("path contains null byte: rejected for security")
	}

	// Clean the path first
	cleanPath := filepath.Clean(path)

	// Make it absolute relative to workspace root
	var absPath string
	if filepath.IsAbs(cleanPath) {
		// Absolute paths must be rejected unless they're under workspace root
		absPath = cleanPath
	} else {
		absPath = filepath.Join(ws.Root, cleanPath)
	}

	// Get canonical root path for comparison
	realRoot, err := filepath.EvalSymlinks(ws.Root)
	if err != nil {
		realRoot = filepath.Clean(ws.Root)
	}

	// SECURITY: Check structural containment first (before any symlink resolution)
	// This catches obvious ../ escapes early
	cleanAbs := filepath.Clean(absPath)
	if !isPathUnder(cleanAbs, realRoot) {
		return "", fmt.Errorf("path escapes workspace: %s", path)
	}

	// Deny/allow lists run on the requested path BEFORE the not-yet-existing
	// early return below — otherwise creating a new .env bypasses the jail.
	relPath, _ := filepath.Rel(ws.Root, absPath)
	for _, pattern := range ws.Denylist {
		if match, _ := filepath.Match(pattern, relPath); match {
			return "", fmt.Errorf("path is denied: %s", path)
		}
		if match, _ := filepath.Match(pattern, filepath.Base(relPath)); match {
			return "", fmt.Errorf("path is denied: %s", path)
		}
	}
	if len(ws.Allowlist) > 0 {
		allowed := false
		for _, pattern := range ws.Allowlist {
			if match, _ := filepath.Match(pattern, relPath); match {
				allowed = true
				break
			}
		}
		if !allowed {
			return "", fmt.Errorf("path not in allowlist: %s", path)
		}
	}

	// SECURITY: Walk the path component by component, checking symlinks at each level
	// This catches symlink escapes that EvalSymlinks on the parent might miss
	if err := ws.validatePathComponents(absPath, realRoot); err != nil {
		return "", err
	}

	// Final check: evaluate full symlink chain (with loop detection via timeout)
	realPath, err := ws.evalSymlinksWithTimeout(absPath, 2*time.Second)
	if err != nil {
		// If EvalSymlinks fails (loop, broken link, etc.), check if the structural
		// path is still safe - this allows creation of new files
		if isPathUnder(cleanAbs, realRoot) {
			// Check if the error is due to non-existent file (ok) vs symlink issue (not ok)
			if os.IsNotExist(err) {
				return absPath, nil
			}
			// Symlink loop or other issue - reject
			return "", fmt.Errorf("symlink resolution failed: %w", err)
		}
		return "", fmt.Errorf("path escapes workspace: %s", path)
	}

	// Final containment check after full symlink resolution
	if !isPathUnder(realPath, realRoot) {
		return "", fmt.Errorf("path escapes workspace after symlink resolution: %s -> %s", path, realPath)
	}

	return absPath, nil
}

// isPathUnder checks if path is under root (handles edge cases properly)
func isPathUnder(path, root string) bool {
	path = filepath.Clean(path)
	root = filepath.Clean(root)

	if path == root {
		return true
	}

	// Ensure root ends with separator for proper prefix matching
	if !strings.HasSuffix(root, string(filepath.Separator)) {
		root = root + string(filepath.Separator)
	}

	return strings.HasPrefix(path, root)
}

// validatePathComponents walks the path component by component checking each symlink
func (ws *Workspace) validatePathComponents(absPath, realRoot string) error {
	// Start from the root and walk down
	current := realRoot
	relPath, err := filepath.Rel(realRoot, absPath)
	if err != nil {
		return fmt.Errorf("cannot compute relative path: %w", err)
	}

	// Handle case where path equals root
	if relPath == "." {
		return nil
	}

	// Check if relative path escapes (starts with ..)
	if strings.HasPrefix(relPath, "..") {
		return fmt.Errorf("path escapes workspace root")
	}

	// Walk each component
	components := strings.Split(relPath, string(filepath.Separator))
	for _, comp := range components {
		if comp == "" || comp == "." {
			continue
		}
		if comp == ".." {
			return fmt.Errorf("path contains parent reference")
		}

		current = filepath.Join(current, comp)

		// Check if this component is a symlink
		info, err := os.Lstat(current)
		if err != nil {
			if os.IsNotExist(err) {
				// Path component doesn't exist - ok for new files
				continue
			}
			return fmt.Errorf("cannot stat path component %s: %w", comp, err)
		}

		if info.Mode()&os.ModeSymlink != 0 {
			// It's a symlink - resolve it and check target
			target, err := os.Readlink(current)
			if err != nil {
				return fmt.Errorf("cannot read symlink %s: %w", comp, err)
			}

			// Make target absolute
			var absTarget string
			if filepath.IsAbs(target) {
				absTarget = target
			} else {
				absTarget = filepath.Join(filepath.Dir(current), target)
			}

			// Clean the target path
			absTarget = filepath.Clean(absTarget)

			// Check if target is within workspace
			if !isPathUnder(absTarget, realRoot) {
				return fmt.Errorf("symlink %s points outside workspace: %s", comp, target)
			}

			// Update current to follow the symlink
			current = absTarget
		}
	}

	return nil
}

// evalSymlinksWithTimeout evaluates symlinks with a timeout to prevent infinite loops
func (ws *Workspace) evalSymlinksWithTimeout(path string, timeout time.Duration) (string, error) {
	type result struct {
		path string
		err  error
	}

	ch := make(chan result, 1)

	go func() {
		resolved, err := filepath.EvalSymlinks(path)
		ch <- result{resolved, err}
	}()

	select {
	case r := <-ch:
		return r.path, r.err
	case <-time.After(timeout):
		return "", fmt.Errorf("symlink resolution timed out (possible loop)")
	}
}

// IsWithinRoot checks if a path is within the workspace root
func (ws *Workspace) IsWithinRoot(path string) bool {
	_, err := ws.SafePath(path)
	return err == nil
}

// RelPath returns the path relative to workspace root
func (ws *Workspace) RelPath(absPath string) (string, error) {
	rel, err := filepath.Rel(ws.Root, absPath)
	if err != nil {
		return "", err
	}
	if strings.HasPrefix(rel, "..") {
		return "", fmt.Errorf("path is outside workspace")
	}
	return rel, nil
}

// ============================================================================
// Binary Detection
// ============================================================================

// IsBinary checks if data appears to be binary content
func IsBinary(data []byte) bool {
	// Check for null bytes (common in binary files)
	if bytes.Contains(data, []byte{0}) {
		return true
	}

	// Check if content is valid UTF-8
	if !utf8.Valid(data) {
		return true
	}

	// Check for high ratio of non-printable characters
	nonPrintable := 0
	for _, b := range data {
		if b < 32 && b != '\n' && b != '\r' && b != '\t' {
			nonPrintable++
		}
	}

	// If more than 10% non-printable, consider binary
	if len(data) > 0 && float64(nonPrintable)/float64(len(data)) > 0.1 {
		return true
	}

	return false
}

// IsBinaryFile checks if a file appears to be binary
func (ws *Workspace) IsBinaryFile(path string) (bool, error) {
	absPath, err := ws.SafePath(path)
	if err != nil {
		return false, err
	}

	f, err := os.Open(absPath)
	if err != nil {
		return false, err
	}
	defer f.Close()

	// Read first 8KB for detection
	buf := make([]byte, 8*1024)
	n, err := f.Read(buf)
	if err != nil && err != io.EOF {
		return false, err
	}

	return IsBinary(buf[:n]), nil
}

// ============================================================================
// Secret Detection
// ============================================================================

// Default secret patterns
var defaultSecretPatterns = []string{
	// API keys (generic)
	`(?i)(api[_-]?key|apikey)\s*[:=]\s*['"]?[a-zA-Z0-9_\-]{20,}['"]?`,
	// AWS
	`AKIA[0-9A-Z]{16}`,
	`(?i)aws[_-]?secret[_-]?access[_-]?key\s*[:=]\s*['"]?[a-zA-Z0-9/+=]{40}['"]?`,
	// GitHub
	`gh[ps]_[a-zA-Z0-9]{36}`,
	`github_pat_[a-zA-Z0-9]{22}_[a-zA-Z0-9]{59}`,
	// Slack
	`xox[baprs]-[0-9]{10,12}-[0-9]{10,12}[a-zA-Z0-9-]*`,
	// Stripe
	`sk_live_[0-9a-zA-Z]{24}`,
	`rk_live_[0-9a-zA-Z]{24}`,
	// Private keys
	`-----BEGIN (RSA |EC |DSA |OPENSSH )?PRIVATE KEY-----`,
	// Generic secrets
	`(?i)(password|passwd|pwd|secret|token)\s*[:=]\s*['"][^'"]{8,}['"]`,
	// Base64 encoded secrets (conservative)
	`(?i)(secret|password|token|key)\s*[:=]\s*['"]?[A-Za-z0-9+/]{40,}={0,2}['"]?`,
	// JWT tokens
	`eyJ[a-zA-Z0-9_-]*\.eyJ[a-zA-Z0-9_-]*\.[a-zA-Z0-9_-]*`,
	// OpenAI
	`sk-[a-zA-Z0-9]{48}`,
	// Anthropic
	`sk-ant-[a-zA-Z0-9-]{40,}`,
}

func (ws *Workspace) loadSecretPatterns() {
	ws.secretPatterns = make([]*regexp.Regexp, 0, len(defaultSecretPatterns))
	for _, pattern := range defaultSecretPatterns {
		if re, err := regexp.Compile(pattern); err == nil {
			ws.secretPatterns = append(ws.secretPatterns, re)
		}
	}
}

// ContainsSecrets checks if content contains potential secrets
func (ws *Workspace) ContainsSecrets(content string) bool {
	ws.mu.RLock()
	defer ws.mu.RUnlock()

	for _, re := range ws.secretPatterns {
		if re.MatchString(content) {
			return true
		}
	}
	return false
}

// RedactSecrets replaces potential secrets with [REDACTED]
func (ws *Workspace) RedactSecrets(content string) string {
	ws.mu.RLock()
	defer ws.mu.RUnlock()

	result := content
	for _, re := range ws.secretPatterns {
		result = re.ReplaceAllString(result, "[REDACTED]")
	}
	return result
}

// ============================================================================
// Ignore Patterns
// ============================================================================

func (ws *Workspace) loadIgnorePatterns() {
	ws.ignorePatterns = make([]glob.Glob, 0)
	ws.ignoreRaw = make([]string, 0)

	// Load .gitignore
	ws.loadIgnoreFile(filepath.Join(ws.Root, ".gitignore"))

	// Load .agentignore (takes precedence)
	ws.loadIgnoreFile(filepath.Join(ws.Root, ".agentignore"))

	// Load .opencodeignore (compatibility)
	ws.loadIgnoreFile(filepath.Join(ws.Root, ".opencodeignore"))
}

func (ws *Workspace) loadIgnoreFile(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		// Convert gitignore pattern to glob
		pattern := line
		if strings.HasPrefix(pattern, "/") {
			pattern = pattern[1:]
		}
		if !strings.HasPrefix(pattern, "**/") && !strings.Contains(pattern, "/") {
			pattern = "**/" + pattern
		}

		if g, err := glob.Compile(pattern); err == nil {
			ws.ignorePatterns = append(ws.ignorePatterns, g)
			ws.ignoreRaw = append(ws.ignoreRaw, line)
		}
	}
}

// IsIgnored checks if a path matches ignore patterns
func (ws *Workspace) IsIgnored(path string) bool {
	ws.mu.RLock()
	defer ws.mu.RUnlock()

	relPath, err := ws.RelPath(path)
	if err != nil {
		relPath = path
	}

	for _, g := range ws.ignorePatterns {
		if g.Match(relPath) {
			return true
		}
	}
	return false
}

// ============================================================================
// File Operations
// ============================================================================

// FileMeta contains metadata about a file
type FileMeta struct {
	Path      string    `json:"path"`
	AbsPath   string    `json:"abs_path,omitempty"`
	Size      int64     `json:"size"`
	Mode      string    `json:"mode"`
	ModTime   time.Time `json:"mod_time"`
	IsDir     bool      `json:"is_dir"`
	SHA256    string    `json:"sha256,omitempty"`
	IsBinary  bool      `json:"is_binary,omitempty"`
	Truncated bool      `json:"truncated,omitempty"`
}

// ReadResult contains the result of reading a file
type ReadResult struct {
	Path      string   `json:"path"`
	Content   string   `json:"content"`
	LineStart int      `json:"line_start"`
	LineEnd   int      `json:"line_end"`
	Truncated bool     `json:"truncated"`
	SHA256    string   `json:"sha256"`
	Meta      FileMeta `json:"meta"`
}

// ReadText reads a text file with line range support
func (ws *Workspace) ReadText(path string, startLine, endLine int, maxBytes int64) (*ReadResult, error) {
	absPath, err := ws.SafePath(path)
	if err != nil {
		return nil, err
	}

	// Check if ignored
	if ws.IsIgnored(absPath) {
		return nil, fmt.Errorf("file is ignored: %s", path)
	}

	// Get file info
	info, err := os.Stat(absPath)
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return nil, fmt.Errorf("path is a directory: %s", path)
	}

	// Check binary
	isBinary, err := ws.IsBinaryFile(path)
	if err != nil {
		return nil, err
	}
	if isBinary {
		return nil, fmt.Errorf("file appears to be binary: %s", path)
	}

	// Apply size limits
	if maxBytes == 0 {
		maxBytes = ws.MaxReadBytes
	}
	if maxBytes > ws.MaxReadBytes {
		maxBytes = ws.MaxReadBytes
	}

	// Read file
	data, err := os.ReadFile(absPath)
	if err != nil {
		return nil, err
	}

	// Calculate hash of full file
	hash := sha256.Sum256(data)
	hashStr := hex.EncodeToString(hash[:])

	// Handle line range
	lines := strings.Split(string(data), "\n")
	if startLine < 1 {
		startLine = 1
	}
	if endLine < 1 || endLine > len(lines) {
		endLine = len(lines)
	}
	if startLine > len(lines) {
		startLine = len(lines)
	}
	if endLine < startLine {
		endLine = startLine
	}

	selectedLines := lines[startLine-1 : endLine]
	content := strings.Join(selectedLines, "\n")

	// Truncate if needed
	truncated := false
	if int64(len(content)) > maxBytes {
		content = content[:maxBytes]
		truncated = true
	}

	relPath, _ := ws.RelPath(absPath)

	return &ReadResult{
		Path:      relPath,
		Content:   content,
		LineStart: startLine,
		LineEnd:   endLine,
		Truncated: truncated,
		SHA256:    hashStr,
		Meta: FileMeta{
			Path:     relPath,
			AbsPath:  absPath,
			Size:     info.Size(),
			Mode:     info.Mode().String(),
			ModTime:  info.ModTime(),
			IsDir:    false,
			SHA256:   hashStr,
			IsBinary: false,
		},
	}, nil
}

// WriteResult contains the result of writing a file
type WriteResult struct {
	Path         string   `json:"path"`
	BytesWritten int64    `json:"bytes_written"`
	BackupPath   string   `json:"backup_path,omitempty"`
	SHA256       string   `json:"sha256"`
	Meta         FileMeta `json:"meta"`
}

// WriteText writes content to a file atomically with optional backup
func (ws *Workspace) WriteText(path, content string, createBackup bool) (*WriteResult, error) {
	absPath, err := ws.SafePath(path)
	if err != nil {
		return nil, err
	}

	// Check size limit
	if int64(len(content)) > ws.MaxWriteBytes {
		return nil, fmt.Errorf("content exceeds max write size (%d > %d)", len(content), ws.MaxWriteBytes)
	}

	// Check for secrets in content
	if ws.ContainsSecrets(content) {
		return nil, fmt.Errorf("content appears to contain secrets; refusing to write")
	}

	// Create backup if file exists
	var backupPath string
	if createBackup {
		if _, err := os.Stat(absPath); err == nil {
			backupPath, err = ws.createBackup(absPath)
			if err != nil {
				return nil, fmt.Errorf("failed to create backup: %w", err)
			}
		}
	}

	// Ensure parent directory exists
	parentDir := filepath.Dir(absPath)
	if err := os.MkdirAll(parentDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create parent directory: %w", err)
	}

	// Write atomically via temp file
	tmpFile, err := os.CreateTemp(parentDir, ".tmp-*")
	if err != nil {
		return nil, fmt.Errorf("failed to create temp file: %w", err)
	}
	tmpPath := tmpFile.Name()
	defer os.Remove(tmpPath) // Clean up on error

	if _, err := tmpFile.WriteString(content); err != nil {
		tmpFile.Close()
		return nil, fmt.Errorf("failed to write temp file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return nil, fmt.Errorf("failed to close temp file: %w", err)
	}

	// Rename to target (atomic on POSIX)
	if err := os.Rename(tmpPath, absPath); err != nil {
		return nil, fmt.Errorf("failed to rename temp file: %w", err)
	}

	// Get final file info
	info, err := os.Stat(absPath)
	if err != nil {
		return nil, err
	}

	hash := sha256.Sum256([]byte(content))
	hashStr := hex.EncodeToString(hash[:])
	relPath, _ := ws.RelPath(absPath)

	return &WriteResult{
		Path:         relPath,
		BytesWritten: info.Size(),
		BackupPath:   backupPath,
		SHA256:       hashStr,
		Meta: FileMeta{
			Path:    relPath,
			AbsPath: absPath,
			Size:    info.Size(),
			Mode:    info.Mode().String(),
			ModTime: info.ModTime(),
			SHA256:  hashStr,
		},
	}, nil
}

// createBackup creates a backup of a file
func (ws *Workspace) createBackup(absPath string) (string, error) {
	backupDir := filepath.Join(ws.Root, ws.BackupDir)
	if err := os.MkdirAll(backupDir, 0755); err != nil {
		return "", err
	}

	relPath, err := ws.RelPath(absPath)
	if err != nil {
		return "", err
	}

	// Create backup filename with timestamp
	timestamp := time.Now().Format("20060102-150405")
	safeName := strings.ReplaceAll(relPath, string(filepath.Separator), "_")
	backupName := fmt.Sprintf("%s.%s.bak", safeName, timestamp)
	backupPath := filepath.Join(backupDir, backupName)

	// Copy file
	src, err := os.Open(absPath)
	if err != nil {
		return "", err
	}
	defer src.Close()

	dst, err := os.Create(backupPath)
	if err != nil {
		return "", err
	}
	defer dst.Close()

	if _, err := io.Copy(dst, src); err != nil {
		return "", err
	}

	return backupPath, nil
}

// ============================================================================
// Directory Operations
// ============================================================================

// ListEntry represents a directory entry
type ListEntry struct {
	Name    string    `json:"name"`
	Type    string    `json:"type"` // "file", "dir", "symlink"
	Size    int64     `json:"size,omitempty"`
	Mode    string    `json:"mode"`
	ModTime time.Time `json:"mod_time"`
}

// ListResult contains the result of listing a directory
type ListResult struct {
	Path      string      `json:"path"`
	Entries   []ListEntry `json:"entries"`
	Truncated bool        `json:"truncated"`
}

// ListDir lists directory contents
func (ws *Workspace) ListDir(path string, maxEntries int, includeHidden bool, depth int) (*ListResult, error) {
	absPath, err := ws.SafePath(path)
	if err != nil {
		return nil, err
	}

	info, err := os.Stat(absPath)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("path is not a directory: %s", path)
	}

	if maxEntries <= 0 {
		maxEntries = 200
	}

	entries := make([]ListEntry, 0)
	truncated := false

	err = filepath.WalkDir(absPath, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil // Skip errors
		}

		// Skip root
		if p == absPath {
			return nil
		}

		// Check depth
		rel, _ := filepath.Rel(absPath, p)
		currentDepth := len(strings.Split(rel, string(filepath.Separator)))
		if depth > 0 && currentDepth > depth {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}

		// Skip hidden files unless requested
		if !includeHidden && strings.HasPrefix(d.Name(), ".") {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}

		// Skip ignored files
		if ws.IsIgnored(p) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}

		// Check limit
		if len(entries) >= maxEntries {
			truncated = true
			return fs.SkipAll
		}

		info, err := d.Info()
		if err != nil {
			return nil
		}

		entryType := "file"
		if d.IsDir() {
			entryType = "dir"
		} else if d.Type()&fs.ModeSymlink != 0 {
			entryType = "symlink"
		}

		relPath, _ := filepath.Rel(absPath, p)
		entries = append(entries, ListEntry{
			Name:    relPath,
			Type:    entryType,
			Size:    info.Size(),
			Mode:    info.Mode().String(),
			ModTime: info.ModTime(),
		})

		return nil
	})

	if err != nil {
		return nil, err
	}

	relPath, _ := ws.RelPath(absPath)

	return &ListResult{
		Path:      relPath,
		Entries:   entries,
		Truncated: truncated,
	}, nil
}

// ============================================================================
// Glob/Search Operations
// ============================================================================

// GlobResult contains files matching a glob pattern
type GlobResult struct {
	Pattern   string   `json:"pattern"`
	Matches   []string `json:"matches"`
	Truncated bool     `json:"truncated"`
}

// Glob finds files matching a pattern
func (ws *Workspace) Glob(pattern string, maxMatches int) (*GlobResult, error) {
	if maxMatches <= 0 {
		maxMatches = 500
	}

	// Compile glob pattern
	g, err := glob.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("invalid glob pattern: %w", err)
	}

	matches := make([]string, 0)
	truncated := false

	err = filepath.WalkDir(ws.Root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}

		// Skip ignored
		if ws.IsIgnored(path) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}

		relPath, err := ws.RelPath(path)
		if err != nil {
			return nil
		}

		if g.Match(relPath) {
			if len(matches) >= maxMatches {
				truncated = true
				return fs.SkipAll
			}
			matches = append(matches, relPath)
		}

		return nil
	})

	if err != nil {
		return nil, err
	}

	return &GlobResult{
		Pattern:   pattern,
		Matches:   matches,
		Truncated: truncated,
	}, nil
}

// GrepMatch represents a single grep match
type GrepMatch struct {
	Path    string `json:"path"`
	Line    int    `json:"line"`
	Column  int    `json:"column,omitempty"`
	Text    string `json:"text"`
	Context string `json:"context,omitempty"`
}

// GrepResult contains grep search results
type GrepResult struct {
	Query     string      `json:"query"`
	IsRegex   bool        `json:"is_regex"`
	Matches   []GrepMatch `json:"matches"`
	Truncated bool        `json:"truncated"`
}

// Grep searches for content in files
func (ws *Workspace) Grep(query string, paths []string, isRegex bool, maxMatches int, contextLines int) (*GrepResult, error) {
	if maxMatches <= 0 {
		maxMatches = 200
	}

	var re *regexp.Regexp
	var err error
	if isRegex {
		re, err = regexp.Compile(query)
		if err != nil {
			return nil, fmt.Errorf("invalid regex: %w", err)
		}
	}

	matches := make([]GrepMatch, 0)
	truncated := false

	// If no paths specified, search all
	if len(paths) == 0 {
		paths = []string{"."}
	}

	for _, searchPath := range paths {
		absPath, err := ws.SafePath(searchPath)
		if err != nil {
			continue
		}

		err = filepath.WalkDir(absPath, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}

			// Skip ignored
			if ws.IsIgnored(path) {
				return nil
			}

			// Skip binary files
			if isBinary, _ := ws.IsBinaryFile(path); isBinary {
				return nil
			}

			// Read file
			data, err := os.ReadFile(path)
			if err != nil {
				return nil
			}

			lines := strings.Split(string(data), "\n")
			relPath, _ := ws.RelPath(path)

			for i, line := range lines {
				var found bool
				var col int

				if isRegex {
					loc := re.FindStringIndex(line)
					if loc != nil {
						found = true
						col = loc[0] + 1
					}
				} else {
					idx := strings.Index(strings.ToLower(line), strings.ToLower(query))
					if idx >= 0 {
						found = true
						col = idx + 1
					}
				}

				if found {
					if len(matches) >= maxMatches {
						truncated = true
						return fs.SkipAll
					}

					match := GrepMatch{
						Path:   relPath,
						Line:   i + 1,
						Column: col,
						Text:   line,
					}

					// Add context if requested
					if contextLines > 0 {
						start := i - contextLines
						if start < 0 {
							start = 0
						}
						end := i + contextLines + 1
						if end > len(lines) {
							end = len(lines)
						}
						match.Context = strings.Join(lines[start:end], "\n")
					}

					matches = append(matches, match)
				}
			}

			return nil
		})

		if truncated {
			break
		}
	}

	return &GrepResult{
		Query:     query,
		IsRegex:   isRegex,
		Matches:   matches,
		Truncated: truncated,
	}, nil
}
