package core

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// ============================================================================
// Workspace Jail Tests - Security-critical path traversal/symlink escape tests
// ============================================================================

func TestWorkspaceSafePath_BlocksTraversal(t *testing.T) {
	root := t.TempDir()
	ws := mustWorkspace(t, root)

	// These should ALL be blocked
	blocked := []string{
		"../outside.txt",
		"..",
		"../../etc/passwd",
		"./../x",
		"a/../../x",
		"a/b/../../../x",
		"./../../x",
	}

	for _, p := range blocked {
		t.Run("blocked_"+sanitizeName(p), func(t *testing.T) {
			_, err := ws.SafePath(p)
			if err == nil {
				t.Fatalf("expected error for path %q but got none", p)
			}
		})
	}
}

func TestWorkspaceSafePath_BlocksAbsolutePaths(t *testing.T) {
	root := t.TempDir()
	ws := mustWorkspace(t, root)

	// Absolute paths outside workspace should be blocked
	blocked := []string{
		"/etc/passwd",
		"/tmp/x",
		"/",
	}

	// Add platform-specific paths
	if runtime.GOOS == "windows" {
		blocked = append(blocked, "C:\\Windows\\System32", "C:\\", "\\\\server\\share")
	} else {
		blocked = append(blocked, "/home/user/.ssh/id_rsa", "/var/log/syslog")
	}

	for _, p := range blocked {
		t.Run("blocked_abs_"+sanitizeName(p), func(t *testing.T) {
			_, err := ws.SafePath(p)
			if err == nil {
				t.Fatalf("expected error for absolute path %q but got none", p)
			}
		})
	}
}

func TestWorkspaceSafePath_AllowsValidPaths(t *testing.T) {
	root := t.TempDir()
	ws := mustWorkspace(t, root)

	// Create some test structure
	mustMkdir(t, filepath.Join(root, "a", "b"))
	mustWriteFile(t, filepath.Join(root, "calc.go"), "package main")
	mustWriteFile(t, filepath.Join(root, "a", "b", "c.txt"), "content")

	valid := []string{
		"calc.go",
		"./calc.go",
		"a/b/c.txt",
		"a/../a/b/c.txt", // cleans to a/b/c.txt, inside root
		"./a/b/../b/c.txt",
		".",
	}

	for _, p := range valid {
		t.Run("valid_"+sanitizeName(p), func(t *testing.T) {
			abs, err := ws.SafePath(p)
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", p, err)
			}
			// Verify result is under root
			if !isUnderRoot(abs, root) {
				t.Fatalf("resolved path escaped root: root=%q abs=%q", root, abs)
			}
		})
	}
}

func TestWorkspaceSafePath_BlocksSymlinkEscape_DirectSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink permissions vary on Windows")
	}

	root := t.TempDir()
	outside := t.TempDir()
	ws := mustWorkspace(t, root)

	// Create: root/link -> outside
	link := filepath.Join(root, "link")
	mustSymlink(t, outside, link)

	// Also create a file in outside to make it more realistic
	mustWriteFile(t, filepath.Join(outside, "secret.txt"), "secret data")

	// Attempt to resolve path that would escape via symlink
	_, err := ws.SafePath("link/secret.txt")
	if err == nil {
		t.Fatalf("expected error for symlink escape via direct symlink")
	}

	// Even just accessing the symlink should fail
	_, err = ws.SafePath("link")
	if err == nil {
		t.Fatalf("expected error for symlink pointing outside workspace")
	}
}

func TestWorkspaceSafePath_BlocksSymlinkEscape_NestedSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink permissions vary on Windows")
	}

	root := t.TempDir()
	outside := t.TempDir()
	ws := mustWorkspace(t, root)

	// Create: root/a/b -> outside
	mustMkdir(t, filepath.Join(root, "a"))
	mustSymlink(t, outside, filepath.Join(root, "a", "b"))

	// Create secret file outside
	mustWriteFile(t, filepath.Join(outside, "secret.txt"), "secret data")

	_, err := ws.SafePath("a/b/secret.txt")
	if err == nil {
		t.Fatalf("expected error for nested symlink escape")
	}
}

func TestWorkspaceSafePath_BlocksSymlinkEscape_ParentDirSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink permissions vary on Windows")
	}

	root := t.TempDir()
	outside := t.TempDir()
	ws := mustWorkspace(t, root)

	// Create: root/parent -> outside (directory symlink)
	mustMkdir(t, outside)
	mustSymlink(t, outside, filepath.Join(root, "parent"))

	// Create file inside outside dir
	mustWriteFile(t, filepath.Join(outside, "file.txt"), "data")

	_, err := ws.SafePath("parent/file.txt")
	if err == nil {
		t.Fatalf("expected error for parent directory symlink escape")
	}
}

func TestWorkspaceSafePath_BlocksSymlinkLoop(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink permissions vary on Windows")
	}

	root := t.TempDir()
	ws := mustWorkspace(t, root)

	// Create self-referential loop: root/loop -> root/loop
	loop := filepath.Join(root, "loop")
	mustSymlink(t, loop, loop)

	_, err := ws.SafePath("loop/x.txt")
	if err == nil {
		t.Fatalf("expected error for symlink loop")
	}
}

func TestWorkspaceSafePath_BlocksMutualSymlinkLoop(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink permissions vary on Windows")
	}

	root := t.TempDir()
	ws := mustWorkspace(t, root)

	// Create mutual loop: a -> b, b -> a
	a := filepath.Join(root, "a")
	b := filepath.Join(root, "b")

	// Must create b first pointing to a (which doesn't exist yet)
	mustSymlink(t, a, b)
	mustSymlink(t, b, a)

	_, err := ws.SafePath("a/x.txt")
	if err == nil {
		t.Fatalf("expected error for mutual symlink loop")
	}
}

func TestWorkspaceSafePath_AllowsInternalSymlinks(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink permissions vary on Windows")
	}

	root := t.TempDir()
	ws := mustWorkspace(t, root)

	// Create internal directory and file
	mustMkdir(t, filepath.Join(root, "real"))
	mustWriteFile(t, filepath.Join(root, "real", "file.txt"), "content")

	// Create symlink inside workspace pointing to another location inside workspace
	mustSymlink(t, filepath.Join(root, "real"), filepath.Join(root, "alias"))

	// This should be ALLOWED because target is inside workspace
	abs, err := ws.SafePath("alias/file.txt")
	if err != nil {
		t.Fatalf("unexpected error for internal symlink: %v", err)
	}

	// Verify it resolved correctly
	if !isUnderRoot(abs, root) {
		t.Fatalf("internal symlink resolved outside root: %q", abs)
	}
}

func TestWorkspaceSafePath_NullByteInjection(t *testing.T) {
	root := t.TempDir()
	ws := mustWorkspace(t, root)

	// Null byte injection attempts
	nullPaths := []string{
		"file.txt\x00.jpg",
		"a\x00/b",
		"\x00etc/passwd",
	}

	for _, p := range nullPaths {
		t.Run("null_byte", func(t *testing.T) {
			_, err := ws.SafePath(p)
			if err == nil {
				t.Fatalf("expected error for null byte in path")
			}
		})
	}
}

func TestWorkspaceSafePath_UnicodeNormalization(t *testing.T) {
	root := t.TempDir()
	ws := mustWorkspace(t, root)

	// Create a file with a normal name
	mustWriteFile(t, filepath.Join(root, "test.txt"), "content")

	// Various unicode edge cases
	// These should either resolve to the same file or fail safely
	unicodePaths := []string{
		"test.txt",
		"./test.txt",
		"test\u002etxt", // . as unicode
	}

	for _, p := range unicodePaths {
		t.Run("unicode_"+sanitizeName(p), func(t *testing.T) {
			abs, err := ws.SafePath(p)
			if err != nil {
				// Error is acceptable for unusual unicode
				return
			}
			if !isUnderRoot(abs, root) {
				t.Fatalf("unicode path resolved outside root: %q", abs)
			}
		})
	}
}

func TestWorkspaceSafePath_EmptyAndDotPaths(t *testing.T) {
	root := t.TempDir()
	ws := mustWorkspace(t, root)

	// Empty string should resolve to workspace root or error
	abs, err := ws.SafePath("")
	if err == nil {
		if abs != root && !isUnderRoot(abs, root) {
			t.Fatalf("empty path resolved outside root: %q", abs)
		}
	}

	// Single dot should resolve to workspace root
	abs, err = ws.SafePath(".")
	if err != nil {
		t.Fatalf("unexpected error for '.': %v", err)
	}
	// Normalize both paths before comparison
	absClean := filepath.Clean(abs)
	rootClean := filepath.Clean(root)
	if absClean != rootClean {
		t.Fatalf("'.' resolved to %q, expected %q", absClean, rootClean)
	}
}

func TestWorkspaceSafePath_DoubleSlashes(t *testing.T) {
	root := t.TempDir()
	ws := mustWorkspace(t, root)

	// Create test file
	mustMkdir(t, filepath.Join(root, "a", "b"))
	mustWriteFile(t, filepath.Join(root, "a", "b", "c.txt"), "content")

	// Double slashes should be normalized
	paths := []string{
		"a//b/c.txt",
		"a/b//c.txt",
		"./a//b//c.txt",
	}

	for _, p := range paths {
		t.Run("doubleslash_"+sanitizeName(p), func(t *testing.T) {
			abs, err := ws.SafePath(p)
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", p, err)
			}
			if !isUnderRoot(abs, root) {
				t.Fatalf("path resolved outside root: %q", abs)
			}
		})
	}
}

// ============================================================================
// Test Helpers
// ============================================================================

func mustWorkspace(t *testing.T, root string) *Workspace {
	t.Helper()
	config := DefaultWorkspaceConfig(root)
	ws, err := NewWorkspace(config)
	if err != nil {
		t.Fatalf("NewWorkspace(%q): %v", root, err)
	}
	return ws
}

func mustMkdir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", path, err)
	}
}

func mustWriteFile(t *testing.T, path, content string) {
	t.Helper()
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", dir, err)
	}
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatalf("WriteFile(%q): %v", path, err)
	}
}

func mustSymlink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink not supported/allowed: %v", err)
	}
}

func isUnderRoot(path, root string) bool {
	// Clean and ensure trailing separator handling
	path = filepath.Clean(path)
	root = filepath.Clean(root)

	// Path must start with root
	if path == root {
		return true
	}
	return strings.HasPrefix(path, root+string(filepath.Separator))
}

func sanitizeName(s string) string {
	// Replace problematic characters for test names
	s = strings.ReplaceAll(s, "/", "_")
	s = strings.ReplaceAll(s, "\\", "_")
	s = strings.ReplaceAll(s, ".", "_")
	s = strings.ReplaceAll(s, " ", "_")
	s = strings.ReplaceAll(s, "\x00", "NULL")
	if len(s) > 30 {
		s = s[:30]
	}
	if s == "" {
		s = "empty"
	}
	return s
}
