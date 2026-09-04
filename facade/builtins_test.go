package facade

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Builtins is the only door a host outside this module has to agentd's tool
// set: internal/core is closed to it, so it cannot build the Workspace those
// tools are jailed to and cannot check the jail is there. This test is that
// check, standing in for every caller that can't write it.
//
// It runs the tools rather than counting them because the failure this guards
// is invisible to a count. Builtins used to return tools.Builtins(nil) -- the
// same names, the same length, every field populated -- and the miss only
// showed up as a nil dereference on ws.Root the first time a host actually
// called one. A test that asserted "10 tools, named read_file, write_file..."
// would have passed against it.
func TestBuiltinsAreJailedToTheirRoot(t *testing.T) {
	root := t.TempDir()
	ts, err := Builtins(root)
	if err != nil {
		t.Fatalf("Builtins(%q): %v", root, err)
	}
	by := map[string]Tool{}
	for _, tool := range ts {
		by[tool.Name] = tool
	}
	write, ok := by["write_file"]
	if !ok {
		t.Fatalf("no write_file among %d builtins", len(ts))
	}

	// Inside: the tool has a workspace and uses it.
	if _, err := write.Run(context.Background(), map[string]any{
		"path": "note.txt", "content": "hello",
	}); err != nil {
		t.Fatalf("write inside the root failed: %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(root, "note.txt")); err != nil {
		t.Fatalf("write_file reported success but wrote nothing to the root: %v", err)
	} else if string(b) != "hello" {
		t.Fatalf("wrote %q, want %q", b, "hello")
	}

	// Outside: the jail is what makes handing these to an untrusted prompt
	// survivable, so an escape has to be an error and not a file.
	escape := filepath.Join(t.TempDir(), "escaped.txt")
	if _, err := write.Run(context.Background(), map[string]any{
		"path": escape, "content": "hello",
	}); err == nil {
		t.Fatalf("write_file accepted an absolute path outside the workspace root")
	} else if !strings.Contains(err.Error(), "outside") && !strings.Contains(err.Error(), "workspace") {
		t.Logf("escape rejected, but not for a path reason: %v", err)
	}
	if _, err := os.Stat(escape); err == nil {
		t.Fatalf("write_file escaped the jail and wrote %s", escape)
	}
}
