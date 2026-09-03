package facade

import (
	"os"
	"strings"
	"testing"
)

// agentd must not import fabric. The dependency runs one way -- fabric's
// adapter imports this facade, agentd knows nothing of leases, cells, the bus
// or the task ledger -- and everything downstream rests on it: agentd has to
// build and run standalone on a machine that has never heard of fabric, and
// fabric has to be able to swap its own half without touching this repo.
//
// Until now the rule lived only in a prose comment on fabric's side
// (adapters/agentd/workspace_gate.go), which is to say it was not a rule, it
// was a hope. One `import "github.com/phenomenon0/fabric/store"` added in a
// hurry compiles fine and inverts the architecture silently.
//
// go.mod IS the boundary -- Go cannot compile an import that is not declared
// there -- so reading it is a complete check, not an approximation of one. An
// AST walk over every file would cost three times the lines to prove the same
// thing less directly.
func TestAgentdDoesNotDependOnFabric(t *testing.T) {
	mod, err := os.ReadFile("../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	for i, line := range strings.Split(string(mod), "\n") {
		if strings.Contains(line, "fabric") {
			t.Errorf("go.mod:%d declares a fabric dependency: %s\n"+
				"agentd is the lower layer: fabric imports agentd/facade, never the reverse. "+
				"If the adapter needs something from here, export it from facade instead.",
				i+1, strings.TrimSpace(line))
		}
	}
}
