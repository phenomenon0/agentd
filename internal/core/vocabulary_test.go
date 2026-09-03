package core

import (
	"os"
	"regexp"
	"testing"
)

// knownRunEventTypes is hand-kept, and a hand-kept copy of a const block is a
// copy that drifts. It drifts in a way that is invisible until someone's first
// foreign append is rejected for a type agentd itself emits -- so the copy is
// pinned against its source here, failing in BOTH directions: a const missing
// from the set (a type agentd writes but will not accept back) and a set entry
// with no const (a name the boundary accepts that nothing in agentd means).
func TestEventVocabularyIsComplete(t *testing.T) {
	src, err := os.ReadFile("runlog.go")
	if err != nil {
		t.Fatal(err)
	}
	declared := map[RunEventType]bool{}
	for _, m := range regexp.MustCompile(`RunEventType = "([^"]+)"`).FindAllSubmatch(src, -1) {
		declared[RunEventType(m[1])] = true
	}
	if len(declared) == 0 {
		t.Fatal("parsed zero event types from runlog.go: the regex, not the vocabulary, is broken")
	}
	for typ := range declared {
		if !knownRunEventTypes[typ] {
			t.Errorf("%s is declared but not in knownRunEventTypes: agentd emits it, POST /runs/{id}/events would reject it", typ)
		}
	}
	for typ := range knownRunEventTypes {
		if !declared[typ] {
			t.Errorf("%s is in knownRunEventTypes but declared nowhere: the boundary accepts a name agentd has no meaning for", typ)
		}
	}
}
