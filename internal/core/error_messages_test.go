package core

import (
	"context"
	"net/http"
	"strings"
	"testing"
)

// Two errors in this package are read by someone who must act on them with no
// way to ask a follow-up question: the model (unknown tool -- the string goes
// straight back as the tool result and the next step is chosen from it), and an
// operator whose run just died at the egress guard. An error that names only
// what failed costs its reader a whole round trip to discover what would have
// worked. These assert that both name the alternative as well as the failure.
//
// This is a real regression risk rather than a style preference: both messages
// were one-liners for their whole life, and the shorter form reads perfectly
// fine to anyone who already knows the answer.

func TestUnknownToolNamesTheRegistry(t *testing.T) {
	a := &AgentLoop{config: AgentLoopConfig{Tools: NewRegistry(
		Tool{Name: "read_file"}, Tool{Name: "write_file"}, Tool{Name: "bash"})}}

	_, err := a.executeTool(context.Background(), "readfile", nil)
	if err == nil {
		t.Fatal("no error for an unregistered tool")
	}
	for _, want := range []string{"readfile", "read_file", "write_file", "bash"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error omits %q, so the model cannot correct itself from it in one step: %v", want, err)
		}
	}

	// The empty registry is its own situation: "available tools: " with nothing
	// after it reads as a formatting bug, and sends the model looking for a name
	// that does not exist rather than at the run's configuration.
	empty := &AgentLoop{config: AgentLoopConfig{Tools: NewRegistry()}}
	if _, err := empty.executeTool(context.Background(), "anything", nil); err == nil ||
		!strings.Contains(err.Error(), "no tools registered") {
		t.Errorf("empty registry error = %v; want it to say the run has no tools at all", err)
	}
}

func TestEgressDenialNamesTheKnobAndTheAllowlist(t *testing.T) {
	InstallEgressGuard("api.example.com")

	_, err := http.DefaultTransport.(*http.Transport).DialContext(
		context.Background(), "tcp", "evil.test:443")
	if err == nil {
		t.Fatal("egress guard allowed a host that is not on the allowlist")
	}
	// The hostname alone is what the operator already knew. AGENTD_EGRESS_ALLOW
	// is the only knob that changes the outcome, and the current allowlist is
	// what tells them whether the guard is misconfigured or working as intended.
	for _, want := range []string{"evil.test", "AGENTD_EGRESS_ALLOW", "api.example.com"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("denial omits %q, so the operator cannot tell what to change: %v", want, err)
		}
	}
}
