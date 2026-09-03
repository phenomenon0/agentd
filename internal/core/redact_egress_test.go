package core

// M3 acceptance: a planted secret in a tool output never reaches disk, and outbound
// dials to unlisted hosts fail before DNS.

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestJournalRedactsPlantedSecret(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "agentd.db")
	store := MustNewSQLiteRunEventStore(db)
	defer store.Close()

	run := RunID("redact-1")
	secret := "sk-test-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	events := []*RunEvent{
		{RunID: run, Type: RunEventRunStarted, Payload: &RunEventPayload{RunConfig: &RunConfig{UserQuery: "hi"}}},
		{RunID: run, Type: RunEventToolCallCompleted, Payload: &RunEventPayload{
			ToolName: "bash", Output: "found key " + secret + " in output",
			Input: map[string]any{"api_key": secret, "note": "PASSWORD=hunter22secret"}}},
	}
	for _, ev := range events {
		if err := store.Append(ev); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(db)
	if err != nil {
		t.Fatal(err)
	}
	for _, leak := range []string{"sk-test", "hunter22secret"} {
		if strings.Contains(string(raw), leak) {
			t.Errorf("secret %q survived in the journal file", leak)
		}
	}

	// The redacted payload must still be readable JSON.
	got, err := store.Query(run, 0, 10)
	if err != nil || len(got) != 2 {
		t.Fatalf("query: %v (%d events)", err, len(got))
	}
	p, _ := got[1].Payload.(*RunEventPayload)
	if p == nil || !strings.Contains(p.Output.(string), "[REDACTED]") {
		t.Errorf("payload no longer parses or lost the redaction marker: %+v", got[1].Payload)
	}
}

func TestEgressGuardDenyByDefault(t *testing.T) {
	InstallEgressGuard("allowed.example")

	// Unlisted host: denied at dial, before DNS.
	_, err := http.Get("http://denied.example/")
	if err == nil || !strings.Contains(err.Error(), "egress denied") {
		t.Fatalf("want egress denied, got %v", err)
	}

	// Loopback always allowed.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()
	if _, err := http.Get(srv.URL); err != nil {
		t.Fatalf("loopback blocked: %v", err)
	}

	// Allowlisted hostname passes the guard (later DNS failure is fine, just not egress denied).
	_, err = http.Get("http://allowed.example/")
	if err != nil && strings.Contains(err.Error(), "egress denied") {
		t.Fatalf("allowlisted host denied: %v", err)
	}
}
