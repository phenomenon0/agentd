package core

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A journal that records every event but cannot say why a run died is a
// journal you cannot grade runs from: "which runs failed, and why" degrades
// into scanning each run's events for its terminal payload. last_error is the
// one indexed column that answers it, and until Append wrote it, only the
// recovery path did -- so a run that failed in-process (the common case: the
// LLM endpoint is down) left it NULL.
//
// The second assertion is the load-bearing one. Redaction rewrites the
// marshaled payload bytes, not the RunEvent struct, so lifting the reason
// straight off event.Payload.Error would be a one-word "simplification" that
// silently republishes an unredacted key through GetRunInfo -> the HTTP
// layer's "last_error" field. This test fails if anyone makes it.
func TestTerminalEventRecordsWhyTheRunEnded(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "agentd.db")
	store := MustNewSQLiteRunEventStore(dbPath)
	defer store.Close()

	secret := "sk-test-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	run := RunID("failed-in-process")
	for _, ev := range []*RunEvent{
		{RunID: run, Type: RunEventRunStarted, Payload: &RunEventPayload{RunConfig: &RunConfig{UserQuery: "hi"}}},
		{RunID: run, Type: RunEventRunFailed, Payload: &RunEventPayload{
			Error: "llm call failed: 401 Unauthorized for key " + secret}},
	} {
		if err := store.Append(ev); err != nil {
			t.Fatal(err)
		}
	}

	info, err := store.GetRunInfo(t.Context(), run)
	if err != nil {
		t.Fatal(err)
	}
	if info.Status != "failed" {
		t.Fatalf("status = %q, want failed", info.Status)
	}
	if info.LastError == "" {
		t.Fatal("last_error is empty: the run failed in-process and the journal cannot say why")
	}
	if !strings.Contains(info.LastError, "401 Unauthorized") {
		t.Errorf("last_error = %q, want the terminal event's reason", info.LastError)
	}
	if strings.Contains(info.LastError, "sk-test") {
		t.Errorf("last_error leaked a secret: %q -- read the reason from the redacted payload, not event.Payload", info.LastError)
	}
	raw, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "sk-test") {
		t.Error("secret survived on disk in last_error")
	}
}

// A completed run has nothing to explain, and writing "" over a reason the
// recovery path already recorded would erase the only account of a failure
// that a later terminal event does not carry.
func TestTerminalEventDoesNotClobberAnExistingReason(t *testing.T) {
	store := MustNewSQLiteRunEventStore(filepath.Join(t.TempDir(), "agentd.db"))
	defer store.Close()

	run := RunID("no-clobber")
	if err := store.Append(&RunEvent{RunID: run, Type: RunEventRunStarted,
		Payload: &RunEventPayload{RunConfig: &RunConfig{UserQuery: "hi"}}}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetRunStatus(t.Context(), run, RunStatusFailed, "", "node died mid-tool"); err != nil {
		t.Fatal(err)
	}
	if err := store.Append(&RunEvent{RunID: run, Type: RunEventRunCompleted,
		Payload: &RunEventPayload{}}); err != nil {
		t.Fatal(err)
	}

	info, err := store.GetRunInfo(t.Context(), run)
	if err != nil {
		t.Fatal(err)
	}
	if info.LastError != "node died mid-tool" {
		t.Errorf("last_error = %q, want the earlier reason preserved", info.LastError)
	}
}
