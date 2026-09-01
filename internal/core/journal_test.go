package core

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func openStore(t *testing.T, path string) *SQLiteRunEventStore {
	t.Helper()
	s, err := NewSQLiteRunEventStoreDefault(path)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// A restarted daemon must continue the sequence, not restart at 1 — otherwise
// resume collides on PRIMARY KEY(run_id, seq).
func TestJournalSeqSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "j.db")
	run := RunID("r1")

	s := openStore(t, path)
	rl := NewRunLog(s)
	for i := 0; i < 3; i++ {
		if err := rl.Emit(&RunEvent{RunID: run, Type: RunEventStepStarted}); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()

	s = openStore(t, path)
	defer s.Close()
	ev := &RunEvent{RunID: run, Type: RunEventStepStarted}
	if err := NewRunLog(s).Emit(ev); err != nil {
		t.Fatal(err)
	}
	if ev.SeqNum != 4 {
		t.Fatalf("seq after reopen = %d, want 4", ev.SeqNum)
	}
}

// Replaying a step must not journal a tool result twice: the store enforces
// the dedupe key, the caller does not have to remember.
func TestJournalDedupeKeyIsUnique(t *testing.T) {
	s := openStore(t, filepath.Join(t.TempDir(), "j.db"))
	defer s.Close()
	run := RunID("r1")
	key := toolDedupeKey(1, "call_1")

	if err := s.Append(&RunEvent{RunID: run, Type: RunEventToolCallCompleted, DedupeKey: key}); err != nil {
		t.Fatal(err)
	}
	err := s.Append(&RunEvent{RunID: run, Type: RunEventToolCallCompleted, DedupeKey: key})
	if !errors.Is(err, ErrDuplicateEvent) {
		t.Fatalf("second append: err = %v, want ErrDuplicateEvent", err)
	}
	// unkeyed events are never deduped
	for i := 0; i < 2; i++ {
		if err := s.Append(&RunEvent{RunID: run, Type: RunEventStepStarted}); err != nil {
			t.Fatal(err)
		}
	}

	got, err := s.QueryByType(run, RunEventToolCallCompleted)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("keyed rows = %d, want 1", len(got))
	}
	if got[0].DedupeKey != key {
		t.Fatalf("stored key = %q, want %q", got[0].DedupeKey, key)
	}
	if ok, _ := s.HasDedupeKey(context.Background(), run, key); !ok {
		t.Fatal("HasDedupeKey = false after append")
	}
}
