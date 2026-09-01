package core

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSQLiteRunEventStore_BasicOperations(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")

	store, err := NewSQLiteRunEventStoreDefault(dbPath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	runID := RunID("test-run-1")

	// Append events
	events := []*RunEvent{
		{RunID: runID, SeqNum: 1, Type: RunEventRunStarted, Timestamp: time.Now()},
		{RunID: runID, SeqNum: 2, Type: RunEventStepStarted, Timestamp: time.Now()},
		{RunID: runID, SeqNum: 3, Type: RunEventStepCompleted, Timestamp: time.Now()},
		{RunID: runID, SeqNum: 4, Type: RunEventRunCompleted, Timestamp: time.Now()},
	}

	for _, e := range events {
		if err := store.Append(e); err != nil {
			t.Fatalf("failed to append event: %v", err)
		}
	}

	// Query all events
	result, err := store.Query(runID, 0, 100)
	if err != nil {
		t.Fatalf("failed to query events: %v", err)
	}

	if len(result) != len(events) {
		t.Fatalf("expected %d events, got %d", len(events), len(result))
	}

	// Verify order
	if result[0].Type != RunEventRunStarted {
		t.Errorf("first event should be RUN_STARTED, got %s", result[0].Type)
	}
	if result[3].Type != RunEventRunCompleted {
		t.Errorf("last event should be RUN_COMPLETED, got %s", result[3].Type)
	}
}

func TestSQLiteRunEventStore_CrashRecovery(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "crash.db")

	// Phase 1: Write some events and "crash" (close without completing)
	store1, err := NewSQLiteRunEventStoreDefault(dbPath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	runID := RunID("crash-test-run")

	// Write partial run
	eventsPhase1 := []*RunEvent{
		{RunID: runID, SeqNum: 1, Type: RunEventRunStarted, Timestamp: time.Now()},
		{RunID: runID, SeqNum: 2, Type: RunEventStepStarted, Timestamp: time.Now()},
		{RunID: runID, SeqNum: 3, Type: RunEventStepCompleted, Timestamp: time.Now()},
		// Simulate crash - no RUN_COMPLETED
	}

	for _, e := range eventsPhase1 {
		if err := store1.Append(e); err != nil {
			t.Fatalf("failed to append event: %v", err)
		}
	}

	// Close (simulating crash - note we're not calling RUN_COMPLETED)
	store1.Close()

	// Phase 2: Reopen and verify recovery
	store2, err := NewSQLiteRunEventStoreDefault(dbPath)
	if err != nil {
		t.Fatalf("failed to reopen store after crash: %v", err)
	}
	defer store2.Close()

	// Query recovered events
	recovered, err := store2.Query(runID, 0, 100)
	if err != nil {
		t.Fatalf("failed to query recovered events: %v", err)
	}

	if len(recovered) != len(eventsPhase1) {
		t.Fatalf("expected %d recovered events, got %d", len(eventsPhase1), len(recovered))
	}

	// Verify we can identify incomplete runs
	status, err := store2.GetRunStatus(runID)
	if err != nil {
		t.Fatalf("failed to get run status: %v", err)
	}

	if status != "running" {
		t.Errorf("expected status 'running' for incomplete run, got %s", status)
	}

	// Continue the run after recovery
	eventsPhase2 := []*RunEvent{
		{RunID: runID, SeqNum: 4, Type: RunEventStepStarted, Timestamp: time.Now()},
		{RunID: runID, SeqNum: 5, Type: RunEventStepCompleted, Timestamp: time.Now()},
		{RunID: runID, SeqNum: 6, Type: RunEventRunCompleted, Timestamp: time.Now()},
	}

	for _, e := range eventsPhase2 {
		if err := store2.Append(e); err != nil {
			t.Fatalf("failed to append post-crash event: %v", err)
		}
	}

	// Verify complete run
	allEvents, err := store2.ReplayAll(runID)
	if err != nil {
		t.Fatalf("failed to replay all events: %v", err)
	}

	expectedTotal := len(eventsPhase1) + len(eventsPhase2)
	if len(allEvents) != expectedTotal {
		t.Fatalf("expected %d total events after recovery, got %d", expectedTotal, len(allEvents))
	}

	// Verify status is now completed
	status, err = store2.GetRunStatus(runID)
	if err != nil {
		t.Fatalf("failed to get final status: %v", err)
	}

	if status != "completed" {
		t.Errorf("expected status 'completed', got %s", status)
	}
}

func TestSQLiteRunEventStore_Tail(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "tail.db")

	store, err := NewSQLiteRunEventStoreDefault(dbPath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	runID := RunID("tail-test")

	// Initial events
	for i := uint64(1); i <= 5; i++ {
		store.Append(&RunEvent{
			RunID:     runID,
			SeqNum:    i,
			Type:      RunEventStepStarted,
			Timestamp: time.Now(),
		})
	}

	// Tail from sequence 3
	tailEvents, err := store.Tail(runID, 3)
	if err != nil {
		t.Fatalf("tail failed: %v", err)
	}

	// Should get events 4 and 5
	if len(tailEvents) != 2 {
		t.Fatalf("expected 2 tail events, got %d", len(tailEvents))
	}

	if tailEvents[0].SeqNum != 4 {
		t.Errorf("first tail event should be seq 4, got %d", tailEvents[0].SeqNum)
	}
	if tailEvents[1].SeqNum != 5 {
		t.Errorf("second tail event should be seq 5, got %d", tailEvents[1].SeqNum)
	}
}

func TestSQLiteRunEventStore_QueryByType(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "bytype.db")

	store, err := NewSQLiteRunEventStoreDefault(dbPath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	runID := RunID("type-test")

	// Mix of event types
	store.Append(&RunEvent{RunID: runID, SeqNum: 1, Type: RunEventRunStarted, Timestamp: time.Now()})
	store.Append(&RunEvent{RunID: runID, SeqNum: 2, Type: RunEventStepStarted, Timestamp: time.Now()})
	store.Append(&RunEvent{RunID: runID, SeqNum: 3, Type: RunEventStepCompleted, Timestamp: time.Now()})
	store.Append(&RunEvent{RunID: runID, SeqNum: 4, Type: RunEventStepStarted, Timestamp: time.Now()})
	store.Append(&RunEvent{RunID: runID, SeqNum: 5, Type: RunEventStepCompleted, Timestamp: time.Now()})
	store.Append(&RunEvent{RunID: runID, SeqNum: 6, Type: RunEventRunCompleted, Timestamp: time.Now()})

	// Query only STEP_STARTED events
	stepStarted, err := store.QueryByType(runID, RunEventStepStarted)
	if err != nil {
		t.Fatalf("query by type failed: %v", err)
	}

	if len(stepStarted) != 2 {
		t.Fatalf("expected 2 STEP_STARTED events, got %d", len(stepStarted))
	}

	for _, e := range stepStarted {
		if e.Type != RunEventStepStarted {
			t.Errorf("expected STEP_STARTED, got %s", e.Type)
		}
	}
}

func TestSQLiteRunEventStore_Persistence(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "persist.db")

	// Write with one store instance
	store1, _ := NewSQLiteRunEventStoreDefault(dbPath)
	runID := RunID("persist-test")

	store1.Append(&RunEvent{
		RunID:     runID,
		SeqNum:    1,
		Type:      RunEventRunStarted,
		Timestamp: time.Now(),
		Payload:   &RunEventPayload{RunConfig: &RunConfig{Mode: ModeBuild, UserQuery: "test query"}},
	})
	store1.Close()

	// Verify file exists
	if _, err := os.Stat(dbPath); os.IsNotExist(err) {
		t.Fatal("database file should exist")
	}

	// Read with new store instance
	store2, _ := NewSQLiteRunEventStoreDefault(dbPath)
	defer store2.Close()

	events, _ := store2.Query(runID, 0, 10)
	if len(events) != 1 {
		t.Fatalf("expected 1 persisted event, got %d", len(events))
	}

	if events[0].Type != RunEventRunStarted {
		t.Errorf("expected RUN_STARTED, got %s", events[0].Type)
	}
}

func TestSQLiteRunEventStore_ListRuns(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "listruns.db")

	store, err := NewSQLiteRunEventStoreDefault(dbPath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	// Create multiple runs
	runs := []struct {
		id     RunID
		status string
	}{
		{RunID("run-1"), "completed"},
		{RunID("run-2"), "running"},
		{RunID("run-3"), "failed"},
		{RunID("run-4"), "completed"},
	}

	for _, r := range runs {
		store.Append(&RunEvent{RunID: r.id, SeqNum: 1, Type: RunEventRunStarted, Timestamp: time.Now()})
		if r.status == "completed" {
			store.Append(&RunEvent{RunID: r.id, SeqNum: 2, Type: RunEventRunCompleted, Timestamp: time.Now()})
		} else if r.status == "failed" {
			store.Append(&RunEvent{RunID: r.id, SeqNum: 2, Type: RunEventRunFailed, Timestamp: time.Now()})
		}
	}

	// List all runs
	allRuns, err := store.ListRuns("", 0)
	if err != nil {
		t.Fatalf("ListRuns failed: %v", err)
	}
	if len(allRuns) != 4 {
		t.Errorf("expected 4 runs, got %d", len(allRuns))
	}

	// List only completed
	completedRuns, err := store.ListRuns("completed", 0)
	if err != nil {
		t.Fatalf("ListRuns(completed) failed: %v", err)
	}
	if len(completedRuns) != 2 {
		t.Errorf("expected 2 completed runs, got %d", len(completedRuns))
	}

	// List only running
	runningRuns, err := store.ListRuns("running", 0)
	if err != nil {
		t.Fatalf("ListRuns(running) failed: %v", err)
	}
	if len(runningRuns) != 1 {
		t.Errorf("expected 1 running run, got %d", len(runningRuns))
	}
}
