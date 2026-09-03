package core

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// The corpus is graded on two columns: runs.status and runs.last_error. Every
// other feature can be wrong and still leave the tape useful; these two cannot,
// because a routing decision learned from a fabricated "failed" is a decision
// learned from a lie.
//
// Recovery is the machinery that can fabricate them. It sweeps for runs sitting
// at 'running' and resumes them from agentd's own snapshot -- and a foreign tape
// is *permanently* at 'running' (nothing but its own harness will ever post an
// outcome) and has no snapshot, no RUN_STARTED, no agentd loop behind it. Left
// unguarded, the sweep therefore picks up every Claude Code and Hermes run in
// the journal, fails to resume each one, and writes that failure back as the
// run's outcome.
//
// Both halves of the guard are asserted here because they protect different
// callers: the query filter stops the involuntary sweep (and stops it from
// re-scanning a corpus that only grows), the recoverRun check stops the explicit
// ones -- resume, approve, reject -- where a mistyped id would poison a row.
func TestRecoveryNeverInventsAnOutcomeForAForeignHarness(t *testing.T) {
	store := MustNewSQLiteRunEventStore(filepath.Join(t.TempDir(), "j.db"))
	defer store.Close()
	ctx := context.Background()

	// A Claude Code hook delivery, exactly as the tape endpoint appends it: a
	// tool call, no RUN_STARTED, harness named in metadata.
	foreign := RunID("claude-abc")
	if err := store.Append(&RunEvent{
		RunID: foreign, Type: RunEventToolCallStarted,
		Metadata: map[string]any{"harness": "claude-code", "task_id": "sha256:deadbeef"},
		Payload:  &RunEventPayload{ToolName: "Bash"},
	}); err != nil {
		t.Fatal(err)
	}

	// An agentd run in the same shape, as the positive control: if the filter
	// were written too broadly it would silently disable recovery entirely, and
	// nothing else in this package would notice.
	own := RunID("agentd-abc")
	if err := store.Append(&RunEvent{
		RunID: own, Type: RunEventRunStarted,
		Payload: &RunEventPayload{RunConfig: &RunConfig{UserQuery: "hi"}},
	}); err != nil {
		t.Fatal(err)
	}

	found, err := store.FindRecoverableRuns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var sawForeign, sawOwn bool
	for _, id := range found {
		switch id {
		case foreign:
			sawForeign = true
		case own:
			sawOwn = true
		}
	}
	if sawForeign {
		t.Errorf("the sweep selected %s: a tape agentd did not drive is not a run agentd can resume", foreign)
	}
	if !sawOwn {
		t.Fatalf("the sweep skipped %s: the filter is too broad and has disabled recovery for agentd's own runs", own)
	}

	// The explicit path. onRunReady stands in for resumeRun, which fails on a
	// foreign tape ("no RUN_STARTED event") -- and recoverRun writes that error
	// back as the run's status. The guard must stop before it is ever called.
	var resumed atomic.Int32
	rs := NewRecoveryService(store, NewCheckpointManager(store, DefaultCheckpointConfig()), DefaultRecoveryConfig())
	rs.SetRunHandler(func(context.Context, RunID, *Snapshot, uint64) error {
		resumed.Add(1)
		return errors.New("run claude-abc: no RUN_STARTED event")
	})
	if err := rs.RecoverNow(ctx, foreign); err == nil {
		t.Error("RecoverNow on a foreign tape returned nil: it silently claimed to have resumed a run it cannot run")
	}
	if resumed.Load() != 0 {
		t.Error("the run handler ran on a foreign tape; the guard must refuse before the resume is attempted")
	}

	info, err := store.GetRunInfo(ctx, foreign)
	if err != nil {
		t.Fatal(err)
	}
	if info.Status != RunStatusRunning {
		t.Errorf("status = %q, want %q: only the harness that wrote the tape may say how its run ended",
			info.Status, RunStatusRunning)
	}
	if info.LastError != "" {
		t.Errorf("last_error = %q, want empty: agentd recorded a failure reason for a run it never executed", info.LastError)
	}
}
