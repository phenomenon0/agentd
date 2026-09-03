package core

import (
	"path/filepath"
	"testing"
)

// The tool histogram counts ATTEMPTS, and that choice is the whole point of the
// test. A tool call that is started and then parked on a confirmation nobody
// answers emits TOOL_CALL_STARTED and nothing else -- so a histogram keyed on
// TOOL_CALL_COMPLETED reports that run as having used no tools at all, which is
// the opposite of what happened and exactly the run a grader most wants to see.
//
// In the live journal this is not hypothetical: 10 tool calls started, 5
// completed, 2 failed. Three attempts reached no outcome. Re-key ToolCalls on
// RunEventToolCallCompleted and the unresolved arithmetic below goes to zero
// while the three parked calls vanish from the tape's summary.
func TestToolHistogramCountsAttemptsNotCompletions(t *testing.T) {
	store := MustNewSQLiteRunEventStore(filepath.Join(t.TempDir(), "agentd.db"))
	defer store.Close()

	run := RunID("mixed-outcomes")
	for _, ev := range []*RunEvent{
		{RunID: run, Type: RunEventRunStarted, Payload: &RunEventPayload{RunConfig: &RunConfig{UserQuery: "go"}}},
		// completes
		{RunID: run, Type: RunEventToolCallStarted, Payload: &RunEventPayload{ToolName: "bash"}},
		{RunID: run, Type: RunEventToolCallCompleted, Payload: &RunEventPayload{ToolName: "bash"}},
		// fails
		{RunID: run, Type: RunEventToolCallStarted, Payload: &RunEventPayload{ToolName: "fetch_url"}},
		{RunID: run, Type: RunEventToolCallFailed, Payload: &RunEventPayload{ToolName: "fetch_url", Error: "no route"}},
		// parked on a confirmation nobody answered: started, never resolved
		{RunID: run, Type: RunEventToolCallStarted, Payload: &RunEventPayload{ToolName: "bash"}},
	} {
		if err := store.Append(ev); err != nil {
			t.Fatal(err)
		}
	}

	stats, err := NewRunLog(store).GetRunStats(run)
	if err != nil {
		t.Fatal(err)
	}
	if got := stats.ToolCalls["bash"]; got != 2 {
		t.Errorf("bash attempts = %d, want 2 (one completed, one still parked)", got)
	}
	if got := stats.ToolCalls["fetch_url"]; got != 1 {
		t.Errorf("fetch_url attempts = %d, want 1", got)
	}
	if stats.ToolsCalled != 1 || stats.ToolsFailed != 1 {
		t.Errorf("outcomes = %d ok / %d failed, want 1 / 1", stats.ToolsCalled, stats.ToolsFailed)
	}
	attempts := 0
	for _, n := range stats.ToolCalls {
		attempts += n
	}
	if unresolved := attempts - stats.ToolsCalled - stats.ToolsFailed; unresolved != 1 {
		t.Errorf("unresolved = %d, want 1: the parked call must not read as either success or failure", unresolved)
	}
}
