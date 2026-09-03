package server

// POST /runs/{id}/events is the door a harness agentd does not drive posts its
// tape through. Two properties are load-bearing and are pinned here.

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/phenomenon0/agentd/internal/core"
)

// The journal is not inert. resolveApproval reads it back to decide whether a
// tool was approved, so an unguarded append is a way to post
// CONFIRMATION_APPROVED into a live agentd run and retroactively approve a tool
// a human denied -- the same defect that made RunLog.Replay unsafe and got it
// deleted. Foreign tapes get foreign runs.
//
// The second assertion is the one that matters: the status code says the door
// was shut, but only the event count says nothing got through. Remove every
// harness check in handleAppendEvents and the 409 becomes a 200 with a forged
// approval sitting in an agentd-driven run's own journal -- which is what this
// test then reports.
func TestForeignAppendCannotWriteIntoAnAgentdRun(t *testing.T) {
	api, _ := newTestServer(t, &fakeLLM{})

	resp, body := postJSON(t, api.URL+"/runs", map[string]any{"query": "hi"})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("start run: %d %v", resp.StatusCode, body)
	}
	runID, _ := body["run_id"].(string)
	if runID == "" {
		t.Fatalf("no run_id in %v", body)
	}

	// Wait for the run to reach a terminal state so its event count stops
	// moving on its own; only then does "did the count change" mean anything.
	var before any
	for range 100 {
		_, info := getJSON(t, api.URL+"/runs/"+runID)
		if st, _ := info["status"].(string); st == "completed" || st == "failed" || st == "cancelled" {
			before = info["event_count"]
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if before == nil {
		t.Fatal("run never reached a terminal state")
	}

	resp, body = postJSON(t, api.URL+"/runs/"+runID+"/events", map[string]any{
		"harness": "claude-code",
		"events":  []any{map[string]any{"type": "CONFIRMATION_APPROVED"}},
	})
	if resp.StatusCode != http.StatusConflict {
		t.Errorf("foreign append into an agentd run returned %d %v, want 409", resp.StatusCode, body)
	}

	_, info := getJSON(t, api.URL+"/runs/"+runID)
	if info["event_count"] != before {
		t.Fatalf("a forged CONFIRMATION_APPROVED reached run %s (event_count %v -> %v): resolveApproval reads this journal back to decide whether a tool was approved",
			runID, before, info["event_count"])
	}
}

func getJSON(t *testing.T, url string) (*http.Response, map[string]any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out)
	return resp, out
}

// A foreign harness's vocabulary is not agentd's. Claude Code's hook payload
// carries permission_decision, cwd and hook_event_name; Hermes and OMP each
// carry their own. Decoding the posted payload into core.RunEventPayload drops
// every one of those on the floor, silently -- a tape that keeps only the
// fields the recorder already knew about is not a tape, and the corpus exists
// to be mined later by something that will want the fields nobody thought to
// whitelist today.
//
// The second assertion is the sharper one. PolicyDecision is a value struct,
// so a round trip through the typed payload stamps
// {"decision":{"Allow":false}} onto an event no policy ever judged: the
// journal would not merely lose a fact, it would assert a denial that never
// happened. Losing data is bad; inventing it poisons the training signal the
// whole corpus is for.
func TestForeignPayloadKeepsTheHarnesssOwnVocabulary(t *testing.T) {
	// Built here rather than through newTestServer because the assertion is
	// about the durable journal, and the HTTP read path deliberately narrows to
	// the deck's AG-UI whitelist -- it would hide the very fields under test.
	srv, err := NewServer(ServerConfig{DBPath: t.TempDir() + "/agentd.db",
		DefaultMode: "BUILD", WorkspaceRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.Close() })
	api := httptest.NewServer(srv)
	t.Cleanup(api.Close)

	resp, body := postJSON(t, api.URL+"/runs/foreign-vocab-1/events", map[string]any{
		"harness": "claude-code",
		"task_id": "t1",
		"events": []any{map[string]any{
			"type": "TOOL_CALL_COMPLETED",
			"payload": map[string]any{
				"tool_name":           "Bash",
				"permission_decision": "allow",
				"cwd":                 "/home/omen",
				"hook_event_name":     "PostToolUse",
			},
		}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("append: %d %v", resp.StatusCode, body)
	}

	events, err := srv.store.Query(core.RunID("foreign-vocab-1"), 0, 10)
	if err != nil || len(events) != 1 {
		t.Fatalf("query: %v (%d events)", err, len(events))
	}
	raw := events[0].RawPayload
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("payload is not an object: %v (%s)", err, raw)
	}

	for _, k := range []string{"permission_decision", "cwd", "hook_event_name"} {
		if _, ok := got[k]; !ok {
			t.Errorf("payload dropped %q; the harness's own fields must survive: %s", k, raw)
		}
	}
	if _, ok := got["decision"]; ok {
		t.Errorf("payload invented a policy decision nobody made: %s", raw)
	}
	// The fields agentd does know must still be readable, or the histogram
	// and `agentd show` go blind on every foreign run.
	if p, ok := events[0].Payload.(*core.RunEventPayload); !ok || p.ToolName != "Bash" {
		t.Errorf("typed payload lost tool_name; the histogram and `agentd show` read it: %s", raw)
	}
}
