// Package tape carries a foreign harness's record into agentd's journal.
//
// agentd's hull is process-local -- egress.go installs its guard by mutating
// http.DefaultTransport, which constrains Go code inside this process and
// nothing else. A subprocess Hermes or Claude Code is not inside it and cannot
// be put inside it. So agentd does not try to govern other harnesses; it holds
// their record beside its own, keyed the same way, so that "the same task, run
// three ways" is one GROUP BY (task_id, harness) instead of three log formats
// and a weekend.
//
// Adding a harness is one file next to hermes.go / claude.go: map its records
// onto the journal vocabulary (core.RunEventTypeNames enumerates it), and send
// them with Post. Anything the vocabulary has no name for goes in Metadata, or
// simply stays in the payload -- POST /runs/{id}/events keeps unrecognized
// payload keys verbatim, precisely so a harness's own dialect survives to be
// mined by something that has not been written yet.
package tape

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"
)

// Event is one row of a foreign tape, shaped for POST /runs/{id}/events.
type Event struct {
	Type      string         `json:"type"`
	Payload   map[string]any `json:"payload,omitempty"`
	Metadata  map[string]any `json:"metadata,omitempty"`
	DedupeKey string         `json:"dedupe_key,omitempty"`
	TS        int64          `json:"ts,omitempty"` // unix ms; 0 = now
}

// Batch is one run's worth of events. RunID is the harness's own identifier
// for the episode (a Claude Code session_id, a Hermes session id): it must be
// stable across the whole run, because that is what makes a second delivery of
// the same event a duplicate rather than a new row.
type Batch struct {
	RunID   string
	Harness string
	TaskID  string
	Events  []Event
}

// MaxEvents is the server's per-request ceiling (handleAppendEvents). Callers
// with more than this must chunk; Post does not chunk for them, because a
// caller that silently splits a batch also silently reorders it on retry.
const MaxEvents = 500

// BaseURL is where the local agentd listens: AGENTD_URL, else the default
// port from ServerConfig. A harness adapter runs as a short-lived subprocess
// and has no config file of its own, so the env is the whole configuration
// surface -- the same channel AGENTD_TOKEN already uses.
func BaseURL() string {
	if u := os.Getenv("AGENTD_URL"); u != "" {
		return u
	}
	if p := os.Getenv("AGENTGO_PORT"); p != "" {
		return "http://localhost:" + p
	}
	return "http://localhost:4245"
}

// TaskID is the grading key, and it is deliberately not inferred.
//
// Two harnesses ran "the same task" only if something outside them says so.
// Hashing a free-form prompt would make a whitespace edit a different task and
// two different asks that happen to share wording the same one, which is a
// corpus that lies quietly. So: the benchmark harness sets AGENTD_TASK_ID, and
// ambient capture runs without one -- full granularity, no grading pair. An
// empty task_id is an honest "ungraded", not a defect.
func TaskID() string { return os.Getenv("AGENTD_TASK_ID") }

// Result reports what the journal did with the batch. Duplicates are a success
// condition, not an error: a hook that fires twice, or an importer re-run over
// a range it already sent, is exactly what dedupe keys exist to absorb.
type Result struct {
	Appended   int `json:"appended"`
	Duplicates int `json:"duplicates"`
	LastSeq    int `json:"last_seq"`
}

// Post sends one batch. Empty batches are a no-op success so callers need no
// guard of their own.
func Post(ctx context.Context, baseURL string, b Batch) (Result, error) {
	var res Result
	if len(b.Events) == 0 {
		return res, nil
	}
	if len(b.Events) > MaxEvents {
		return res, fmt.Errorf("batch of %d exceeds the server ceiling of %d; chunk it", len(b.Events), MaxEvents)
	}
	body, err := json.Marshal(map[string]any{
		"harness": b.Harness, "task_id": b.TaskID, "events": b.Events,
	})
	if err != nil {
		return res, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", baseURL+"/runs/"+b.RunID+"/events", bytes.NewReader(body))
	if err != nil {
		return res, err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := os.Getenv("AGENTD_TOKEN"); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return res, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Error string `json:"error"`
		}
		json.NewDecoder(resp.Body).Decode(&e)
		return res, fmt.Errorf("agentd %s: %s", resp.Status, e.Error)
	}
	return res, json.NewDecoder(resp.Body).Decode(&res)
}

// nowMS is the timestamp a record carries when its source has none.
func nowMS() int64 { return time.Now().UnixMilli() }
