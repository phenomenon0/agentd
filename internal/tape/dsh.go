package tape

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

// DSH -- the DeepSeek Harness -- already keeps a complete event log of every
// session it has ever run, at ~/.dsh/sessions/<cwd-slug>/session-<uuid>/
// session.jsonl.zstd. So, like Hermes, the adapter is an exporter and not an
// instrument: no hook to install, nothing in DSH's path to break, and the
// entire back catalogue arrives on the first run.
//
// Ninety percent of that log is stream deltas. reasoning-chunks,
// text-chunks, tool-call-chunks and assistant/chunk are the token-by-token
// reassembly of records the log ALSO writes whole, one line later, as
// assistant/message and tool/call -- 25 616 of one session's 28 000 lines.
// Importing them would multiply the corpus tenfold to store the same text a
// second time, one word per row, so they are skipped. The skip is lossless in
// the only sense that matters here: every byte they carry is in the assembled
// record, and the raw files stay on disk for anything that ever wants keystroke
// timing. step/start and step/end go the same way -- they carry {turn, step}
// and nothing else, and assistant/message already marks every round trip.
//
// Every event is keyed on DSH's own seq, so a re-run reports duplicates
// instead of doubling the corpus.
//
// Like Hermes, this never emits RUN_COMPLETED or RUN_FAILED. turn/end carries
// a stop reason, which is how the turn ended and not whether the work was any
// good, and a session has many turns and no terminal record at all. The
// turn-level STEP_FAILED rows hold the real failures; the run's own verdict
// needs a judge pass over the tape, which is what this builds.

// dshJournalType maps a DSH record type onto the journal vocabulary. A type
// absent from this map is skipped, which is the deliberate half of the design:
// the vocabulary is a trust boundary (POST /runs/{id}/events rejects anything
// outside it), so a new DSH record type shows up as a line in the skipped
// count rather than as an import that dies at 400.
var dshJournalType = map[string]string{
	"user/message":      "TEXT_MESSAGE_CONTENT",
	"assistant/message": "LLM_CALL_COMPLETED",
	"tool/call":         "TOOL_CALL_STARTED",
	"tool/result":       "TOOL_CALL_COMPLETED",
	"turn/start":        "STEP_STARTED",
	"turn/end":          "STEP_COMPLETED",

	// Carried verbatim under the nearest journal name. These are the rows that
	// say what the harness was ALLOWED to do, which is half of why one harness
	// beats another on the same task.
	"approval/asked":      "CONFIRMATION_REQUESTED",
	"approval/decided":    "CONFIRMATION_APPROVED",
	"approval/policy":     "MODE_CHANGED",
	"sandbox/mode":        "MODE_CHANGED",
	"permission/preset":   "MODE_CHANGED",
	"request/context":     "PLACEMENT_DECIDED",
	"request/header":      "PLACEMENT_DECIDED",
	"llm/retry":           "LLM_CALL_FAILED",
	"llm/retry-started":   "LLM_CALL_STARTED",
	"todo/write":          "CHECKPOINT_SAVED",
	"goal/change":         "CHECKPOINT_SAVED",
	"session/title":       "CHECKPOINT_SAVED",
	"session/end-seed":    "CHECKPOINT_SAVED",
	"agent/inbox/spliced": "CHECKPOINT_SAVED",

	// Sub-agents. DSH spawns child runs by workflow; these are the only record
	// that a parent's work was really n agents' work, which no per-session
	// grade can see.
	"tool-workflow/run-start":   "CHECKPOINT_SAVED",
	"tool-workflow/run-end":     "CHECKPOINT_SAVED",
	"tool-workflow/agent-start": "CHECKPOINT_SAVED",
	"tool-workflow/agent-end":   "CHECKPOINT_SAVED",
}

// ImportDSH walks a DSH sessions root and posts each session as a run.
func ImportDSH(ctx context.Context, root, baseURL string, opt Options) (sessions, appended, duplicates int, err error) {
	logs, err := findDSHSessions(root, opt)
	if err != nil {
		return 0, 0, 0, err
	}
	for _, path := range logs {
		if err := ctx.Err(); err != nil {
			return sessions, appended, duplicates, err
		}
		runID, events, skipped, err := dshEvents(ctx, path)
		if err != nil {
			// One unreadable log must not end an import of three hundred. A
			// zstd frame truncated by a crash is the normal case, not the
			// exception, and the session before it is still worth having.
			if opt.Progress != nil {
				fmt.Fprintf(opt.Progress, "  %-46s SKIPPED: %v\n", filepath.Base(filepath.Dir(path)), err)
			}
			continue
		}
		if len(events) == 0 {
			continue
		}
		a, d, err := postAll(ctx, baseURL, runID, "dsh", events)
		appended, duplicates = appended+a, duplicates+d
		if err != nil {
			return sessions, appended, duplicates, fmt.Errorf("%s: %w", runID, err)
		}
		sessions++
		if opt.Progress != nil {
			fmt.Fprintf(opt.Progress, "  %-46s %6d events (%d stream rows skipped)\n", runID, len(events), skipped)
		}
	}
	return sessions, appended, duplicates, nil
}

// findDSHSessions lists session logs newest-first, so --limit takes the recent
// ones -- the opposite order from Hermes, where the SQL LIMIT takes the oldest.
// Recency is the useful end of a file-backed corpus: the oldest sessions are
// from a harness version that no longer exists.
func findDSHSessions(root string, opt Options) ([]string, error) {
	type entry struct {
		path string
		mod  int64
	}
	var found []entry
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || d.Name() != "session.jsonl.zstd" {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		// Since filters on the file's mtime, not the session's createdAt: the
		// alternative is decompressing 192 MB to decide what not to import.
		if !opt.Since.IsZero() && info.ModTime().Before(opt.Since) {
			return nil
		}
		found = append(found, entry{path, info.ModTime().UnixMilli()})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk %s: %w", root, err)
	}
	sort.Slice(found, func(i, j int) bool { return found[i].mod > found[j].mod })
	if opt.Limit > 0 && len(found) > opt.Limit {
		found = found[:opt.Limit]
	}
	paths := make([]string, len(found))
	for i, e := range found {
		paths[i] = e.path
	}
	return paths, nil
}

// dshEvents decompresses one session log and maps it.
//
// Decompression shells out to zstd(1) rather than linking a decoder. This is
// an offline importer that runs at human speed over files a human already has,
// and the alternative is a new module dependency in a binary whose whole
// dependency list is four entries -- of which this would be the only one not
// needed to serve a run.
func dshEvents(ctx context.Context, path string) (runID string, events []Event, skipped int, err error) {
	cmd := exec.CommandContext(ctx, "zstd", "-dcq", path)
	out, err := cmd.StdoutPipe()
	if err != nil {
		return "", nil, 0, err
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		if strings.Contains(err.Error(), "executable file not found") {
			return "", nil, 0, fmt.Errorf("DSH logs are zstd-compressed and zstd(1) is not on PATH: install it (dnf install zstd) and re-run")
		}
		return "", nil, 0, err
	}

	// DSH links a tool result to its call by callId and puts the tool's NAME
	// only on the call, so carrying it forward is what lets the histogram pair
	// attempts with outcomes. Same shape as Hermes, same reason.
	names := map[string]string{}
	// The run id has to come from inside the file: the directory name is a
	// slug of the cwd, and several sessions share one.
	fallback := filepath.Base(filepath.Dir(path))

	badLines, scanErr := scanJSONL(out, func(n int, raw []byte) {
		var rec map[string]any
		if json.Unmarshal(raw, &rec) != nil {
			return
		}
		if e, ok := dshEvent(rec, names); ok {
			events = append(events, e)
		} else if str(rec, "type") == "session" {
			runID = str(rec, "id")
			events = append(events, Event{
				Type: "RUN_STARTED", DedupeKey: "dsh:session", TS: int64(num(rec, "createdAt")),
				Payload:  map[string]any{"message": str(rec, "cwd")},
				Metadata: map[string]any{"cwd": str(rec, "cwd"), "agent_preset": str(rec, "agentPreset"), "delegation_depth": num(rec, "delegationDepth")},
			})
		} else {
			skipped++
		}
	})
	skipped += badLines
	// Drain and wait, so a zstd that failed mid-stream is an error rather than
	// a short read reported as a complete session.
	cmd.Wait()
	if scanErr != nil {
		return "", nil, skipped, scanErr
	}
	if cmd.ProcessState != nil && !cmd.ProcessState.Success() && len(events) == 0 {
		return "", nil, skipped, fmt.Errorf("zstd: %s", strings.TrimSpace(stderr.String()))
	}
	if runID == "" {
		runID = fallback
	}
	return runID, events, skipped, nil
}

// dshEvent maps one record. The second return is false for a type this does
// not carry, which the caller counts.
func dshEvent(rec map[string]any, names map[string]string) (Event, bool) {
	native := str(rec, "type")
	jt, ok := dshJournalType[native]
	if !ok {
		return Event{}, false
	}
	data := obj(rec, "data")
	e := Event{
		Type:      jt,
		TS:        int64(num(rec, "time")),
		DedupeKey: fmt.Sprintf("dsh:%d", int64(num(rec, "seq"))),
		Payload:   data,
		Metadata:  map[string]any{"native": native},
	}

	switch native {
	case "user/message":
		e.Payload = map[string]any{"role": "user", "delta": textOf(arr(data, "content"))}

	case "assistant/message":
		msg := obj(data, "message")
		src := obj(msg, "source")
		parts := arr(msg, "content")
		e.Payload = map[string]any{
			"message":   textOf(parts, "text"),
			"reasoning": textOf(parts, "reasoning"),
			"model":     str(src, "model"),
			"provider":  str(src, "provider"),
		}

	case "tool/call":
		id, name := str(data, "callId"), str(data, "name")
		names[id] = name
		p := map[string]any{"tool_call_id": id, "tool_name": name}
		// arguments is JSON inside a JSON string; re-parsed so the payload
		// holds a real object and not a quoted blob no query can reach into.
		var args any
		if raw := str(data, "arguments"); json.Unmarshal([]byte(raw), &args) == nil {
			p["input"] = args
		} else if raw != "" {
			p["input"] = raw
		}
		e.Payload = p

	case "tool/result":
		msg := obj(data, "message")
		id := str(obj(msg, "source"), "callId")
		out, failed := "", false
		for _, part := range arr(msg, "content") {
			m, _ := part.(map[string]any)
			if m == nil {
				continue
			}
			if bad, _ := m["isError"].(bool); bad {
				failed = true
			}
			if inner := arr(m, "content"); inner != nil {
				out += textOf(inner)
			}
		}
		if failed {
			e.Type = "TOOL_CALL_FAILED"
		}
		e.Payload = map[string]any{"tool_call_id": id, "tool_name": names[id], "output": out}

	case "turn/end":
		// The one place DSH states an outcome. reason.kind == "error" is a
		// real, harness-reported failure of that turn -- not a guess -- so it
		// is the one thing here allowed to write a *_FAILED row.
		if reason := obj(data, "reason"); str(reason, "kind") == "error" {
			e.Type = "STEP_FAILED"
			e.Payload = map[string]any{"turn": data["turn"], "error": str(obj(reason, "error"), "message")}
		}

	case "approval/decided":
		if out := str(data, "outcome"); strings.HasPrefix(out, "denied") || strings.HasPrefix(out, "rejected") {
			e.Type = "CONFIRMATION_DENIED"
		}
	}
	return e, true
}

// num reads a JSON number, which encoding/json always decodes as float64.
func num(m map[string]any, key string) float64 {
	f, _ := m[key].(float64)
	return f
}
