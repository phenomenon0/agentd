package tape

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

// Codex writes one append-only JSONL rollout per session under
// ~/.codex/sessions/YYYY/MM/DD/rollout-<ts>-<uuid>.jsonl. Same story as DSH
// and Hermes: the record already exists, so this is an exporter, and the whole
// back catalogue -- 729 files, 1.4 GB -- arrives on the first run.
//
// Three record types are dropped, and each for a different reason worth stating
// because none of them is "it was inconvenient":
//
//   - token_count. 130 272 rows across the 729 rollouts here -- 30% of every
//     record codex writes, and each one carries a running session counter
//     re-emitted on every stream update. The counter's INCREMENT since the last
//     turn ended is folded into that turn's STEP_COMPLETED (or STEP_FAILED, for
//     an aborted turn) rather than stored 130 000 times.
//   - world_state. A verbatim copy of the workspace's AGENTS.md, re-emitted
//     per turn. It describes the repo, not the run, and the repo is in git.
//   - reasoning with an empty summary. The body is encrypted_content: a base64
//     blob that only OpenAI can decrypt. It is the single largest contributor
//     of bytes in a rollout and holds nothing any reader here can use. Rows
//     WITH a summary are kept, because a summary is plaintext.
//
// Rollouts carry no ordinal in the versions on this disk, so events are keyed
// on line number instead. That is stable for an append-only file -- line 5 is
// line 5 forever -- which keeps a re-run idempotent.
//
// Like the other importers, this never invents a run outcome. task_complete is
// per-turn and a rollout can end mid-turn when a session is still open.

// codexJournalType maps a Codex record onto the journal vocabulary, keyed by
// "<type>" or "<type>:<payload.type>". Absent means skipped and counted.
var codexJournalType = map[string]string{
	"session_meta": "RUN_STARTED",

	"event_msg:user_message":  "TEXT_MESSAGE_CONTENT",
	"event_msg:agent_message": "TEXT_MESSAGE_CONTENT",
	"response_item:message":   "TEXT_MESSAGE_CONTENT",

	"response_item:reasoning": "LLM_CALL_COMPLETED",

	"response_item:function_call":           "TOOL_CALL_STARTED",
	"response_item:custom_tool_call":        "TOOL_CALL_STARTED",
	"response_item:local_shell_call":        "TOOL_CALL_STARTED",
	"response_item:function_call_output":    "TOOL_CALL_COMPLETED",
	"response_item:custom_tool_call_output": "TOOL_CALL_COMPLETED",
	"event_msg:exec_command_begin":          "TOOL_CALL_STARTED",
	// Measured over the harvested corpus: every one of the 4 450
	// exec_command_end rows shares its call_id with a function_call_output row
	// in the same run, and none appears alone. So a shell call resolves twice --
	// once with the output text, once with the exit code, which is the only
	// place codex states success or failure at all (all 353 codex tool failures
	// come from here). Both rows are kept because each holds what the other
	// lacks; a query counting codex tool outcomes must therefore group by
	// (run_id, tool_call_id) rather than count rows.
	"event_msg:exec_command_end": "TOOL_CALL_COMPLETED",

	"event_msg:task_started":  "STEP_STARTED",
	"event_msg:task_complete": "STEP_COMPLETED",
	"event_msg:turn_aborted":  "STEP_FAILED",
	"event_msg:error":         "LLM_CALL_FAILED",
	"event_msg:stream_error":  "LLM_CALL_FAILED",

	"event_msg:patch_apply_begin": "PATCH_APPLIED",
	"event_msg:patch_apply_end":   "PATCH_APPLIED",

	"event_msg:exec_approval_request":        "CONFIRMATION_REQUESTED",
	"event_msg:apply_patch_approval_request": "CONFIRMATION_REQUESTED",

	"turn_context":                      "PLACEMENT_DECIDED",
	"event_msg:thread_settings_applied": "PLACEMENT_DECIDED",

	// Sub-agents and context surgery: the rows that explain a turn whose
	// transcript otherwise has a hole in it.
	"event_msg:sub_agent_activity": "CHECKPOINT_SAVED",
	"response_item:agent_message":  "TEXT_MESSAGE_CONTENT",
	"compacted":                    "CHECKPOINT_SAVED",
	"event_msg:context_compacted":  "CHECKPOINT_SAVED",
}

// rolloutID pulls the uuid out of rollout-<ISO ts>-<uuid>.jsonl. The filename
// is the right identity: session_meta.session_id is SHARED by a fork and its
// parent, so keying on it would collapse two distinct runs into one tape.
var rolloutID = regexp.MustCompile(`([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.jsonl$`)

// ImportCodex walks a Codex sessions root and posts each rollout as a run.
func ImportCodex(ctx context.Context, root, baseURL string, opt Options) (sessions, appended, duplicates int, err error) {
	files, err := findCodexRollouts(root, opt)
	if err != nil {
		return 0, 0, 0, err
	}
	for _, path := range files {
		if err := ctx.Err(); err != nil {
			return sessions, appended, duplicates, err
		}
		runID, events, skipped, err := codexEvents(path)
		if err != nil {
			if opt.Progress != nil {
				fmt.Fprintf(opt.Progress, "  %-46s SKIPPED: %v\n", filepath.Base(path), err)
			}
			continue
		}
		if len(events) == 0 {
			continue
		}
		a, d, err := postAll(ctx, baseURL, runID, "codex", events)
		appended, duplicates = appended+a, duplicates+d
		if err != nil {
			return sessions, appended, duplicates, fmt.Errorf("%s: %w", runID, err)
		}
		sessions++
		if opt.Progress != nil {
			fmt.Fprintf(opt.Progress, "  %-46s %6d events (%d rows skipped)\n", runID, len(events), skipped)
		}
	}
	return sessions, appended, duplicates, nil
}

// findCodexRollouts lists rollouts newest-first. Since is matched against the
// YYYY/MM/DD directories the path already encodes, so a bounded import reads
// no file it is going to discard.
func findCodexRollouts(root string, opt Options) ([]string, error) {
	var found []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if day, derr := time.Parse("2006/01/02", strings.TrimPrefix(filepath.ToSlash(strings.TrimPrefix(path, root)), "/")); derr == nil {
				if !opt.Since.IsZero() && day.Before(opt.Since.Truncate(24*time.Hour)) {
					return filepath.SkipDir
				}
			}
			return nil
		}
		if strings.HasPrefix(d.Name(), "rollout-") && strings.HasSuffix(d.Name(), ".jsonl") {
			found = append(found, path)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk %s: %w", root, err)
	}
	// The name begins with an ISO timestamp, so lexical order is time order.
	sort.Sort(sort.Reverse(sort.StringSlice(found)))
	if opt.Limit > 0 && len(found) > opt.Limit {
		found = found[:opt.Limit]
	}
	return found, nil
}

func codexEvents(path string) (runID string, events []Event, skipped int, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", nil, 0, err
	}
	defer f.Close()

	m := rolloutID.FindStringSubmatch(filepath.Base(path))
	if m == nil {
		return "", nil, 0, fmt.Errorf("no session uuid in filename")
	}
	runID = "codex-" + m[1]

	names := map[string]string{} // call_id -> tool name, for pairing results
	var session map[string]any   // codex's running session counter, latest reading
	var billed map[string]any    // that counter as of the last turn end

	badLines, scanErr := scanJSONL(f, func(n int, raw []byte) {
		var rec map[string]any
		if json.Unmarshal(raw, &rec) != nil {
			return
		}
		e, ok := codexEvent(rec, n, names, &session, &billed)
		if !ok {
			skipped++
			return
		}
		events = append(events, e)
	})
	return runID, events, skipped + badLines, scanErr
}

func codexEvent(rec map[string]any, line int, names map[string]string, session, billed *map[string]any) (Event, bool) {
	outer := str(rec, "type")
	p := obj(rec, "payload")
	native := outer
	if inner := str(p, "type"); inner != "" {
		native = outer + ":" + inner
	}

	// The counter fold. Codex writes BOTH a per-call last_token_usage and a
	// running total_token_usage on every token_count row, and neither can be
	// read the obvious way:
	//
	//   - Stamping total_token_usage on each turn end and letting GetRunStats
	//     sum it counts an n-turn session ~n times. Measured: 67 billion
	//     tokens across 729 runs.
	//   - Keeping only the last last_token_usage before a turn ends reads 10
	//     rows of 1 205 -- the other 1 195 are other model calls in the same
	//     turn, not the same number on its way up. Measured: 234 million
	//     tokens for a corpus whose true figure is 17.2 billion.
	//   - Summing every last_token_usage overcounts by 7.0%, because codex
	//     re-emits an unchanged one on consecutive rows.
	//
	// So the counter is read the way a monotonic counter is meant to be read:
	// by its increments. Over that same rollout the increments sum to
	// 141 272 657 against codex's own final 141 272 657 -- exact, where
	// deduping consecutive last_token_usage lands 0.11% off and needs a
	// heuristic to get there.
	if native == "event_msg:token_count" {
		if info := obj(p, "info"); info != nil {
			if tot := obj(info, "total_token_usage"); tot != nil {
				*session = tot
			}
		}
		return Event{}, false
	}
	jt, ok := codexJournalType[native]
	if !ok {
		return Event{}, false
	}

	e := Event{Type: jt, Payload: p, Metadata: map[string]any{"native": native}}
	// Rollouts on this disk carry no ordinal; line number is the stable key.
	// Where a future version does emit one, it wins -- a real ordinal survives
	// a file being rewritten and a line number does not.
	if ord, has := rec["ordinal"].(float64); has {
		e.DedupeKey = fmt.Sprintf("codex:ord:%d", int64(ord))
	} else {
		e.DedupeKey = fmt.Sprintf("codex:line:%d", line)
	}
	if ts, err := time.Parse(time.RFC3339, str(rec, "timestamp")); err == nil {
		e.TS = ts.UnixMilli()
	}

	switch native {
	case "session_meta":
		e.Payload = map[string]any{"message": str(p, "cwd")}
		e.Metadata["cwd"] = str(p, "cwd")
		e.Metadata["cli_version"] = str(p, "cli_version")
		e.Metadata["originator"] = str(p, "originator")
		e.Metadata["session_id"] = str(p, "session_id")
		// A forked thread is a different run with the same session_id; the
		// link belongs in the tape or the fork looks like a fresh start.
		if fork := str(p, "forked_from_id"); fork != "" {
			e.Metadata["forked_from_id"] = fork
		}

	case "event_msg:user_message":
		e.Payload = map[string]any{"role": "user", "delta": str(p, "message")}

	case "event_msg:agent_message":
		e.Payload = map[string]any{"role": "assistant", "delta": str(p, "message")}

	case "response_item:message", "response_item:agent_message":
		e.Payload = map[string]any{"role": str(p, "role"), "delta": textOf(arr(p, "content"))}

	case "response_item:reasoning":
		summary := textOf(arr(p, "summary"))
		if summary == "" {
			return Event{}, false // encrypted_content only: see the file comment
		}
		e.Payload = map[string]any{"reasoning": summary}

	case "response_item:function_call", "response_item:custom_tool_call", "response_item:local_shell_call":
		id, name := str(p, "call_id"), str(p, "name")
		names[id] = name
		q := map[string]any{"tool_call_id": id, "tool_name": name}
		// function_call carries "arguments" (JSON in a string), custom_tool_call
		// carries "input" (free-form source). Re-parse when it parses.
		raw := str(p, "arguments")
		if raw == "" {
			raw = str(p, "input")
		}
		var args any
		if json.Unmarshal([]byte(raw), &args) == nil {
			q["input"] = args
		} else if raw != "" {
			q["input"] = raw
		}
		e.Payload = q

	case "response_item:function_call_output", "response_item:custom_tool_call_output":
		id := str(p, "call_id")
		out := str(p, "output")
		if out == "" {
			out = textOf(arr(p, "output"))
		}
		e.Payload = map[string]any{"tool_call_id": id, "tool_name": names[id], "output": out}

	case "event_msg:exec_command_begin":
		id := str(p, "call_id")
		names[id] = "exec"
		e.Payload = map[string]any{"tool_call_id": id, "tool_name": "exec", "input": p["command"]}

	case "event_msg:exec_command_end":
		id := str(p, "call_id")
		e.Payload = map[string]any{"tool_call_id": id, "tool_name": names[id],
			"output": str(p, "aggregated_output"), "exit_code": p["exit_code"]}
		if code, _ := p["exit_code"].(float64); code != 0 {
			e.Type = "TOOL_CALL_FAILED"
		}

	case "event_msg:task_complete":
		e.Payload = map[string]any{"turn_id": str(p, "turn_id"), "message": str(p, "last_agent_message")}
		codexBill(e.Payload, session, billed)

	case "event_msg:turn_aborted":
		// An aborted turn still burned everything it read. Folding here too --
		// not only on task_complete -- cuts what a killed session loses from
		// 5.7% of the corpus to 1.55%, and those are exactly the interrupted
		// runs a grading corpus most wants to price.
		codexBill(e.Payload, session, billed)

	case "event_msg:patch_apply_end":
		// changes holds every touched file's FULL new content. The paths are
		// the fact worth keeping; the contents are in the repo, and keeping
		// them here would put the working tree in the journal twice per patch.
		paths := make([]string, 0, len(obj(p, "changes")))
		for k := range obj(p, "changes") {
			paths = append(paths, k)
		}
		sort.Strings(paths)
		e.Payload = map[string]any{"files": paths, "success": p["success"],
			"stderr": str(p, "stderr"), "call_id": str(p, "call_id")}

	case "compacted":
		// replacement_history is the entire conversation so far, re-stated.
		e.Payload = map[string]any{"message": str(p, "message"),
			"replaced_messages": len(arr(p, "replacement_history"))}
	}
	return e, true
}

// codexBill charges a turn with what codex's running counter moved by since the
// last turn ended, and advances the mark. The counter itself rides along under
// a name nobody would sum, because a session's own final total is the one
// figure the increments cannot reconstruct once a session is killed mid-turn.
//
// A field that went backwards is a reset, not a refund: codex starts a fresh
// count after a context compaction, and subtracting the old mark would bill the
// turn a large negative. Such a field is charged whole. The guard is per field
// rather than per object on the evidence: across all 729 rollouts the counter
// falls 6 times, and all 6 are every field falling together -- so an
// object-level guard would only ever fire where this one already has.
//
// A consequence worth stating, because it looks like a bug: for a session that
// reset, this bills MORE than codex's own final counter, and that is the
// correct reading. 5 of the 729 rollouts here reset, and on one of them the
// counter falls 36 833 374 -> 83 124, so codex's final says 8 317 886 where the
// session actually burned 45 068 136. Summing final counters across the corpus
// gives 17 210 884 496; charging resets whole gives 17 277 894 648, and the
// second is the figure a cost model wants. Do not "fix" a run whose total
// exceeds codex's last reading by checking it against that reading.
func codexBill(payload map[string]any, session, billed *map[string]any) {
	if *session == nil {
		return
	}
	now, prev := *session, *billed
	delta := make(map[string]any, len(now))
	for k, v := range now {
		f, ok := v.(float64)
		if !ok {
			delta[k] = v
			continue
		}
		if p, ok := prev[k].(float64); ok && p <= f {
			f -= p
		}
		delta[k] = f
	}
	payload["usage"] = delta
	withTokens(payload, delta)
	// Named so nobody sums it. It is a gauge, not a delta.
	payload["session_tokens_to_date"] = now
	*billed = now
}
