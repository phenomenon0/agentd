package tape

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// amp keeps one JSON document per thread at
// ~/.local/share/amp/threads/T-<uuid>.json -- not JSONL, the whole conversation
// rewritten on every turn. That shape decides the importer: the file is read
// whole, and there is no per-line timestamp to lean on.
//
// Two things amp records that no other harness here does, and both are worth
// the import on their own:
//
//   - Per-assistant-turn cache accounting (cacheCreationInputTokens /
//     cacheReadInputTokens beside input and output). Cost and latency modelling
//     over the corpus needs the cache split; every other source reports one
//     input number that silently mixes the two.
//   - A "cancelled" tool status, distinct from "error". 46 of 2 835 tool
//     results on this machine are cancelled -- a human stopping a tool
//     mid-flight, which is the single most valuable negative label in the
//     corpus and the one a success/failure boolean destroys.
//
// Timestamps are best-effort: only assistant turns carry one (in usage), so
// user turns inherit the last time seen, falling back to the thread's created.
// A monotonic-but-approximate clock beats a zero, because seq order is already
// exact and the timestamp is only used for rate and duration questions.

// ImportAmp reads an amp threads directory and posts each thread as a run.
func ImportAmp(ctx context.Context, root, baseURL string, opt Options) (sessions, appended, duplicates int, err error) {
	files, err := findAmpThreads(root, opt)
	if err != nil {
		return 0, 0, 0, err
	}
	for _, path := range files {
		if err := ctx.Err(); err != nil {
			return sessions, appended, duplicates, err
		}
		runID, events, err := ampEvents(path)
		if err != nil {
			if opt.Progress != nil {
				fmt.Fprintf(opt.Progress, "  %-46s SKIPPED: %v\n", filepath.Base(path), err)
			}
			continue
		}
		if len(events) == 0 {
			continue
		}
		a, d, err := postAll(ctx, baseURL, runID, "amp", events)
		appended, duplicates = appended+a, duplicates+d
		if err != nil {
			return sessions, appended, duplicates, fmt.Errorf("%s: %w", runID, err)
		}
		sessions++
		if opt.Progress != nil {
			fmt.Fprintf(opt.Progress, "  %-46s %6d events\n", runID, len(events))
		}
	}
	return sessions, appended, duplicates, nil
}

func findAmpThreads(root string, opt Options) ([]string, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", root, err)
	}
	type entry struct {
		path string
		mod  int64
	}
	var found []entry
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		if !opt.Since.IsZero() && info.ModTime().Before(opt.Since) {
			continue
		}
		found = append(found, entry{filepath.Join(root, e.Name()), info.ModTime().UnixMilli()})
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

func ampEvents(path string) (runID string, events []Event, err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", nil, err
	}
	var thread map[string]any
	if err := json.Unmarshal(raw, &thread); err != nil {
		return "", nil, err
	}
	runID = str(thread, "id")
	if runID == "" {
		runID = filepath.Base(path[:len(path)-len(filepath.Ext(path))])
	}

	ts := int64(num(thread, "created"))
	meta := map[string]any{"agent_mode": str(thread, "agentMode")}
	if trees := arr(obj(obj(thread, "env"), "initial"), "trees"); len(trees) > 0 {
		if t, ok := trees[0].(map[string]any); ok {
			meta["workspace"] = str(t, "uri")
		}
	}
	events = append(events, Event{Type: "RUN_STARTED", DedupeKey: "amp:thread", TS: ts,
		Payload: map[string]any{"message": str(thread, "title")}, Metadata: meta})

	// tool_result names only the id it answers, so the name is carried forward
	// from the tool_use block -- see the same note in claude_transcript.go.
	names := map[string]string{}
	for i, m := range arr(thread, "messages") {
		msg, _ := m.(map[string]any)
		if msg == nil {
			continue
		}
		// messageId is the thread's own index and is what a re-export keeps
		// stable; the slice position is the fallback for the older documents
		// that predate it.
		id := int(num(msg, "messageId"))
		if _, ok := msg["messageId"]; !ok {
			id = i
		}
		role := str(msg, "role")
		usage := obj(msg, "usage")
		if at := ampTime(usage); at > 0 {
			ts = at
		}
		for j, b := range arr(msg, "content") {
			block, _ := b.(map[string]any)
			if block == nil {
				continue
			}
			key := fmt.Sprintf("amp:%d:%d", id, j)
			native := map[string]any{"native": str(block, "type")}
			switch str(block, "type") {
			case "text":
				if role == "user" {
					events = append(events, Event{Type: "TEXT_MESSAGE_CONTENT", DedupeKey: key, TS: ts, Metadata: native,
						Payload: map[string]any{"role": "user", "delta": str(block, "text")}})
					continue
				}
				p := map[string]any{"message": str(block, "text"), "model": str(usage, "model")}
				if len(usage) > 0 {
					p = withTokens(map[string]any{"message": str(block, "text"),
						"model": str(usage, "model"), "usage": usage}, usage)
				}
				events = append(events, Event{Type: "LLM_CALL_COMPLETED", DedupeKey: key, TS: ts, Metadata: native, Payload: p})
			case "thinking":
				events = append(events, Event{Type: "LLM_CALL_COMPLETED", DedupeKey: key, TS: ts, Metadata: native,
					Payload: map[string]any{"reasoning": str(block, "thinking"), "model": str(usage, "model")}})
			case "tool_use":
				names[str(block, "id")] = str(block, "name")
				events = append(events, Event{Type: "TOOL_CALL_STARTED", DedupeKey: key, TS: ts, Metadata: native,
					Payload: map[string]any{"tool_call_id": str(block, "id"), "tool_name": str(block, "name"), "input": block["input"]}})
			case "tool_result":
				run := obj(block, "run")
				status := str(run, "status")
				id := str(block, "toolUseID")
				e := Event{Type: "TOOL_CALL_COMPLETED", DedupeKey: key, TS: ts, Metadata: native,
					Payload: map[string]any{"tool_call_id": id, "tool_name": names[id], "status": status, "output": run["result"]}}
				switch status {
				case "error", "cancelled":
					// cancelled is not success. It is also not the same thing as
					// error, so the status stays in the payload: a human aborting
					// a tool is a label worth keeping distinct from a tool that
					// broke.
					e.Type = "TOOL_CALL_FAILED"
				case "in-progress", "queued":
					// The thread was written while the tool was still running.
					// The attempt is the truth; a completion here would be
					// fabricated.
					continue
				}
				events = append(events, e)
			}
		}
		// stopReason spells how the turn ended, not whether it was any good, so
		// it closes a step and never the run.
		if reason := str(obj(msg, "state"), "stopReason"); reason != "" {
			events = append(events, Event{Type: "STEP_COMPLETED", DedupeKey: fmt.Sprintf("amp:%d:stop", id), TS: ts,
				Payload: withTokens(map[string]any{"reason": reason, "usage": usage}, usage)})
		}
	}
	return runID, events, nil
}

func ampTime(usage map[string]any) int64 {
	t, err := time.Parse(time.RFC3339, str(usage, "timestamp"))
	if err != nil {
		return 0
	}
	return t.UnixMilli()
}
