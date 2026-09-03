package tape

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Claude Code writes a full transcript of every session to
// ~/.claude/projects/<cwd-slug>/<session-uuid>.jsonl, and it has done so since
// long before the hook in claude.go existed. The hook is the live instrument;
// this is the back catalogue -- 1123 files the hook could never have captured
// because it was not installed yet.
//
// The two land in the SAME run. Both key on the session uuid, so a session
// recorded live and backfilled later is one tape, not two, and their dedupe
// keys do not collide: the hook writes "<HookName>:<id>" and this writes
// "cc:<uuid>:<block>". A re-import of a session the hook already covered adds
// the transcript's detail beside the hook's, which is the point -- the hook
// sees tool calls, the transcript sees the reasoning that chose them.
//
// One line can carry several content blocks (a thinking block, a sentence, and
// three tool_use calls all share one message uuid), so the block index is part
// of the key. Without it the first block would absorb the rest as duplicates
// and every multi-tool turn in the corpus would show exactly one call.

// ImportClaudeTranscripts walks a Claude Code projects root and posts each
// transcript as a run.
func ImportClaudeTranscripts(ctx context.Context, root, baseURL string, opt Options) (sessions, appended, duplicates int, err error) {
	files, err := findTranscripts(root, opt)
	if err != nil {
		return 0, 0, 0, err
	}
	for _, path := range files {
		if err := ctx.Err(); err != nil {
			return sessions, appended, duplicates, err
		}
		runID, events, skipped, err := transcriptEvents(path)
		if err != nil {
			if opt.Progress != nil {
				fmt.Fprintf(opt.Progress, "  %-46s SKIPPED: %v\n", filepath.Base(path), err)
			}
			continue
		}
		if len(events) == 0 {
			continue
		}
		a, d, err := postAll(ctx, baseURL, runID, "claude-code", events)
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

func findTranscripts(root string, opt Options) ([]string, error) {
	type entry struct {
		path string
		mod  int64
	}
	var found []entry
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".jsonl") {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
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

func transcriptEvents(path string) (runID string, events []Event, skipped int, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", nil, 0, err
	}
	defer f.Close()
	runID = strings.TrimSuffix(filepath.Base(path), ".jsonl")

	opened := false
	// The name of a tool lives only on the assistant's tool_use block; the
	// user's tool_result names nothing but the id. Carrying it forward is what
	// lets "which tool failed" be one query instead of a self-join -- and
	// claude-code holds 1 587 of the corpus's tool failures, the largest set of
	// negative labels in it.
	names := map[string]string{}
	badLines, scanErr := scanJSONL(f, func(n int, raw []byte) {
		var rec map[string]any
		if json.Unmarshal(raw, &rec) != nil {
			return
		}
		// There is no session-open record, so the first line that carries the
		// ambient facts opens the run. This states when the run began and
		// where -- it does not state how it ended, which the transcript never
		// says and this must not guess.
		if !opened && str(rec, "cwd") != "" {
			opened = true
			events = append(events, Event{Type: "RUN_STARTED", DedupeKey: "cc:session",
				TS: claudeTS(rec), Payload: map[string]any{"message": str(rec, "cwd")},
				Metadata: map[string]any{"cwd": str(rec, "cwd"), "version": str(rec, "version"),
					"git_branch": str(rec, "gitBranch"), "project": filepath.Base(filepath.Dir(path))}})
		}
		got := transcriptRecord(rec, n, names)
		if len(got) == 0 {
			skipped++
		}
		events = append(events, got...)
	})
	return runID, events, skipped + badLines, scanErr
}

func transcriptRecord(rec map[string]any, line int, names map[string]string) []Event {
	native := str(rec, "type")
	ts := claudeTS(rec)
	uuid := str(rec, "uuid")
	// Ambient records (mode, ai-title, last-prompt) carry no uuid; the line
	// number keys them, which is stable for an append-only transcript.
	key := uuid
	if key == "" {
		key = fmt.Sprintf("line%d", line)
	}
	key = "cc:" + key
	meta := func() map[string]any { return map[string]any{"native": native} }

	switch native {
	case "mode", "permission-mode":
		return []Event{{Type: "MODE_CHANGED", DedupeKey: key, TS: ts, Metadata: meta(),
			Payload: map[string]any{"mode": str(rec, "mode") + str(rec, "permissionMode")}}}
	case "ai-title":
		return []Event{{Type: "CHECKPOINT_SAVED", DedupeKey: key, TS: ts, Metadata: meta(),
			Payload: map[string]any{"title": str(rec, "aiTitle")}}}
	case "file-history-delta":
		// The only record in any of these formats that names a file Claude
		// Code actually changed, which is why FILE_WRITTEN has had no emitter.
		return []Event{{Type: "FILE_WRITTEN", DedupeKey: key, TS: ts, Metadata: meta(),
			Payload: map[string]any{"path": str(rec, "trackingPath")}}}
	case "system":
		return []Event{{Type: "CHECKPOINT_SAVED", DedupeKey: key, TS: ts, Metadata: meta(),
			Payload: map[string]any{"subtype": str(rec, "subtype"), "duration_ms": rec["durationMs"]}}}
	case "user", "assistant":
	default:
		// attachment, last-prompt, file-history-snapshot, agent-name,
		// queue-operation: client plumbing (441 of one session's 740 attachments
		// are a token-count reminder). The handful that do carry work -- a file
		// or edit surfaced into context -- restate a Read or Edit whose tool_use
		// and tool_result are already imported above.
		return nil
	}

	msg := obj(rec, "message")
	model := str(msg, "model")
	// A user turn is a plain string; every other body is a block list.
	if s, ok := msg["content"].(string); ok {
		return []Event{{Type: "TEXT_MESSAGE_CONTENT", DedupeKey: key, TS: ts, Metadata: meta(),
			Payload: map[string]any{"role": "user", "delta": s}}}
	}

	var out []Event
	for i, b := range arr(msg, "content") {
		block, _ := b.(map[string]any)
		if block == nil {
			continue
		}
		bkey := fmt.Sprintf("%s:%d", key, i)
		switch str(block, "type") {
		case "text":
			if native == "user" {
				out = append(out, Event{Type: "TEXT_MESSAGE_CONTENT", DedupeKey: bkey, TS: ts, Metadata: meta(),
					Payload: map[string]any{"role": "user", "delta": str(block, "text")}})
				break
			}
			out = append(out, Event{Type: "LLM_CALL_COMPLETED", DedupeKey: bkey, TS: ts, Metadata: meta(),
				Payload: withTokens(map[string]any{"message": str(block, "text"), "model": model,
					"usage": msg["usage"]}, obj(msg, "usage"))})
		case "thinking":
			out = append(out, Event{Type: "LLM_CALL_COMPLETED", DedupeKey: bkey, TS: ts, Metadata: meta(),
				Payload: map[string]any{"reasoning": str(block, "thinking"), "model": model}})
		case "tool_use":
			names[str(block, "id")] = str(block, "name")
			out = append(out, Event{Type: "TOOL_CALL_STARTED", DedupeKey: bkey, TS: ts, Metadata: meta(),
				Payload: map[string]any{"tool_call_id": str(block, "id"), "tool_name": str(block, "name"), "input": block["input"]}})
		case "tool_result":
			id := str(block, "tool_use_id")
			e := Event{Type: "TOOL_CALL_COMPLETED", DedupeKey: bkey, TS: ts, Metadata: meta(),
				Payload: map[string]any{"tool_call_id": id, "tool_name": names[id], "output": claudeResultText(block)}}
			if bad, _ := block["is_error"].(bool); bad {
				e.Type = "TOOL_CALL_FAILED"
			}
			out = append(out, e)
		}
	}
	return out
}

// claudeResultText flattens a tool_result body, which is a string on the short
// path and a block list on the long one.
func claudeResultText(block map[string]any) string {
	if s, ok := block["content"].(string); ok {
		return s
	}
	return textOf(arr(block, "content"))
}

func claudeTS(rec map[string]any) int64 {
	t, err := time.Parse(time.RFC3339, str(rec, "timestamp"))
	if err != nil {
		return 0
	}
	return t.UnixMilli()
}
