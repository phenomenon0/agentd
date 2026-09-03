package tape

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

// opencode keeps every session in ~/.local/share/opencode/opencode.db --
// session / message / part, where a part is one atom of a turn (a text block,
// a tool call, a reasoning block) and its body is a JSON blob whose shape is
// keyed by part.data.type. There is also a 3.6 GB storage/ tree of the same
// records in the per-file format opencode used before it migrated; the db is
// the superset (777 sessions against 620 directories), so only the db is read.
//
// Everything is keyed on the part's own id, so a re-run reports duplicates.
//
// A tool part carries the call AND its result in one row -- input, output and
// state.status together -- so it is imported as the PAIR of events the journal
// models, TOOL_CALL_STARTED then COMPLETED or FAILED. Splitting it is what
// lets one histogram count attempts and outcomes across every harness in the
// corpus; keeping it as one row would make opencode the only harness whose
// tool attempts are invisible.
//
// Like the other importers, this never invents a run outcome: a session row
// records when it was last touched and not whether the work was any good.

// ImportOpenCode reads an opencode db and posts each session as a run.
// Opened read-only because opencode may be running.
func ImportOpenCode(ctx context.Context, dbPath, baseURL string, opt Options) (sessions, appended, duplicates int, err error) {
	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro")
	if err != nil {
		return 0, 0, 0, fmt.Errorf("open opencode db: %w", err)
	}
	defer db.Close()

	q := `SELECT id, coalesce(title,''), coalesce(directory,''), coalesce(agent,''),
	             coalesce(model,''), coalesce(parent_id,''), time_created,
	             coalesce(cost,0), coalesce(tokens_input,0), coalesce(tokens_output,0)
	      FROM session WHERE time_created >= ? ORDER BY time_created DESC`
	var floor int64
	if !opt.Since.IsZero() {
		floor = opt.Since.UnixMilli()
	}
	if opt.Limit > 0 {
		q += fmt.Sprintf(" LIMIT %d", opt.Limit)
	}
	rows, err := db.QueryContext(ctx, q, floor)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("scan sessions: %w", err)
	}
	type sess struct {
		id, title, dir, agent, model, parent string
		created, in, out                     int64
		cost                                 float64
	}
	var all []sess
	for rows.Next() {
		var s sess
		if err := rows.Scan(&s.id, &s.title, &s.dir, &s.agent, &s.model, &s.parent,
			&s.created, &s.cost, &s.in, &s.out); err != nil {
			rows.Close()
			return 0, 0, 0, err
		}
		all = append(all, s)
	}
	rows.Close()

	for _, s := range all {
		if err := ctx.Err(); err != nil {
			return sessions, appended, duplicates, err
		}
		events, err := openCodeEvents(ctx, db, s.id)
		if err != nil {
			return sessions, appended, duplicates, fmt.Errorf("session %s: %w", s.id, err)
		}
		if len(events) == 0 {
			continue
		}
		meta := map[string]any{"directory": s.dir, "agent": s.agent, "model": s.model,
			"title": s.title, "tokens_input": s.in, "tokens_output": s.out}
		if s.cost > 0 {
			meta["estimated_cost_usd"] = s.cost
		}
		// A subagent session is a child run, and without the link a parent's
		// work reads as if one agent did all of it.
		if s.parent != "" {
			meta["parent_session"] = s.parent
		}
		events = append([]Event{{Type: "RUN_STARTED", DedupeKey: "oc:session", TS: s.created,
			Payload: map[string]any{"message": s.title}, Metadata: meta}}, events...)

		a, d, err := postAll(ctx, baseURL, s.id, "opencode", events)
		appended, duplicates = appended+a, duplicates+d
		if err != nil {
			return sessions, appended, duplicates, fmt.Errorf("session %s: %w", s.id, err)
		}
		sessions++
		if opt.Progress != nil {
			fmt.Fprintf(opt.Progress, "  %-46s %6d events\n", s.id, len(events))
		}
	}
	return sessions, appended, duplicates, nil
}

// openCodeEvents turns one session's parts into journal events. Role and model
// live on the message, the body lives on the part, so the two are joined here
// rather than decoded twice.
func openCodeEvents(ctx context.Context, db *sql.DB, sessionID string) ([]Event, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT p.id, p.data, p.time_created, m.data
		FROM part p JOIN message m ON m.id = p.message_id
		WHERE p.session_id = ? ORDER BY p.time_created, p.id`, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Event
	for rows.Next() {
		var id, partJSON, msgJSON string
		var ts int64
		if err := rows.Scan(&id, &partJSON, &ts, &msgJSON); err != nil {
			return nil, err
		}
		var part, msg map[string]any
		// A row whose JSON will not parse is one lost part, not a lost import.
		if json.Unmarshal([]byte(partJSON), &part) != nil {
			continue
		}
		json.Unmarshal([]byte(msgJSON), &msg)
		out = append(out, openCodePart(part, msg, id, ts)...)
	}
	return out, rows.Err()
}

func openCodePart(part, msg map[string]any, id string, ts int64) []Event {
	native := str(part, "type")
	role := str(msg, "role")
	model, provider := str(msg, "modelID"), str(msg, "providerID")
	key := "oc:part:" + id
	meta := map[string]any{"native": native}

	switch native {
	case "text":
		if role == "assistant" {
			return []Event{{Type: "LLM_CALL_COMPLETED", DedupeKey: key, TS: ts, Metadata: meta,
				Payload: map[string]any{"message": str(part, "text"), "model": model, "provider": provider}}}
		}
		return []Event{{Type: "TEXT_MESSAGE_CONTENT", DedupeKey: key, TS: ts, Metadata: meta,
			Payload: map[string]any{"role": role, "delta": str(part, "text")}}}

	case "reasoning":
		return []Event{{Type: "LLM_CALL_COMPLETED", DedupeKey: key, TS: ts, Metadata: meta,
			Payload: map[string]any{"reasoning": str(part, "text"), "model": model, "provider": provider}}}

	case "tool":
		state := obj(part, "state")
		callID, name := str(part, "callID"), str(part, "tool")
		started := Event{Type: "TOOL_CALL_STARTED", DedupeKey: key + ":call", TS: ts, Metadata: meta,
			Payload: map[string]any{"tool_call_id": callID, "tool_name": name, "input": state["input"]}}
		done := Event{Type: "TOOL_CALL_COMPLETED", DedupeKey: key + ":result", TS: ts, Metadata: meta,
			Payload: map[string]any{"tool_call_id": callID, "tool_name": name, "output": str(state, "output")}}
		switch str(state, "status") {
		case "error":
			done.Type = "TOOL_CALL_FAILED"
			done.Payload["error"] = str(state, "error")
		case "pending", "running":
			// The call was made and never resolved -- the session was killed
			// mid-tool. Recording only the attempt is the truth; a COMPLETED
			// row here would be a fabricated outcome.
			return []Event{started}
		}
		return []Event{started, done}

	case "step-start":
		return []Event{{Type: "STEP_STARTED", DedupeKey: key, TS: ts, Metadata: meta,
			Payload: map[string]any{"model": model, "provider": provider}}}

	case "step-finish":
		return []Event{{Type: "STEP_COMPLETED", DedupeKey: key, TS: ts, Metadata: meta,
			Payload: withTokens(map[string]any{"reason": str(part, "reason"),
				"usage": part["tokens"], "cost": part["cost"]}, obj(part, "tokens"))}}

	case "patch":
		return []Event{{Type: "PATCH_APPLIED", DedupeKey: key, TS: ts, Metadata: meta,
			Payload: map[string]any{"files": part["files"], "hash": str(part, "hash")}}}

	case "file":
		return []Event{{Type: "FILE_READ", DedupeKey: key, TS: ts, Metadata: meta,
			Payload: map[string]any{"path": str(part, "url"), "mime": str(part, "mime")}}}

	case "compaction", "subtask":
		return []Event{{Type: "CHECKPOINT_SAVED", DedupeKey: key, TS: ts, Metadata: meta, Payload: part}}
	}
	return nil
}
