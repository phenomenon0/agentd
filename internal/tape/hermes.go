package tape

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	_ "modernc.org/sqlite"
)

// Hermes needs no hook. It already writes every message and every tool result
// to ~/.hermes/state.db (hermes_state.py: sessions, messages) and has done so
// for every session it ever ran -- so the adapter is an exporter, not an
// instrument. That is worth more than a live hook: it touches none of
// run_agent.py's seven thousand lines, and it backfills history that a hook
// installed today could never have captured.
//
// Every event is keyed on the message's own rowid, so the import is
// idempotent: run it twice, on a cron, or over a range already sent, and the
// second pass reports duplicates instead of doubling the corpus.
//
// One thing Hermes does not record is whether the run SUCCEEDED. end_reason
// spells how the session stopped (cli_close, cron_complete, compression), not
// whether the work was any good, and 143 of 208 sessions have no value at all.
// So this never emits RUN_FAILED -- inventing an outcome is worse than lacking
// one. Grading Hermes runs needs a judge pass over the tape; the tape is what
// this builds.

// HermesOptions is the shared Options under its original name, kept because
// three importers want the same three knobs and one of them shipped first.
type HermesOptions = Options

// ImportHermes reads a Hermes state.db and posts each session as a run.
// The database is opened read-only because Hermes may be running: an exporter
// that can write to the harness it is recording is a bug waiting for a bad day.
func ImportHermes(ctx context.Context, dbPath, baseURL string, opt HermesOptions) (sessions, appended, duplicates int, err error) {
	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro")
	if err != nil {
		return 0, 0, 0, fmt.Errorf("open hermes db: %w", err)
	}
	defer db.Close()

	q := `SELECT id, source, coalesce(model,''), started_at, coalesce(ended_at,0),
	             coalesce(end_reason,''), coalesce(title,''), coalesce(estimated_cost_usd,0)
	      FROM sessions WHERE started_at >= ? ORDER BY started_at`
	args := []any{float64(0)}
	if !opt.Since.IsZero() {
		args[0] = float64(opt.Since.UnixMilli()) / 1000
	}
	if opt.Limit > 0 {
		q += fmt.Sprintf(" LIMIT %d", opt.Limit)
	}
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("scan sessions: %w", err)
	}
	type sess struct {
		id, source, model, endReason, title string
		started, ended, cost                float64
	}
	var all []sess
	for rows.Next() {
		var s sess
		if err := rows.Scan(&s.id, &s.source, &s.model, &s.started, &s.ended, &s.endReason, &s.title, &s.cost); err != nil {
			rows.Close()
			return 0, 0, 0, err
		}
		all = append(all, s)
	}
	rows.Close()

	for _, s := range all {
		events, err := hermesEvents(ctx, db, s.id, s.model)
		if err != nil {
			return sessions, appended, duplicates, fmt.Errorf("session %s: %w", s.id, err)
		}

		meta := map[string]any{"source": s.source, "model": s.model}
		if s.title != "" {
			meta["title"] = s.title
		}
		if s.cost > 0 {
			meta["estimated_cost_usd"] = s.cost
		}
		open := Event{Type: "RUN_STARTED", DedupeKey: "hermes:start", TS: secToMS(s.started),
			Payload: map[string]any{"message": s.title}, Metadata: meta}
		events = append([]Event{open}, events...)
		if s.ended > 0 {
			events = append(events, Event{Type: "RUN_COMPLETED", DedupeKey: "hermes:end",
				TS: secToMS(s.ended), Payload: map[string]any{"reason": s.endReason}})
		}
		// 143 of 208 hermes sessions carry no ended_at, so the branch above left
		// them open. hermes posts directly rather than through postAll, so it
		// needs the same close.
		events = closeHarvested(events)

		for chunk := range chunks(events, MaxEvents) {
			res, err := Post(ctx, baseURL, Batch{
				RunID: "hermes-" + s.id, Harness: "hermes", TaskID: TaskID(), Events: chunk,
			})
			if err != nil {
				return sessions, appended, duplicates, fmt.Errorf("session %s: %w", s.id, err)
			}
			appended += res.Appended
			duplicates += res.Duplicates
		}
		sessions++
		if opt.Progress != nil {
			fmt.Fprintf(opt.Progress, "  %-40s %4d events\n", s.id, len(events))
		}
	}
	return sessions, appended, duplicates, nil
}

// hermesEvents turns one session's messages into journal events.
func hermesEvents(ctx context.Context, db *sql.DB, sessionID, sessionModel string) ([]Event, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT id, role, coalesce(content,''), coalesce(tool_call_id,''),
		       coalesce(tool_calls,''), coalesce(tool_name,''), timestamp,
		       coalesce(token_count,0), coalesce(finish_reason,'')
		FROM messages WHERE session_id = ? ORDER BY timestamp, id`, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	// Hermes leaves messages.tool_name NULL and links a result to its call by
	// tool_call_id instead, so the name lives only on the assistant row that
	// requested it. Carrying it forward is what lets the tool histogram pair
	// attempts with outcomes; without it every Hermes call reads as started
	// and never resolved, which is the shape of a harness that hangs.
	names := map[string]string{}

	var out []Event
	for rows.Next() {
		var (
			id                                     int64
			role, content, toolCallID, toolCallsJS string
			toolName, finish                       string
			ts                                     float64
			tokens                                 int64
		)
		if err := rows.Scan(&id, &role, &content, &toolCallID, &toolCallsJS, &toolName, &ts, &tokens, &finish); err != nil {
			return nil, err
		}
		key := fmt.Sprintf("hermes:msg:%d", id)
		at := secToMS(ts)

		switch role {
		case "tool":
			if toolName == "" {
				toolName = names[toolCallID]
			}
			out = append(out, Event{Type: "TOOL_CALL_COMPLETED", DedupeKey: key, TS: at,
				Payload: map[string]any{"tool_call_id": toolCallID, "tool_name": toolName, "output": content}})

		case "assistant":
			p := map[string]any{"model": sessionModel, "finish_reason": finish, "message": content}
			if tokens > 0 {
				p["total_tokens"] = tokens
			}
			out = append(out, Event{Type: "LLM_CALL_COMPLETED", DedupeKey: key, TS: at, Payload: p})
			// Each requested call gets its own STARTED row, so the histogram
			// counts attempts -- including the ones whose result never came
			// back, which is the tail that matters when grading a harness.
			for _, tc := range parseHermesToolCalls(toolCallsJS) {
				id, _ := tc.Payload["tool_call_id"].(string)
				name, _ := tc.Payload["tool_name"].(string)
				names[id] = name
				tc.DedupeKey, tc.TS = key+":"+id, at
				out = append(out, tc)
			}

		default: // user, system
			out = append(out, Event{Type: "TEXT_MESSAGE_CONTENT", DedupeKey: key, TS: at,
				Payload: map[string]any{"role": role, "delta": content}})
		}
	}
	return out, rows.Err()
}

// parseHermesToolCalls reads the OpenAI-shaped tool_calls JSON Hermes stores on
// assistant rows. Malformed JSON yields no rows rather than an error: one bad
// column in a 26k-message history must not abort an import that is otherwise
// entirely readable.
func parseHermesToolCalls(raw string) []Event {
	if raw == "" {
		return nil
	}
	var calls []struct {
		ID       string `json:"id"`
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	}
	if json.Unmarshal([]byte(raw), &calls) != nil {
		return nil
	}
	var out []Event
	for _, c := range calls {
		p := map[string]any{"tool_call_id": c.ID, "tool_name": c.Function.Name}
		// Arguments is a JSON string inside JSON. Re-parsed when it parses, so
		// the payload holds a real object and not a quoted blob nobody can query.
		var args any
		if json.Unmarshal([]byte(c.Function.Arguments), &args) == nil {
			p["input"] = args
		} else if c.Function.Arguments != "" {
			p["input"] = c.Function.Arguments
		}
		out = append(out, Event{Type: "TOOL_CALL_STARTED", Payload: p})
	}
	return out
}

func secToMS(sec float64) int64 { return int64(sec * 1000) }

// chunks yields slices of at most n. The server caps a batch at MaxEvents and
// a long Hermes session runs well past it.
func chunks(ev []Event, n int) func(func([]Event) bool) {
	return func(yield func([]Event) bool) {
		for len(ev) > 0 {
			k := min(n, len(ev))
			if !yield(ev[:k]) {
				return
			}
			ev = ev[k:]
		}
	}
}
