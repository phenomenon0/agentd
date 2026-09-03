package tape

import (
	"encoding/json"
	"fmt"
	"io"
)

// Claude Code delivers one JSON object on a hook process's stdin and reads a
// JSON object back on stdout. The adapter is a hook because a hook is
// involuntary: the agent does not have to remember to log, cannot decide to
// skip it, and cannot summarize it flatteringly. A tape the recorded party
// writes at its own discretion is a tape of what it wanted recorded.
//
// The mapping is deliberately shallow. Only the fields agentd has a name for
// are renamed (tool_name, input, output); everything else in the hook payload
// -- permission_mode, cwd, hook_event_name, whatever a future Claude Code adds
// -- is left exactly as it arrived, because the endpoint stores unrecognized
// payload keys verbatim. An adapter that filtered here would be re-introducing
// the narrowing the endpoint was fixed to stop.

// claudeEventFor maps a hook event name onto the journal vocabulary. The empty
// string means "nothing worth a row" -- Notification and PreCompact describe
// the harness's own housekeeping, not the run's work.
func claudeEventFor(hook string, failed bool) string {
	switch hook {
	case "SessionStart":
		return "RUN_STARTED"
	case "UserPromptSubmit":
		return "TEXT_MESSAGE_CONTENT"
	case "PreToolUse":
		return "TOOL_CALL_STARTED"
	case "PostToolUse":
		if failed {
			return "TOOL_CALL_FAILED"
		}
		return "TOOL_CALL_COMPLETED"
	case "SubagentStop":
		return "STEP_COMPLETED"
	case "Stop", "SessionEnd":
		return "RUN_COMPLETED"
	}
	return ""
}

// toolFailed reads Claude Code's several spellings of "that tool did not work".
// Unknown shapes count as success: a tape that guesses failure would poison the
// outcome column that the whole corpus is scored on, and a missed failure is
// recoverable from the payload while a fabricated one is not.
func toolFailed(resp any) bool {
	m, ok := resp.(map[string]any)
	if !ok {
		return false
	}
	if b, ok := m["is_error"].(bool); ok && b {
		return true
	}
	if s, ok := m["error"].(string); ok && s != "" {
		return true
	}
	if s, ok := m["status"].(string); ok && s == "error" {
		return true
	}
	return false
}

// ClaudeHook turns one hook delivery into a batch. It returns an empty batch
// (no error) for hook events that carry no run signal, so the caller's only
// job is to send whatever comes back.
func ClaudeHook(r io.Reader) (Batch, error) {
	var in map[string]any
	if err := json.NewDecoder(r).Decode(&in); err != nil {
		return Batch{}, fmt.Errorf("hook stdin is not JSON: %w", err)
	}

	hook, _ := in["hook_event_name"].(string)
	session, _ := in["session_id"].(string)
	if session == "" {
		return Batch{}, fmt.Errorf("hook payload has no session_id; nothing to key the run on")
	}

	typ := claudeEventFor(hook, toolFailed(in["tool_response"]))
	if typ == "" {
		return Batch{}, nil
	}

	// Everything not lifted into metadata stays in the payload under its
	// original name. The three renames below are the only ones agentd's own
	// readers depend on (the tool histogram and `agentd show` read tool_name).
	payload := map[string]any{}
	for k, v := range in {
		switch k {
		case "session_id", "transcript_path", "cwd", "permission_mode":
			continue // metadata: describes the run, not this event
		case "tool_input":
			payload["input"] = v
		case "tool_response":
			payload["output"] = v
		case "prompt":
			payload["message"] = v
		default:
			payload[k] = v
		}
	}

	meta := map[string]any{}
	for _, k := range []string{"transcript_path", "cwd", "permission_mode"} {
		if v, ok := in[k]; ok {
			meta[k] = v
		}
	}

	ev := Event{Type: typ, Payload: payload, Metadata: meta, TS: nowMS()}
	// Claude Code carries a per-call id on tool hooks; when present it makes a
	// redelivery a duplicate instead of a second row. When absent there is no
	// honest key -- two identical Bash calls really are two events -- so the
	// batch goes without one rather than with a fabricated one.
	if id, _ := in["tool_use_id"].(string); id != "" {
		ev.DedupeKey = hook + ":" + id
	}

	return Batch{RunID: session, Harness: "claude-code", TaskID: TaskID(), Events: []Event{ev}}, nil
}
