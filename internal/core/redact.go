package core

import "regexp"

// Journal redaction: applied to marshaled event JSON in SQLiteRunEventStore.Append, the one
// choke point for tool args, tool results, LLM messages, and (via TailChannel) the SSE stream,
// and to marshaled snapshot JSON in MarshalSnapshot between marshal and gzip (the durable
// checkpoint blob can carry the same tool outputs). Patterns must be JSON-safe: a match may
// never include a `"` or `\` it doesn't put back, so the workspace key=value patterns (optional
// quotes) are NOT reused here.

type redactRule struct {
	re   *regexp.Regexp
	repl string
}

var journalRedactRules = []redactRule{
	// Bare tokens (no quotes possible inside the match).
	{regexp.MustCompile(`sk-[a-zA-Z0-9_-]{16,}`), "[REDACTED]"}, // OpenAI / Anthropic / test-style keys
	{regexp.MustCompile(`AKIA[0-9A-Z]{16}`), "[REDACTED]"},
	{regexp.MustCompile(`gh[ps]_[a-zA-Z0-9]{36}`), "[REDACTED]"},
	{regexp.MustCompile(`github_pat_[a-zA-Z0-9_]{60,}`), "[REDACTED]"},
	{regexp.MustCompile(`xox[baprs]-[a-zA-Z0-9-]{10,}`), "[REDACTED]"},
	{regexp.MustCompile(`eyJ[a-zA-Z0-9_-]{10,}\.eyJ[a-zA-Z0-9_-]{10,}\.[a-zA-Z0-9_-]{10,}`), "[REDACTED]"}, // JWT
	// JSON pair: "api_key":"..." (value without escapes; escaped values fall through to bare tokens).
	{regexp.MustCompile(`(?i)"(api[_-]?key|apikey|password|passwd|secret|token|authorization)"\s*:\s*"[^"\\]{4,}"`), `"$1":"[REDACTED]"`},
	// env-file style inside tool output text: PASSWORD=hunter2
	{regexp.MustCompile(`(?i)(api[_-]?key|apikey|password|passwd|secret|token)=([a-zA-Z0-9_/+-]{8,})`), "$1=[REDACTED]"},
}

// redactJSON scrubs secret-shaped substrings from marshaled JSON without breaking its syntax.
func redactJSON(b []byte) []byte {
	for _, r := range journalRedactRules {
		b = r.re.ReplaceAll(b, []byte(r.repl))
	}
	return b
}
