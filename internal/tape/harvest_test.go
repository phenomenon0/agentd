package tape

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phenomenon0/agentd/internal/core"
)

// The journal's vocabulary is a trust boundary: POST /runs/{id}/events rejects
// any type outside it. An importer that names a type the server will refuse
// does not fail at build time and does not fail on the first session -- it
// fails on the one session in four hundred that happens to contain that record,
// after the previous three hundred are already committed. Then the import
// reports an error, the operator re-runs it, and the same partial corpus comes
// back. So every type any mapper can produce is checked here, where a typo
// costs a test run instead of a half-written harvest.
func TestEveryMappedTypeIsInTheJournalVocabulary(t *testing.T) {
	for src, table := range map[string]map[string]string{"dsh": dshJournalType, "codex": codexJournalType} {
		for native, journal := range table {
			if !core.IsKnownRunEventType(core.RunEventType(journal)) {
				t.Errorf("%s maps %q to %q, which the journal will reject; allowed: %v",
					src, native, journal, core.RunEventTypeNames())
			}
		}
	}
	// The tables are only half of it: the switches promote types the tables do
	// not name (a failed tool, a denied approval), so the mappers are run.
	for _, e := range allSampleEvents(t) {
		if !core.IsKnownRunEventType(core.RunEventType(e.Type)) {
			t.Errorf("a mapper produced %q, which the journal will reject", e.Type)
		}
	}
}

// The corpus exists to grade harnesses against each other, so status and
// last_error are the columns everything is scored on. An importer that turns an
// unresolved tool call into a completed one, or a failed turn into a clean one,
// does not lose information -- it writes the wrong answer into the exact
// column the grading reads, and nothing downstream can tell it apart from a
// harness that really did succeed.
func TestImportersNeverInventAnOutcome(t *testing.T) {
	// A DSH turn that ended in an error must not read as a completed step.
	turn := decode(t, `{"type":"turn/end","seq":9,"time":1,"data":{"turn":3,
		"reason":{"kind":"error","error":{"message":"boom"}}}}`)
	e, ok := dshEvent(turn, map[string]string{})
	if !ok || e.Type != "STEP_FAILED" {
		t.Errorf("dsh turn/end with reason.kind=error mapped to %q, want STEP_FAILED", e.Type)
	}
	if !strings.Contains(toJSON(e.Payload), "boom") {
		t.Errorf("the failure message did not survive: %s", toJSON(e.Payload))
	}

	// An opencode tool the session died in the middle of has an input and no
	// output. It must produce the attempt and nothing else.
	pending := decode(t, `{"type":"tool","callID":"c1","tool":"bash",
		"state":{"status":"running","input":{"command":"sleep 900"}}}`)
	got := openCodePart(pending, map[string]any{"role": "assistant"}, "p1", 5)
	if len(got) != 1 || got[0].Type != "TOOL_CALL_STARTED" {
		t.Fatalf("an unresolved opencode tool produced %s, want exactly one TOOL_CALL_STARTED", types(got))
	}

	// The same tool, resolved with an error, must be FAILED and not COMPLETED.
	errored := decode(t, `{"type":"tool","callID":"c1","tool":"bash",
		"state":{"status":"error","input":{},"error":"exit 1"}}`)
	got = openCodePart(errored, map[string]any{"role": "assistant"}, "p2", 5)
	if len(got) != 2 || got[1].Type != "TOOL_CALL_FAILED" {
		t.Fatalf("a failed opencode tool produced %s, want TOOL_CALL_STARTED then TOOL_CALL_FAILED", types(got))
	}

	// A Codex exec that exited non-zero is a failed tool, not a completed one.
	var session, billed map[string]any
	exec := decode(t, `{"type":"event_msg","timestamp":"2026-01-01T00:00:00Z",
		"payload":{"type":"exec_command_end","call_id":"c9","exit_code":2,"aggregated_output":"no such file"}}`)
	ce, ok := codexEvent(exec, 1, map[string]string{"c9": "exec"}, &session, &billed)
	if !ok || ce.Type != "TOOL_CALL_FAILED" {
		t.Errorf("codex exec_command_end with exit_code=2 mapped to %q, want TOOL_CALL_FAILED", ce.Type)
	}

	// A Claude Code tool_result flagged is_error is a failure the transcript
	// states outright; reading it as a completion would invent a success the
	// harness never claimed.
	res := transcriptRecord(decode(t, `{"type":"user","uuid":"u1","message":{"content":
		[{"type":"tool_result","tool_use_id":"t1","is_error":true,"content":"ENOENT"}]}}`), 1, map[string]string{})
	if len(res) != 1 || res[0].Type != "TOOL_CALL_FAILED" {
		t.Errorf("claude tool_result is_error produced %s, want TOOL_CALL_FAILED", types(res))
	}

	// amp is the only source here that distinguishes a cancelled tool from a
	// broken one. Both are non-success, and collapsing cancelled into completed
	// would label a human abort as work that landed.
	amp := ampFixture(t, `{"id":"T-1","created":1,"messages":[{"role":"assistant","messageId":1,"content":[
		{"type":"tool_use","id":"t1","name":"bash","input":{}},
		{"type":"tool_use","id":"t2","name":"bash","input":{}},
		{"type":"tool_use","id":"t3","name":"bash","input":{}}]},
		{"role":"user","messageId":2,"content":[
		{"type":"tool_result","toolUseID":"t1","run":{"status":"cancelled"}},
		{"type":"tool_result","toolUseID":"t2","run":{"status":"error","result":"boom"}},
		{"type":"tool_result","toolUseID":"t3","run":{"status":"in-progress"}}]}]}`)
	var got2 []string
	for _, e := range amp {
		if strings.HasPrefix(e.Type, "TOOL_CALL_") {
			got2 = append(got2, e.Type+"/"+status(e))
		}
	}
	want := "TOOL_CALL_STARTED/,TOOL_CALL_STARTED/,TOOL_CALL_STARTED/," +
		"TOOL_CALL_FAILED/cancelled,TOOL_CALL_FAILED/error"
	if strings.Join(got2, ",") != want {
		t.Errorf("amp tool outcomes = %v\n                    want %s", got2, want)
	}
}

// One Claude Code transcript line carries every content block of a turn under a
// single uuid -- a thinking block, a sentence, and three tool_use calls all
// share it. If the uuid alone keyed the events, the first block would be
// appended and the rest dropped as duplicates, so every multi-tool turn in the
// corpus would show exactly one call and the tool histogram would undercount
// the busiest turns by the largest margin.
func TestOneClaudeLineKeysEveryBlockSeparately(t *testing.T) {
	got := transcriptRecord(decode(t, `{"type":"assistant","uuid":"u1","message":{"model":"opus","content":[
		{"type":"thinking","thinking":"hm"},
		{"type":"text","text":"ok"},
		{"type":"tool_use","id":"t1","name":"Bash","input":{}},
		{"type":"tool_use","id":"t2","name":"Read","input":{}}]}}`), 1, map[string]string{})
	if len(got) != 4 {
		t.Fatalf("got %d events from a 4-block line: %s", len(got), types(got))
	}
	seen := map[string]bool{}
	for _, e := range got {
		if e.DedupeKey == "" || seen[e.DedupeKey] {
			t.Fatalf("dedupe key %q repeats; the later blocks of this turn would be dropped", e.DedupeKey)
		}
		seen[e.DedupeKey] = true
	}
}

func status(e Event) string { s, _ := e.Payload["status"].(string); return s }

// ampFixture writes one thread document and returns the events it imports to,
// which is also the only way to exercise amp's whole-file read path.
func ampFixture(t *testing.T, doc string) []Event {
	t.Helper()
	path := filepath.Join(t.TempDir(), "T-1.json")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	_, ev, err := ampEvents(path)
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

// Two events out of one opencode part is what lets a single histogram count
// attempts and outcomes across every harness. They therefore need two dedupe
// keys: one key for both means the second event is silently absorbed as a
// duplicate, and opencode becomes the one harness whose tools always start and
// never finish -- the exact shape of a harness that hangs.
func TestOneOpenCodeToolPartYieldsTwoDistinctKeys(t *testing.T) {
	part := decode(t, `{"type":"tool","callID":"c1","tool":"bash",
		"state":{"status":"completed","input":{},"output":"ok"}}`)
	got := openCodePart(part, map[string]any{"role": "assistant"}, "prt_1", 5)
	if len(got) != 2 {
		t.Fatalf("got %d events, want 2", len(got))
	}
	if got[0].DedupeKey == got[1].DedupeKey {
		t.Fatalf("both events share dedupe key %q; the result would be dropped as a duplicate", got[0].DedupeKey)
	}
	for _, e := range got {
		if e.DedupeKey == "" {
			t.Fatalf("%s has no dedupe key, so a re-import would double it", e.Type)
		}
	}
}

// A single tool result can be tens of megabytes; the server rejects a batch
// over 4 MiB outright. shrink has to bring the row under budget, and the thing
// it must not cut on the way is the short field that links the result back to
// its call -- an orphaned 200 KB of output is worse than none, because it is
// counted as a resolved tool by every query that pairs on tool_call_id.
func TestShrinkKeepsTheToolLinkageItTruncatesAround(t *testing.T) {
	p := map[string]any{
		"tool_call_id": "call_abc",
		"tool_name":    "bash",
		"output":       strings.Repeat("x", 5<<20),
	}
	shrink(p, maxEventBytes)

	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) > maxEventBytes {
		t.Fatalf("shrunk payload is %d bytes, over the %d budget", len(b), maxEventBytes)
	}
	if p["tool_call_id"] != "call_abc" || p["tool_name"] != "bash" {
		t.Fatalf("shrink dropped the linkage fields: %s", string(b)[:200])
	}
	out, _ := p["output"].(string)
	if !strings.Contains(out, "tape truncated") {
		t.Errorf("truncation is silent; a reader cannot tell a cut result from a short one")
	}
}

// A live session log's last line is routinely half-flushed, and a foreign
// format changes under you. Neither may cost the lines that did parse.
func TestUnparseableLinesAreCountedNotFatal(t *testing.T) {
	in := "{\"a\":1}\n{not json\n\n{\"b\":2}\n"
	n := 0
	skipped, err := scanJSONL(strings.NewReader(in), func(int, []byte) { n++ })
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 || skipped != 1 {
		t.Fatalf("parsed %d, skipped %d; want 2 parsed and 1 skipped", n, skipped)
	}
}

// allSampleEvents runs every mapper over one record of each shape it handles,
// so the vocabulary check sees the types the switches promote and not only the
// ones the tables name.
func allSampleEvents(t *testing.T) []Event {
	t.Helper()
	var out []Event
	names := map[string]string{"c1": "bash"}
	for _, raw := range []string{
		`{"type":"user/message","seq":1,"data":{"content":[{"type":"text","text":"hi"}]}}`,
		`{"type":"assistant/message","seq":2,"data":{"message":{"content":[{"type":"text","text":"yo"}],"source":{"model":"m"}}}}`,
		`{"type":"tool/call","seq":3,"data":{"callId":"c1","name":"bash","arguments":"{}"}}`,
		`{"type":"tool/result","seq":4,"data":{"message":{"source":{"callId":"c1"},"content":[{"isError":true,"content":[{"type":"text","text":"e"}]}]}}}`,
		`{"type":"turn/end","seq":5,"data":{"reason":{"kind":"error","error":{"message":"x"}}}}`,
		`{"type":"approval/decided","seq":6,"data":{"outcome":"denied"}}`,
	} {
		if e, ok := dshEvent(decode(t, raw), names); ok {
			out = append(out, e)
		}
	}
	var session, billed map[string]any
	for _, raw := range []string{
		`{"type":"session_meta","payload":{"session_id":"s","cwd":"/tmp"}}`,
		`{"type":"event_msg","payload":{"type":"user_message","message":"hi"}}`,
		`{"type":"response_item","payload":{"type":"function_call","call_id":"c9","name":"w","arguments":"{}"}}`,
		`{"type":"event_msg","payload":{"type":"exec_command_end","call_id":"c9","exit_code":1}}`,
		`{"type":"event_msg","payload":{"type":"task_complete","turn_id":"t"}}`,
		`{"type":"compacted","payload":{"message":"","replacement_history":[]}}`,
	} {
		if e, ok := codexEvent(decode(t, raw), 1, names, &session, &billed); ok {
			out = append(out, e)
		}
	}
	for _, raw := range []string{
		`{"type":"text","text":"hi"}`,
		`{"type":"reasoning","text":"hm"}`,
		`{"type":"tool","callID":"c1","tool":"bash","state":{"status":"error","input":{},"error":"e"}}`,
		`{"type":"step-start"}`, `{"type":"step-finish","reason":"stop"}`,
		`{"type":"patch","files":[],"hash":"h"}`, `{"type":"file","url":"file:///x"}`,
		`{"type":"compaction","auto":true}`, `{"type":"subtask","prompt":"p"}`,
	} {
		out = append(out, openCodePart(decode(t, raw), map[string]any{"role": "assistant"}, "p", 1)...)
	}
	for _, raw := range []string{
		`{"type":"user","uuid":"u1","cwd":"/tmp","message":{"content":"hi"}}`,
		`{"type":"assistant","uuid":"u2","message":{"model":"m","content":[{"type":"thinking","thinking":"t"},{"type":"text","text":"x"},{"type":"tool_use","id":"t1","name":"Bash","input":{}}]}}`,
		`{"type":"user","uuid":"u3","message":{"content":[{"type":"tool_result","tool_use_id":"t1","is_error":true,"content":"e"}]}}`,
		`{"type":"system","uuid":"u4","subtype":"turn_duration","durationMs":12}`,
		`{"type":"file-history-delta","uuid":"u5","trackingPath":"/tmp/a.go"}`,
		`{"type":"mode","uuid":"u6","mode":"plan"}`,
		`{"type":"ai-title","uuid":"u7","aiTitle":"t"}`,
	} {
		out = append(out, transcriptRecord(decode(t, raw), 1, map[string]string{})...)
	}
	out = append(out, ampFixture(t, `{"id":"T-1","created":1,"title":"t","messages":[
		{"role":"user","messageId":0,"content":[{"type":"text","text":"hi"}]},
		{"role":"assistant","messageId":1,"state":{"stopReason":"tool_use"},
		 "usage":{"model":"m","timestamp":"2026-01-01T00:00:00Z"},
		 "content":[{"type":"thinking","thinking":"t"},{"type":"text","text":"x"},{"type":"tool_use","id":"t1","name":"bash","input":{}}]},
		{"role":"user","messageId":2,"content":[{"type":"tool_result","toolUseID":"t1","run":{"status":"done","result":"ok"}}]}]}`)...)

	if len(out) < 20 {
		t.Fatalf("only %d sample events; the mappers stopped matching their own fixtures", len(out))
	}
	return out
}

func decode(t *testing.T, raw string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatalf("fixture is not JSON: %v", err)
	}
	return m
}

func types(ev []Event) string {
	var s []string
	for _, e := range ev {
		s = append(s, e.Type)
	}
	return strings.Join(s, "+")
}

func toJSON(v any) string { b, _ := json.Marshal(v); return string(b) }

// Every harness spells its token usage differently and `agentd show` reads one
// flat number, so without a translation the read surface prints "0 tokens" for
// every foreign run -- and a zero that means "unmeasured" is indistinguishable
// from a run that really used none. Cost and routing are the two questions the
// corpus exists to answer; both are computed on this number.
func TestTokenCountsSpeakEveryHarnessesUsageDialect(t *testing.T) {
	for _, tc := range []struct {
		harness                   string
		usage                     string
		prompt, completion, total int
	}{
		// Claude Code and amp report no total at all -- it has to be summed,
		// and the cache halves are real tokens that were really processed.
		{"claude-code", `{"input_tokens":10,"output_tokens":152,
			"cache_creation_input_tokens":30552,"cache_read_input_tokens":100}`, 30662, 152, 30814},
		// amp's own totalInputTokens is the sum of the three, which is the
		// harness itself saying the cache counts are additive here. If a future
		// edit folds them in the codex way, this prompt drops to 9.
		{"amp", `{"inputTokens":9,"outputTokens":303,"cacheCreationInputTokens":17110,
			"cacheReadInputTokens":0,"totalInputTokens":17119}`, 17119, 303, 17422},
		// A real codex row. Its cached_input_tokens is a SUBSET of input_tokens
		// and its reasoning_output_tokens a subset of output_tokens, which is
		// why neither is added: prompt+completion must land exactly on codex's
		// own total_tokens. Adding the cache back gives 12 622 688.
		{"codex", `{"input_tokens":6506336,"output_tokens":8623,"reasoning_output_tokens":1638,
			"cached_input_tokens":6116352,"cache_write_input_tokens":0,
			"total_tokens":6514959}`, 6506336, 8623, 6514959},
		// A real opencode row: cache is nested, and reasoning is its own bucket
		// (885 of 53 966 rows report more reasoning than output). An 8-token
		// prompt beside a 132 809-token cache read is the whole point -- read
		// only the flat "input" and this run looks 16 000x cheaper than it was.
		{"opencode", `{"input":8,"output":135,"reasoning":34,
			"cache":{"read":132809,"write":0}}`, 132817, 169, 132986},
		{"none", `{"model":"m"}`, 0, 0, 0},
	} {
		p, c, tot := tokenCounts(decode(t, tc.usage))
		if p != tc.prompt || c != tc.completion || tot != tc.total {
			t.Errorf("%s: got prompt=%d completion=%d total=%d, want %d/%d/%d",
				tc.harness, p, c, tot, tc.prompt, tc.completion, tc.total)
		}
	}

	// withTokens must leave a payload alone when there is nothing to report,
	// rather than stamping a zero the stats would then sum as measured.
	if p := withTokens(map[string]any{"model": "m"}, map[string]any{}); len(p) != 1 {
		t.Errorf("withTokens invented %v from an empty usage", p)
	}
}

// codex reports its usage as a running session counter, re-emitted on 30% of
// every rollout's rows, and GetRunStats sums whatever the turn rows carry. Both
// obvious readings are wrong by two orders of magnitude in opposite directions:
// stamping the counter bills an n-turn session ~n times (measured: 67 billion
// tokens across 729 runs), and keeping only the last per-call usage before a
// turn ends reads 10 rows of 1 205 (measured: 234 million against a true 17.2
// billion). Only the counter's increment is both summable and complete.
func TestCodexTurnCostsAreCounterIncrements(t *testing.T) {
	var session, billed map[string]any
	names := map[string]string{}
	// A rollout as codex really writes one: many token_count rows per turn,
	// the same reading repeated while a stream updates, and total_token_usage
	// carrying turn 1's cost forward into turn 2's row.
	rows := []string{
		`{"type":"event_msg","payload":{"type":"token_count","info":{
			"total_token_usage":{"input_tokens":400,"output_tokens":20,"total_tokens":420}}}}`,
		`{"type":"event_msg","payload":{"type":"token_count","info":{
			"total_token_usage":{"input_tokens":1000,"output_tokens":50,"total_tokens":1050}}}}`,
		// Re-emitted unchanged, as codex does. Summing per-call usages here is
		// what overcounts the real corpus by 7%.
		`{"type":"event_msg","payload":{"type":"token_count","info":{
			"total_token_usage":{"input_tokens":1000,"output_tokens":50,"total_tokens":1050}}}}`,
		`{"type":"event_msg","payload":{"type":"task_complete","turn_id":"t1"}}`,
		`{"type":"event_msg","payload":{"type":"token_count","info":{
			"total_token_usage":{"input_tokens":3000,"output_tokens":120,"total_tokens":3120}}}}`,
		// A turn that died still burned what it read, so it is billed too.
		`{"type":"event_msg","payload":{"type":"turn_aborted","reason":"interrupted"}}`,
		// Codex restarts its count after a context compaction. The mark must be
		// dropped, not subtracted, or this turn bills -2 620.
		`{"type":"event_msg","payload":{"type":"token_count","info":{
			"total_token_usage":{"input_tokens":480,"output_tokens":20,"total_tokens":500}}}}`,
		`{"type":"event_msg","payload":{"type":"task_complete","turn_id":"t3"}}`,
	}
	var billedPerTurn []int
	for _, raw := range rows {
		e, ok := codexEvent(decode(t, raw), 1, names, &session, &billed)
		if !ok {
			continue
		}
		n, _ := e.Payload["total_tokens"].(int)
		billedPerTurn = append(billedPerTurn, n)
		// The counter is not derivable from the increments once a session is
		// killed mid-turn, so it rides along -- under a name nobody would sum.
		if _, carried := e.Payload["session_tokens_to_date"].(map[string]any); !carried {
			t.Errorf("turn %d dropped codex's running session total", len(billedPerTurn))
		}
	}
	// 1050 (turn 1) + 2070 (the increment, not the 3120 counter) + 500 (whole,
	// because the counter reset). Summed: 3620, which is what the last counter
	// reading before each turn end says was spent.
	want := []int{1050, 2070, 500}
	if fmt.Sprint(billedPerTurn) != fmt.Sprint(want) {
		t.Errorf("billed per turn = %v, want %v", billedPerTurn, want)
	}
}

// A harvested run must never be left claiming to be running.
//
// Append (runlog_sqlite.go) writes runs.ended_at and clears status='running'
// only when it sees RUN_COMPLETED/FAILED/CANCELLED. A session transcript has no
// such record -- it just stops -- so five of the six harvesters closed nothing,
// and the live corpus reported 2 939 of 3 004 runs still RUNNING with no
// duration on any of them. The lie is silent: every query still returns rows,
// they are just about a fleet of agents that finished months ago.
//
// This guards the shape, not the count: the close is synthetic, so it must be
// dated to the transcript's own last event rather than to import time, and it
// must never overwrite an outcome the source actually stated.
func TestAHarvestedRunAlwaysSaysItEnded(t *testing.T) {
	open := []Event{
		{Type: "RUN_STARTED", TS: 1000},
		{Type: "TOOL_CALL_COMPLETED", TS: 5000},
	}
	got := closeHarvested(open)
	if len(got) != 3 || got[2].Type != "RUN_COMPLETED" {
		t.Fatalf("a transcript with no outcome produced %s, want a trailing RUN_COMPLETED", types(got))
	}
	if got[2].TS != 5000 {
		t.Errorf("the close is dated %d, want the last event's 5000: a run imported today "+
			"must not be backdated to today", got[2].TS)
	}

	// The source's own outcome wins. Inventing "completed" over a stated
	// failure is the one way this helper could corrupt a grade.
	for _, stated := range []string{"RUN_FAILED", "RUN_CANCELLED", "RUN_COMPLETED"} {
		src := []Event{{Type: "RUN_STARTED", TS: 1}, {Type: stated, TS: 2}}
		if got := closeHarvested(src); len(got) != 2 {
			t.Errorf("a transcript that already ended in %s got a second outcome: %s", stated, types(got))
		}
	}

	// Re-importing the same transcript must not mint a second close.
	if a, b := closeHarvested(open), closeHarvested(open); a[2].DedupeKey != b[2].DedupeKey {
		t.Errorf("the close is not idempotent: %q vs %q", a[2].DedupeKey, b[2].DedupeKey)
	}

	// Every harvester's own mapper output is subject to the same rule.
	if got := closeHarvested(allSampleEvents(t)); !terminal(got[len(got)-1].Type) {
		t.Errorf("real mapper output still ends open, on %s", got[len(got)-1].Type)
	}
}
