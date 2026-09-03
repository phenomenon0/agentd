package tape

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"
)

// Options bounds an import. Since is the floor on a session's start time; the
// zero value takes everything.
type Options struct {
	Since    time.Time
	Limit    int // max sessions, 0 = all
	Progress io.Writer
}

// Ceilings. The server caps a foreign batch at 4 MiB and 500 events
// (maxForeignBatchBytes / maxForeignBatchEvents), and those are trust-boundary
// caps, not tuning -- so an importer that ignores them does not get a friendly
// error, it gets a run that stops halfway through with the first megabyte of a
// shell transcript already committed. Everything below stays under them with
// room for the JSON envelope.
const (
	maxEventBytes = 256 << 10 // one row; a 40 MB `find /` output is not corpus
	maxBatchBytes = 3 << 20   // one POST body, under the server's 4 MiB
	maxLineBytes  = 32 << 20  // one source line; codex embeds whole file contents
)

// scanJSONL walks a JSONL stream, handing each line to fn with its 1-based
// number. Blank lines and unparseable lines are skipped rather than fatal: a
// session log is written by a live process and its last line is routinely a
// half-flushed record, which must not cost the other 200 000 lines.
func scanJSONL(r io.Reader, fn func(n int, raw []byte)) (skipped int, err error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 256<<10), maxLineBytes)
	n := 0
	for sc.Scan() {
		n++
		line := sc.Bytes()
		if len(line) == 0 || !json.Valid(line) {
			if len(line) > 0 {
				skipped++
			}
			continue
		}
		fn(n, line)
	}
	// A line past maxLineBytes ends the scan, so the count is reported rather
	// than swallowed -- a truncated import that says "done" is the one failure
	// mode a corpus cannot detect later.
	return skipped, sc.Err()
}

// postAll sends one run's events, chunked by both count and bytes, shrinking
// any single event that would not fit on its own.
func postAll(ctx context.Context, baseURL, runID, harness string, events []Event) (appended, dupes int, err error) {
	batch := make([]Event, 0, MaxEvents)
	size := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		res, err := Post(ctx, baseURL, Batch{RunID: runID, Harness: harness, TaskID: TaskID(), Events: batch})
		if err != nil {
			return err
		}
		appended += res.Appended
		dupes += res.Duplicates
		batch, size = batch[:0], 0
		return nil
	}
	for _, e := range events {
		b, err := json.Marshal(e)
		if err != nil {
			continue
		}
		if len(b) > maxEventBytes {
			shrink(e.Payload, maxEventBytes)
			b, _ = json.Marshal(e)
		}
		if len(batch) == MaxEvents || size+len(b) > maxBatchBytes {
			if err := flush(); err != nil {
				return appended, dupes, err
			}
		}
		batch = append(batch, e)
		size += len(b)
	}
	return appended, dupes, flush()
}

// shrink cuts a payload down to budget by trimming its longest string value
// first, and says in the row how much it took. Trimming the long string beats
// replacing the payload with a preview: the fields that make a tool row
// queryable -- tool_call_id, tool_name -- are short, and keeping them is the
// difference between a truncated result and an orphaned one.
func shrink(p map[string]any, budget int) {
	for {
		b, err := json.Marshal(p)
		if err != nil || len(b) <= budget {
			return
		}
		key, n := "", 0
		for k, v := range p {
			if s, ok := v.(string); ok && len(s) > n {
				key, n = k, len(s)
			}
		}
		if key == "" || n < 512 {
			// The bulk is structure, not text: nothing left to trim without
			// guessing, so drop it and record that a row was dropped rather
			// than posting something that will be rejected at the door.
			for k := range p {
				delete(p, k)
			}
			p["tape_dropped_bytes"] = len(b)
			return
		}
		cut := max(n-(len(b)-budget)-128, 512)
		if cut >= n {
			cut = n / 2
		}
		p[key] = p[key].(string)[:cut] + fmt.Sprintf("\n… [tape truncated %d bytes]", n-cut)
	}
}

// str reads a string out of a decoded JSON map, returning "" for a missing or
// wrongly-typed key. Every field in a foreign session log is optional in
// practice -- formats drift across the versions sitting on one disk.
func str(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

func obj(m map[string]any, key string) map[string]any {
	o, _ := m[key].(map[string]any)
	return o
}

func arr(m map[string]any, key string) []any {
	a, _ := m[key].([]any)
	return a
}

// textOf flattens the {type, text} content arrays both DSH and Codex use for
// message bodies, joining the parts of one kind. kinds is matched against the
// part's "type"; empty matches every part that carries text.
func textOf(parts []any, kinds ...string) string {
	out := ""
	for _, p := range parts {
		m, ok := p.(map[string]any)
		if !ok {
			continue
		}
		t := str(m, "type")
		if len(kinds) > 0 {
			match := false
			for _, k := range kinds {
				match = match || k == t
			}
			if !match {
				continue
			}
		}
		if s := str(m, "text"); s != "" {
			if out != "" {
				out += "\n"
			}
			out += s
		}
	}
	return out
}

// tokenCounts pulls the flat prompt/completion/total the journal's stats read
// (RunEventPayload.PromptTokens and friends) out of whichever usage shape a
// harness happens to write. Four sources, four vocabularies, one number people
// ask for -- and without this `agentd show` prints "0 tokens" for every foreign
// run, which reads as "this run used none" rather than "nobody measured".
//
// The trap is that "input tokens" means two different things, so the key names
// are split rather than merged into one lookup:
//
//   - Anthropic-shaped (Claude Code, amp) reports cache counts BESIDE the input
//     count, so they must be added. amp proves it in its own document:
//     totalInputTokens == inputTokens + cacheCreationInputTokens +
//     cacheReadInputTokens.
//   - codex reports them INSIDE it. Measured on the harvested corpus: a row
//     with input_tokens 6 506 336 of which cached_input_tokens 6 116 352, and
//     codex's own total_tokens is exactly input+output. Adding the cache again
//     would double a 6 M prompt. Same for reasoning_output_tokens, which is
//     already inside output_tokens -- so neither codex key is read here.
//   - opencode nests its cache one level down (cache.read / cache.write) and
//     keeps reasoning OUT of output: 885 of its 53 966 step rows report more
//     reasoning than output, which is impossible if reasoning were a subset.
//
// Cache tokens count toward prompt where they are additive: they are tokens the
// model actually processed and the operator actually paid for, only at a
// different rate. The nested usage object is kept beside these, because the
// rate split is exactly what a cost model needs and no flat field can hold it.
func tokenCounts(usage map[string]any) (prompt, completion, total int) {
	n := func(m map[string]any, keys ...string) int {
		for _, k := range keys {
			if f, ok := m[k].(float64); ok {
				return int(f)
			}
		}
		return 0
	}
	cache := obj(usage, "cache")
	prompt = n(usage, "input_tokens", "inputTokens", "input") +
		n(usage, "cache_creation_input_tokens", "cacheCreationInputTokens") +
		n(usage, "cache_read_input_tokens", "cacheReadInputTokens") +
		n(cache, "write") + n(cache, "read")
	completion = n(usage, "output_tokens", "outputTokens", "output") +
		n(usage, "reasoning")
	// A reported total wins over a sum: the harness knows what it billed.
	total = n(usage, "total_tokens", "total")
	if total == 0 {
		total = prompt + completion
	}
	return prompt, completion, total
}

// withTokens attaches the flat counts to a payload that already carries a
// nested usage object, and is a no-op when the harness reported nothing.
func withTokens(p map[string]any, usage map[string]any) map[string]any {
	prompt, completion, total := tokenCounts(usage)
	if total == 0 {
		return p
	}
	p["prompt_tokens"], p["completion_tokens"], p["total_tokens"] = prompt, completion, total
	return p
}
