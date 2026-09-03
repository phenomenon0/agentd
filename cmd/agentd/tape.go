package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/phenomenon0/agentd/internal/server"
	"github.com/phenomenon0/agentd/internal/tape"
)

// `agentd tape` carries another harness's record into the journal. It runs
// before the store is opened, because none of it touches the store: every
// adapter POSTs to a running agentd over HTTP, which is the same door any
// other machine would come through and therefore the one worth testing.

const tapeUsage = `usage: agentd tape <adapter>

  claude-hook              read one Claude Code hook delivery on stdin and post it
  hermes [flags]           import ~/.hermes/state.db
  dsh [flags]              import ~/.dsh/sessions   (DeepSeek Harness; needs zstd)
  codex [flags]            import ~/.codex/sessions
  opencode [flags]         import ~/.local/share/opencode/opencode.db
  claude [flags]           import ~/.claude/projects   (Claude Code transcripts)
  amp [flags]              import ~/.local/share/amp/threads
  harvest [flags]          run every importer above, continuing past failures
  mcp                      serve the corpus over MCP on stdio (any MCP client)

  every importer is idempotent -- re-running reports duplicates, not doubles.
  flags: --db=PATH / --root=PATH (source location, defaults above)
         --since=DUR   only sessions touched within DUR (e.g. 168h)
         --limit=N     at most N sessions (newest first, except hermes)
  a source that is not installed is reported and skipped, not a failure.

env: AGENTD_URL (default http://localhost:4245), AGENTD_TOKEN,
     AGENTD_TASK_ID (the grading key; unset = captured but ungraded)

The corpus is just another agentd store, so keep it out of the operational one:

    AGENTGO_DB=~/.agentd/corpus.db AGENTGO_PORT=4246 agentd serve &
    AGENTD_URL=http://localhost:4246 agentd tape harvest`

func runTape(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%s", tapeUsage)
	}
	// Six hours bounds a hung POST without bounding the work: a full harvest
	// reads every session store on the machine -- several gigabytes across six
	// formats -- and a timeout that fires mid-import leaves a corpus that looks
	// complete and is not.
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Hour)
	defer cancel()

	switch args[0] {
	case "claude-hook":
		return claudeHook(ctx, os.Stdin, os.Stdout)
	case "harvest":
		return harvest(ctx, args[1:])
	case "mcp":
		return tape.ServeMCP(context.Background(), tape.BaseURL(), os.Stdin, os.Stdout)
	}
	if _, ok := importers[args[0]]; ok {
		return importSource(ctx, args[0], args[1:])
	}
	return fmt.Errorf("unknown adapter %q\n\n%s", args[0], tapeUsage)
}

// claudeHook is wired into Claude Code's PreToolUse/PostToolUse/Stop hooks. It
// is fail-silent on purpose, the same discipline the existing hooks in
// ~/.claude/hooks use: a recorder that can break the thing it records is worse
// than no recorder. Every failure path here still exits 0 with empty JSON, so
// a stopped agentd, a bad token or a schema change costs a lost row and never
// a blocked tool call.
func claudeHook(ctx context.Context, in io.Reader, out io.Writer) error {
	defer fmt.Fprintln(out, "{}")

	// Fail-silent must not mean undiagnosable. A recorder that drops a row and
	// says nothing is indistinguishable from one that was never wired up, so
	// AGENTD_TAPE_DEBUG=1 sends the reason to stderr -- which Claude Code shows
	// in the hook's own output and never confuses with the tool's result.
	debug := os.Getenv("AGENTD_TAPE_DEBUG") != ""
	note := func(format string, a ...any) {
		if debug {
			fmt.Fprintf(os.Stderr, "tape: "+format+"\n", a...)
		}
	}

	batch, err := tape.ClaudeHook(in)
	if err != nil {
		note("map: %v", err)
		return nil
	}
	if len(batch.Events) == 0 {
		note("no journal event for this hook")
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	res, err := tape.Post(ctx, tape.BaseURL(), batch) // best effort, by design
	if err != nil {
		note("post to %s: %v", tape.BaseURL(), err)
		return nil
	}
	note("%s appended=%d duplicates=%d", batch.Events[0].Type, res.Appended, res.Duplicates)
	return nil
}

// importers is every session store agentd knows how to read off this machine,
// with where each one lives. They share a signature because they share a job:
// point at a source, post what is there, report what was already present. A
// new harness is one entry plus one file in internal/tape.
var importers = map[string]struct {
	defaultPath func(home string) string
	run         func(context.Context, string, string, tape.Options) (int, int, int, error)
}{
	"hermes":   {func(h string) string { return filepath.Join(h, ".hermes", "state.db") }, tape.ImportHermes},
	"dsh":      {func(h string) string { return filepath.Join(h, ".dsh", "sessions") }, tape.ImportDSH},
	"codex":    {func(h string) string { return filepath.Join(h, ".codex", "sessions") }, tape.ImportCodex},
	"opencode": {func(h string) string { return filepath.Join(h, ".local", "share", "opencode", "opencode.db") }, tape.ImportOpenCode},
	"claude":   {func(h string) string { return filepath.Join(h, ".claude", "projects") }, tape.ImportClaudeTranscripts},
	"amp":      {func(h string) string { return filepath.Join(h, ".local", "share", "amp", "threads") }, tape.ImportAmp},
}

// harvestOrder fixes the order `harvest` runs in, because a map does not have
// one and a run whose output reorders itself is a run nobody can diff.
var harvestOrder = []string{"hermes", "dsh", "codex", "opencode", "claude", "amp"}

func importSource(ctx context.Context, source string, args []string) error {
	home, _ := os.UserHomeDir()
	imp := importers[source]
	opt := tape.Options{Progress: os.Stdout}
	path, err := parseTapeFlags(args, imp.defaultPath(home), &opt)
	if err != nil {
		return err
	}
	// A source that is not installed is the normal case on any given machine,
	// and it is not a failure -- say so and return, so `harvest` does not count
	// an absent harness against itself.
	if _, err := os.Stat(path); err != nil {
		fmt.Printf("%s: not present at %s\n", source, path)
		return nil
	}

	start := time.Now()
	sessions, appended, dupes, err := imp.run(ctx, path, tape.BaseURL(), opt)
	fmt.Printf("\n%s: %d sessions, %d events appended, %d already present (%s)\n",
		source, sessions, appended, dupes, time.Since(start).Round(time.Millisecond))
	return err
}

// harvest imports every source on this machine. It reports each failure and
// keeps going: the sources are independent, and one broken harness must not
// cost the corpus the three that are fine.
func harvest(ctx context.Context, args []string) error {
	failed := 0
	for _, source := range harvestOrder {
		if err := importSource(ctx, source, args); err != nil {
			failed++
			fmt.Printf("%s: FAILED: %v\n", source, err)
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d sources failed (see above)", failed, len(harvestOrder))
	}
	return nil
}

// parseTapeFlags reads the flags every importer shares, returning the resolved
// source path. --db is accepted alongside --root because hermes named it that
// first and muscle memory is a real interface.
func parseTapeFlags(args []string, path string, opt *tape.Options) (string, error) {
	for _, a := range args {
		k, v, _ := strings.Cut(a, "=")
		var err error
		switch k {
		case "--root", "--db":
			path = v
		case "--limit":
			opt.Limit, err = strconv.Atoi(v)
		case "--since":
			var d time.Duration
			if d, err = time.ParseDuration(v); err == nil {
				opt.Since = time.Now().Add(-d)
			}
		default:
			return "", fmt.Errorf("unknown flag %q\n\n%s", a, tapeUsage)
		}
		if err != nil {
			return "", fmt.Errorf("%s: %w", a, err)
		}
	}
	return path, nil
}

// printStatus answers, in one command, the questions README.md used to assert
// in prose -- which is why the prose could go stale and this cannot. Every line
// is read from the running configuration, so a wrong line here is a wrong
// build, not a stale sentence.
func printStatus(config server.ServerConfig, out io.Writer) {
	fmt.Fprintf(out, "agentd %s\n", server.Version)
	fmt.Fprintf(out, "  store      %s\n", config.DBPath)
	fmt.Fprintf(out, "  listen     http://localhost:%d\n", config.Port)
	fmt.Fprintf(out, "  workspace  %s\n", config.WorkspaceRoot)
	fmt.Fprintf(out, "  mode       %s\n", config.DefaultMode)
	fmt.Fprintf(out, "  wrap key   %s\n", yesNo(len(config.WrapKey) > 0, "mounted", "absent (vault disabled)"))
	fmt.Fprintf(out, "  auth       %s\n", yesNo(config.Token != "", "AGENTD_TOKEN set", "open (local default)"))
	fmt.Fprintf(out, "  egress     %s\n", strings.Join(orNone(config.EgressAllow), " "))
}

func yesNo(b bool, y, n string) string {
	if b {
		return y
	}
	return n
}

func orNone(s []string) []string {
	if len(s) == 0 {
		return []string{"(none allowed)"}
	}
	return s
}
