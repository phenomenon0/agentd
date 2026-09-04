package facade

import (
	"context"
	"time"

	"github.com/phenomenon0/agentd/internal/tape"
)

// ---- the foreign-tape wire ------------------------------------------------
//
// Six harnesses already post their record here (claude-code, codex, amp, dsh,
// opencode, hermes), but every one of them is a subprocess inside this module,
// so they reach internal/tape directly. fabric cannot: it is a different
// module, and Go's internal rule stops at the module boundary.
//
// Without these aliases fabric's forwarder has to hand-roll the same five JSON
// fields against the same endpoint, which is a second implementation of a wire
// that only one side can see change. Re-exporting costs one file and makes the
// ceiling shared: when MaxEvents moves, both halves move with it.
//
// What is deliberately NOT here: tape.TaskID. It reads AGENTD_TASK_ID, which
// is the ambient-capture convention for harnesses that have no identity scheme
// of their own. fabric has one -- identity.ValueHash over the canonicalised
// run claim -- and passes that as Batch.TaskID. agentd stores whatever string
// arrives and never learns how it was made, which is exactly what keeps this
// repo free of a fabric import (see boundary_test.go, and the migration note
// at internal/core/runlog_sqlite.go).

type (
	Event  = tape.Event
	Batch  = tape.Batch
	Result = tape.Result
)

// MaxEvents is the server's per-request ceiling. A caller with more must chunk;
// PostEvents will not chunk for it, because a caller that silently splits a
// batch also silently reorders it on retry.
const MaxEvents = tape.MaxEvents

// PostTimeout bounds one batch. The harvester runs beside the daemon it posts
// to and can afford to block; a forwarder tailing a live event store cannot --
// an agentd that accepts the connection and then stalls would wedge the tail
// forever, and the events it is holding are the ones nobody else has.
const PostTimeout = 30 * time.Second

// BaseURL is where the local agentd listens: AGENTD_URL, else AGENTGO_PORT,
// else the default port.
func BaseURL() string { return tape.BaseURL() }

// PostEvents sends one run's batch to POST /runs/{id}/events.
//
// Duplicates come back counted, not as an error: re-delivering a batch after a
// restart is the intended way to use this, and the dedupe keys the caller
// already sets are what make it free. Empty batches are a no-op success.
//
// The deadline is applied here rather than in internal/tape because the
// harvester's behaviour is pinned by its own tests; a ctx that already carries
// a shorter deadline keeps it.
func PostEvents(ctx context.Context, baseURL string, b Batch) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, PostTimeout)
	defer cancel()
	return tape.Post(ctx, baseURL, b)
}
