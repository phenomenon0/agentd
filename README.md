# agentd

agentd runs tool-using LLM agents on your own machines: every step journaled to
SQLite, resumable after a crash, approvals that survive restarts. It also holds
the tape for agents it does not run — see "The tape" below.

Status: `agentd status`. Milestones: `git log --oneline`.

    go build ./cmd/agentd && ./agentd

Provenance: `ORIGIN.md`. Where this sits next to fabric, and who owns which
half: `../fabric/NORTHSTAR.md`.

## The tape

agentd records runs other harnesses drive, so one task can be compared across
them. It does not govern those harnesses — it holds their record.

    agentd tape claude-hook   # one Claude Code hook delivery on stdin
    agentd tape hermes        # import ~/.hermes/state.db (idempotent)
    agentd tape mcp           # serve the corpus over MCP on stdio

Every comparison is `GROUP BY (task_id, harness)`. `task_id` is computed by the
caller and stored opaquely; agentd never learns how the fingerprint is made.

Apache-2.0.
