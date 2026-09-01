# agentd

agentd runs tool-using LLM agents on your own machines: every step journaled to
SQLite, resumable after a crash, approvals that survive restarts, parallel child
runs across your GPUs.

Status: pre-alpha (M1 — `agentd run|resume|runs|serve`; LLM calls and tool calls journaled per step; `kill -9` mid-run → `agentd resume` replays from the journal without re-calling the model or re-running tools; interrupted non-idempotent tools park the run in `needs_review` until `POST /runs/{id}/resume?interrupted=fail`). See `ORIGIN.md`.

    go build ./cmd/agentd && ./agentd

Apache-2.0.
