# agentd

agentd runs tool-using LLM agents on your own machines: every step journaled to
SQLite, resumable after a crash, approvals that survive restarts, parallel child
runs across your GPUs.

Status: pre-alpha (M0 — builds, journal invariants tested). See `ORIGIN.md`.

    go build ./cmd/agentd && ./agentd

Apache-2.0.
