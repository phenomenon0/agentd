# agentd

agentd runs tool-using LLM agents on your own machines: every step journaled to
SQLite, resumable after a crash, approvals that survive restarts, parallel child
runs across your GPUs.

Status: pre-alpha (M2 — drop-in behind control-deck via `AGENT_TS_URL=http://localhost:4244`: `POST /runs` echoes the deck's `run_id`, `GET /runs/{id}/events` streams the deck's AG-UI subset and ends with `event: done`, `POST /runs/{id}/cancel` yields exactly one `RunError{aborted}`, bridge tools are discovered from the deck's `GET /api/tools/catalog`; verified live on llama-swap `qwen3.5-9b` and LM Studio `google/gemma-4-e4b`. M1: `agentd run|resume|runs|serve`, LLM and tool calls journaled per step, `kill -9` mid-run → `agentd resume` replays without re-calling the model or re-running tools, interrupted non-idempotent tools park in `needs_review` until `POST /runs/{id}/resume?interrupted=fail`. Approvals are still in-memory until M3.) See `ORIGIN.md`.

    go build ./cmd/agentd && ./agentd

Apache-2.0.
