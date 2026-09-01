# Origin

agentd's runtime tier was extracted from `phenomenon0/Agent-GO` (AgentScope-Go) at
commit `c487bde3f` (2026-04-02). Files were copied, not history-filtered; for
per-file provenance run e.g.

    git -C Agent-GO log --follow -- core/agent_loop.go

| agentd | origin |
|---|---|
| `internal/core/{agent_loop,recovery,runlog,runlog_sqlite,snapshot,mode,workspace,schema,dag,llm_client,approval_broker,tools_workspace,tools_web}.go` | `core/` (same names) |
| `internal/tools/ns_linux.go` | `tools/codeexec_namespace_linux.go` |
| `internal/server/server.go` | `cmd/agentgo-server/main.go` |

Changed on extraction: journal seq is assigned in SQL and `dedupe_key` is a
first-class event field enforced by a UNIQUE index (the origin's dedupe path was
dead code); tools moved from a `switch` to a registry (`internal/core/tool.go`,
`internal/tools/builtin.go`); the AgentScope actor/scheduler world, cluster,
orchestrate, transport and web-search/memory tools were not carried over.
