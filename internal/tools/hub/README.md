# agentd hub — research & search tools for agents

`internal/tools/hub` exposes four systems to agentd agents as `core.Tool`s —
each exposed the way its nature dictates:

| Tool | Backend | What it gives the agent |
|---|---|---|
| `duma_discover` | DUMA research service (`duma serve`, :8910) | 18-source scholarly/model/news/dataset discovery (arXiv, OpenAlex, Crossref, Europe PMC, PubMed, HF Hub, GitHub, Zenodo, GDELT, HN, …) — candidates, never evidence |
| `duma_research` / `duma_research_status` | DUMA kernel (background run) | full verified research: brief → deliberate loop → claim/evidence report with receipts; poll by task id |
| `corpus_search` | Mini-Exa corpus engine (:8099) | chunk retrieval over the local corpus |
| `deepdata_search` | DeepData vector server (base configurable, default :18082 canary) | vector search; surfaces the server's own errors when down/schema differs — never guessed results |
| `dsh_agent` | DeepSeek Harness headless profile (`dsh --profile headless`) | one full harness agent session: multi-provider model routing (llm-deepseek / llm-pi-ai catalog), subagents, tools |

## Wiring into an agent

```go
import (
    "github.com/phenomenon0/agentd/internal/core"
    "github.com/phenomenon0/agentd/internal/tools/hub"
)

r := core.NewRegistry(hub.Tools()...) // add alongside builtins
```

`hub.JSONDefs()` returns OpenAI-style function defs so non-agentd runtimes
(hermes / HAL-class agents) can expose the same six tools over their own
JSON-tool protocol.

## Services to have running

- DUMA: `.venv/bin/python -m duma.cli serve` (default http://127.0.0.1:8910;
  `DUMA_SERVE_PORT` to move). Health: `GET /health`.
- Mini-Exa: the :8099 engine (already used by DUMA's corpus adapter).
- DeepData: start the canary (default http://127.0.0.1:18082), else
  `deepdata_search` reports the connection error verbatim.
- DSH: the `dsh` CLI must be on PATH (`dsh --profile headless "<task>"`).
  Provider catalog is declared in `~/.dsh/settings.yaml` (`llm-pi-ai`) and
  keys in `~/.dsh/.credentials.yaml` / `~/.config/panel/keys.env`.

## Policy notes

- Searches are `RiskNetwork` + idempotent (safe to re-run after an
  interrupt). `dsh_agent` is `RiskHigh` + non-idempotent (whole agent run).
- DUMA invariants hold across the boundary: `/search` returns candidates;
  only `/research` output may ground claims, and it ships claim→evidence
  receipts with the report.
