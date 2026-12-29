# langalpha

An AI research agent and the product around it. One agent runs on a full computer (a Daytona, E2B or Docker sandbox, or the user's own machine over SSH) in one of two roles per turn:

- **Analyst** (default): works inside a workspace and keeps its deliverables there.
- **Chief of Staff**: work in no particular workspace. Runs in the user's `Home` folder, answers from the workspaces and their threads, and hands new work to a workspace's analyst.

The code is one base in three layers: the **harness** (the agent), the **server** (the product around it), and **packs** (product areas; finance is the first). `CLAUDE.md` imports this file; edit here.

## Commands

```bash
make up                               # full stack (postgres, redis, backend, frontend); creates .env if missing
make config                           # optional setup wizard; the app has a setup step of its own
make help                             # every target
make lint                             # Ruff (backend) + ESLint (frontend)

uv run python server.py --reload      # backend only, port 8000 (needs DB + Redis)
cd web && pnpm dev                    # frontend, port 5173

make check                            # the unit tests your change can affect, backend and web
make check-backend                    # one side of it; also make check-web
make check TESTS="tests/unit/x web/src/y.test.tsx"   # just these files or folders, while you work
make check-all                        # every backend and web unit test
LANGALPHA_TEST_PACKS= make check-all               # the same suite with no pack; CI runs it on main and on PRs that touch packs
uv run pytest -m integration          # real APIs: DB + Redis + API keys
uv run pytest -m regression           # live market data: a running server + live providers
cd web && pnpm test                   # Vitest; pnpm test:e2e = Playwright; pnpm typecheck = tsc -b
make test-chartkit                    # libs/chartkit runs in its own environment
```

**Checking a change.** `make check` is the default before you hand a change over. It finds the tests the change can affect, including ones you may not think of, picks the workers, and runs each failure again on its own. What else to run, and when, is your call:

- While you work, run what answers your question. `pytest` or `vitest` directly suits a test or two, `-k` or a debugger. For a folder or more use `TESTS=`: plain `pytest` runs on one process, and neither knows what other worktrees are running.
- A small run starts at once. A larger one waits up to two minutes for another suite on this machine, then starts beside it. It uses eight workers, or four when it has company or the machine is busy. `CHECK_WAIT=0` skips the wait and `CHECK_WORKERS=8` sets the workers.
- Most runs take one to five minutes, `make check-all` seven to fifteen. With no test map to start from, the first run in a worktree is the whole backend suite, and it saves its map only when it finishes. Run it in the background if your tool stops a call sooner. Failures are printed as soon as they are known.
- It exits non-zero unless every test passed (a pipe through `tail` hides that). The full output and the backend tests it ran (`backend-tests.txt`) are in `.check/`. A test that runs for five minutes is stopped and named as a failure.
- "Fails on its own" is a real failure, though it may be on `origin/main` too, or a missed time limit on an overloaded machine; the report says when it was. "Fails only among other tests" passed when run alone: name it in your report, since another run of the suite tells you nothing new.
- A pass covers the tests it picked. The choice can miss code that only runs in a subprocess or that is found by name, as a pack is. The no-pack suite, integration and e2e are not part of it. CI runs those and every unit test on the PR; for a change no CI will run on, `make check-all` is the safer check.

## The three layers

- **Harness** (`src/harness/`, with `src/llms/`, `src/config/`, `src/utils/`, `src/observability/`): the agent itself, built with `create_agent()` from `langchain.agents` and a middleware stack, not a hand-written `StateGraph`. It imports nothing from the server, the tools, the packs or the data clients. What it needs of them comes in through an agent part (`agent/parts.py`), the host (`agent/host.py`), or its caller. `tests/unit/test_layer_boundaries.py` checks every import, and `tests/unit/test_harness_alone.py` runs a turn with those packages refused. Other layers import its `PUBLIC_MODULES` (`src/harness/__init__.py`); their deeper imports are counted per area and can only fall (`HARNESS_INTERNAL_IMPORTS`). `ptc_agent` is an alias for one release; nothing under `src/` may import it.
- **Server** (`src/server/`): the FastAPI app. Its own domains are built-in parts (`src/server/builtin/`). It installs every part and itself as host in one call where a process starts (`install_agent_runtime`, `src/server/agent_runtime/`), and per turn reads what only it holds (computers, workspace, vault) and hands it to the harness (`src/server/services/agent_build.py`).
- **Packs** (`src/packs/<name>/pack.py`, `web/src/packs/<name>/`): what one product area adds: routes, tools, subagents, skills, prompt slots, wakeup kinds, migrations and its side of the app. `packs` in `config.yaml` picks the ones that run (finance when the key is absent; an empty list runs none), `VITE_PACKS` the web's. A sample pack is in `examples/packs/`. Before you review or ship a diff that touches a pack (`src/packs/`, `examples/packs/`, `web/src/packs/`), the contract a pack relies on (`src/harness/agent/parts.py`, `src/harness/agent/host.py`, `src/server/pack_api/`, `src/server/contracts/pack_schema.py`, a web slot's type), a pack's migration chain or a test that holds the boundary, or that adds a product area's name to a base file, read `src/packs/REVIEW.md`.

## Map

| Path | What | Read before changing it |
|---|---|---|
| `src/server/` | Routers, handlers, services, raw-SQL database layer | `src/server/AGENTS.md` |
| `src/harness/` | Agent assembly, middleware, subagents, prompts, sandbox and MCP | `src/harness/AGENTS.md`; `src/harness/agent/prompts/templates/AGENTS.md` for prompts |
| `src/tools/` | LangChain tools: web, market data, SEC filings | `src/tools/AGENTS.md` |
| `src/llms/` | LLM wrappers, token counting, pricing, the model manifest (`manifest/models.json`) | |
| `src/data_client/` | The financial data protocol abstraction | |
| `src/packs/` | Product areas | `src/packs/AGENTS.md`, `src/packs/REVIEW.md` |
| `plugins/`, `mcp_servers/` | Built-in MCP servers and skills, one Agent Plugins package per group | `plugins/README.md`, `mcp_servers/AGENT_CONTRACT.md` |
| `web/` | React 19 + Vite app | `web/AGENTS.md` |
| `desktop/` | Electron shell. It carries no web bundle, so a web deploy never needs a desktop release | `desktop/AGENTS.md` |
| `cli/` | `la` (`langalpha`), the CLI on every computer's `PATH` | `cli/README.md` |
| `helper/` | `langalpha-helper` (Rust): lets a machine with no SSH server be an SSH computer | `helper/AGENTS.md` |
| `libs/market-protocol/` | The Common Market Data Protocol (CMDP): instrument keys (`SYMBOL.MIC`), venues and calendars, series envelopes, provider routing. Every market-data producer and consumer speaks it | its `README.md` |
| `libs/chartkit/` | Chart layers that agent code imports in the sandbox | its `README.md` |
| `deploy/` | Production images and the Kubernetes kit | `deploy/AGENTS.md`, `deploy/k8s/README.md` |

## The agent

- **Programmatic tool calling (PTC)**, the core technique. By default the model does not call MCP tools directly: it writes Python through `ExecuteCode` that imports generated wrappers in the sandbox (built by `ToolFunctionGenerator`), so data work, charts and multi-step analysis happen in one execution, and raw rows stay in the sandbox instead of the context. The name stays out of what the model reads. A tool may instead be bound to the direct path, one JSON tool call with no sandbox, which is what a per-call policy or a UI needs. The `trading` group allows only the direct path, and a stdio-only server is always a sandbox wrapper, because the direct path dials through the egress relay (`src/server/services/tool_binding.py`).
- The role (`AgentRole`, `src/harness/agent/roles.py`) is picked per turn from the workspace it names (`turn_route`, `src/server/services/turn_runtime.py`); what each role adds is in `src/harness/agent/AGENTS.md`.
- Each of these has an `AGENTS.md`; read it before changing one:
  - subagents: `src/harness/agent/subagents/`
  - wakeups: `src/tools/wakeups/`
  - background commands and `ThreadStatus`: `src/harness/core/sandbox/jobs/`
  - the browser: `src/harness/core/sandbox/browser_runtime/`
  - the toolset: `src/harness/core/sandbox/toolset_runtime/`
  - forks: `src/server/services/forks/`
  - bots in group chats (who may call a bot, a post's calls, workspace bots): `src/server/services/bots/`

## Data and trust

- **Request path**: `POST /api/v1/threads/{id}/messages` resolves the LLM and admission, builds the graph and streams SSE, buffered in Redis for reconnect and replayed from the LangGraph checkpoint. The contract is in `src/server/AGENTS.md`.
- **Multi-worker.** A request, its SSE consumer, the outbox drainer and the recovery scanner may each land on a different process, pod or host. Truth lives in Postgres (run ledger, advisory locks), Redis is coordination and transport, and process memory is execution context only. Never add module-level state that a request path consults. Read `src/server/AGENTS.md` § Multi-worker before touching turn lifecycle, streaming or subagent ownership, and verify with `scripts/multiworker_gate/`. A second pod, host or `--workers` also needs the WriterGuard fence (`deploy/AGENTS.md`).
- **No ORM**: raw `psycopg3` async; migrations are raw SQL, each pack its own chain. Two pools: app data, and the LangGraph checkpointer. How kinds, pack tables and the migration runner fit is in `src/server/AGENTS.md` § Database.
- **Hierarchy**: User → Computer → Workspace → Thread → Turns. Start, stop, resource tier and always-on apply to a computer and every workspace on it; each workspace is a folder on it named after the workspace. Providers, SSH machines and the tunnel gateway: `src/harness/core/sandbox/AGENTS.md`.
- **Trust.** Workspaces on one computer share an OS user and are mutually trusted; tool selection per workspace is routing, not a boundary. Separate computers keep files and code apart, though not from the Chief of Staff, which reaches all of a user's computers, nor where Claude Code runs on the user's own computer: a cloud workspace's and Home's Claude Code sessions are laid out there, readable by that computer's workspaces. MCP servers and vault secrets are per user, so a secret reaches every computer. Every computer's agent can read all the user's workspaces and threads through `la`; deletes, new workspaces and work started on another computer wait for the user's OK in the app (`src/server/dependencies/cli_approval/`). A `message_agent` message is the exception: it reaches any of the user's conversations and bots, on any computer, without asking, so a turn answering a teammate's call to the user's bot refuses it. It refuses a workspace bot's handle (the bot is named as one messages do not reach), and turns in a shared workspace, a workspace bot's own included, are built without it.

## What the agent sees

- Long-term memory (user and workspace tiers, and each bot's own: `src/server/services/bots/AGENTS.md`) is kept on the LangGraph `BaseStore`. Its index rides the per-thread baseline of the runtime context, frozen at turn start for the prompt cache and rebuilt at compaction; a change by another writer reaches the model as a durable row, not a re-render (`src/harness/agent/middleware/runtime_context/`).
- The file mount (`src/harness/core/sandbox/livefs_runtime/`) serves memory, automations and transcripts as files. It may be unmounted (no FUSE, or an SSH machine): file tools then reach memory and automations in process and code is refused; transcripts reach them in process only on a machine the mount never serves, such as an SSH one, and for a thread its sender keeps private in a shared workspace (`src/harness/core/sandbox/livefs_runtime/AGENTS.md`).
- Memos are Drive files marked as one (`src/server/services/drive/`); `former_memos.py` there files older memos into each person's Drive.
- The scratchpad, thread transcripts and a member's own context in shared workspaces each have an `AGENTS.md` beside their code: `src/harness/agent/middleware/compaction/`, `src/harness/agent/transcript/`, `src/harness/agent/middleware/member_context/`.

## Conventions

- **Config**: `.env` for credentials and URLs; YAML (`agent_config.yaml`, `config.yaml`) for behaviour. `APP_ENV` layers a gitignored sibling overlay (`agent_config.production.yaml`) over each config file, so the committed YAML stays the documented default: nested maps merge, lists replace, in `load_yaml_config` (`src/harness/config/file_utils.py`), which every reader goes through. No shipped image carries an overlay (`.dockerignore`); the dev image does (`deploy/Dockerfile.dev.dockerignore`), so the dev compose stack picks one up at its next `--build`.
- **Setup step** (`HOST_MODE=oss`): vendor keys and the sandbox choice are set in the app. A new key needs its name in `src/server/services/setup_settings/catalog.py` and a probe in `key_test.py`; how values reach code is in that folder's `AGENTS.md`.
- **Server-side LLM calls** go through `LLMService.complete`, never `create_llm()` (pinned by `tests/unit/test_llm_constructor_boundary.py`).
- **Tool docstrings are prompt**: follow `src/tools/AGENTS.md`. The MCP tool docstrings and the direct market tools' (`src/tools/market_data/tool.py`) are snapshot-locked (`tests/unit/mcp_servers/agent_docstring_lock.json`): never reword one as a side effect.
- **Third-party stdio MCP servers** launch isolated through `uvx` / `npx` with pinned versions, never from the app venv or the sandbox's system Python: a shared-env server breaks on the next `mcp` SDK major. Builtins are exempt (they import through `_bootstrap`). The add API warns on a shared-env command (`isolation_warnings`, `src/server/models/mcp_server.py`), and a server that dies before its handshake gets a diagnosis in the logs and its discovery status (`classify_startup_failure`, `src/harness/core/mcp_registry.py`).
- **`plugins/`**, read at config load (`src/harness/config/plugins.py`): `mcp.json` is closed, so a server's description, instruction and exposure live in `plugin.json` under `extensions["ai.langalpha"]`. A pack names the bundles it ships whole; a deployment without that pack loads none of them.

## Working principles

- **Learn the conventions before writing for the agent.** Before you change a prompt or a tool description, or add anything else the agent reads, understand how the existing ones are written and why: `src/tools/AGENTS.md`, `src/harness/agent/prompts/templates/AGENTS.md`, and the `langalpha-doc` skill below.
- **Context earns its place.** Every line the model reads (prompt, tool description, result, injected context) is paid for on every turn that carries it. Add one only if it changes what the agent does; cut what restates the code or what a tool can say at call time.
- **Disclose progressively.** For anything agent-facing, weigh how often it is needed: what most turns need sits in the prompt or the tool's description, what some turns need sits behind a pointer (a skill, a reference page, `--help`), and the rare stays in docs read on demand.
- **Platform settings go through the CLI.** When an agent or a person needs to read or change something on the platform, prefer an `la` command (`la skills save`, `la automations`, `la workspaces`) to a new tool or prompt text: it costs no context until used, and serves both.
- **Platform facts go in the `langalpha-doc` skill; a gated feature's how-to goes in a skill of its own.** `langalpha-doc` (`plugins/langalpha_service/skills/langalpha-doc/`) holds how the platform works, its traps and the facts for answering the user, one page per topic, which the prompt points to by when to read it. The steps the agent follows to use a feature only some accounts have go in a standalone skill in the bundle that ships the feature, gated by `needs_features` in that bundle's `plugin.json`. Steps for a feature every account has stay where the prompt or `langalpha-doc` points.
- **Speed and elegance are requirements.** Count the round trips, model calls and waits a change adds; prefer the design with fewer moving parts.
- **Design for two experiences.** The person: will they find it, and does it do what they expect without explanation? The agent: does it get what it needs, when it needs it, in the fewest words?
- **Fix the root cause.** Prefer the durable fix, a larger refactor included, over the first one that clears the error, without adding abstraction a simple problem doesn't need. When the clean fix and the cheap one diverge sharply, name the tradeoff.
- **No loose ends, but mind the scope.** Finish what a change implies (its callers, its docs, a defect it exposes); a neighbouring rewrite is a change of its own.
- **Docstrings say why; docs are claims, not proof.** Write a docstring where the code can't speak for itself, and keep it short. Before new work rests on a docstring, comment or doc, confirm it with a check or a spike: it may be older than the code beside it. Things change and models get better, so a line saying something can't be done, or must be done a certain way, because of some constraint may no longer hold; when the code, a spike or a better argument says otherwise, correct it.
- **Verify with real calls first; pin with tests last.** Prove a change against the running backend and live upstreams; write unit tests to lock a settled contract or a fixed regression, not right after the change.
