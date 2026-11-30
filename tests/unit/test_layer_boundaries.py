"""Ratchets on two import boundaries: the agent harness and the finance area.

The harness (the agent library and what it stands on) is meant to be usable
with no server beside it, so nothing in it should import the server, the
server-backed tools or the data clients. Finance is one product area among
several the same base can carry, so nothing outside it should import it: a
build without finance must not need to cut it out of generic files.

Neither holds yet. Each table below is today's crossings by file with exact
counts, compared by equality in both directions: a new crossing fails until it
is listed, and a repaired one fails until its row is deleted, so the tables
only shrink. Before adding a row, look for the registration point that would
let the finance code name itself to the generic code instead: ``src/packs``
holds the contract, and ``src/packs/finance/pack.py`` what finance registers.
"""

from __future__ import annotations

import ast
import functools
from collections import Counter
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SRC = REPO_ROOT / "src"

#: The harness: the agent library and the packages it stands on.
HARNESS_ROOTS = ("ptc_agent", "llms", "config", "utils", "observability")

#: What the harness must not reach, by the first package under ``src``.
ABOVE_HARNESS = ("server", "tools", "data_client", "packs")

#: Finance, as paths under ``src``; a directory ends in ``/``. A finance file
#: found later is claimed by adding it here, which turns the generic files
#: importing it into crossings to list below.
FINANCE_PATHS = (
    "data_client/",
    "packs/finance/",
    "ptc_agent/agent/insight_graph.py",
    "ptc_agent/agent/middleware/market_watch.py",
    "ptc_agent/agent/middleware/order_governance.py",
    "server/app/bars.py",
    "server/app/calendar.py",
    "server/app/chart_annotations.py",
    "server/app/insights.py",
    "server/app/logos.py",
    "server/app/market_data.py",
    "server/app/market_data_ws.py",
    "server/app/mcp_brokerages.py",
    "server/app/news.py",
    "server/app/orders.py",
    "server/app/portfolio.py",
    "server/app/sec_proxy.py",
    "server/app/trading_permission.py",
    "server/app/watchlist.py",
    "server/database/chart_annotation.py",
    "server/database/computer_data_tokens.py",
    "server/database/market_insight.py",
    "server/database/market_targets.py",
    "server/database/order_attempts.py",
    "server/database/order_reconciliation.py",
    "server/database/portfolio.py",
    "server/database/trading_permission.py",
    "server/database/watchlist.py",
    "server/models/calendar.py",
    "server/models/chart_layer.py",
    "server/models/chart_view.py",
    "server/models/market_data.py",
    "server/models/market_insight.py",
    "server/models/news.py",
    "server/models/orders.py",
    "server/services/brokerage_capabilities.py",
    "server/services/brokerage_orders/",
    "server/services/brokerage_tool_overlays.py",
    "server/services/brokerages.py",
    "server/services/cache/",
    "server/services/data_token_sweep.py",
    "server/services/data_tokens.py",
    "server/services/egress/order_ledger.py",
    "server/services/insight_service.py",
    "server/services/market_data_feed.py",
    "server/services/market_targets/",
    "server/services/news_refresh_service.py",
    "server/services/orders/",
    "server/services/price_monitor.py",
    "server/services/symbol_search.py",
    "server/services/trading_permission.py",
    "server/services/trading_rule.py",
    "server/services/wakeups/price_reading.py",
    "server/utils/chart_selection_context.py",
    "server/utils/chart_view_context.py",
    "tools/chart_annotation/",
    "tools/market_data/",
    "tools/market_watch/",
    "tools/sec/",
    "tools/wakeups/orders.py",
    "tools/wakeups/price.py",
    "utils/market_hours.py",
    "utils/market_watch.py",
)

#: (harness file, package above it) -> imports of that package.
HARNESS_CROSSINGS: Counter[tuple[str, str]] = Counter({
    ("src/llms/claude_code.py", "server"): 1,
    ("src/observability/langsmith_feedback.py", "server"): 2,
    ("src/observability/redis_pool_callbacks.py", "server"): 1,
    ("src/observability/sentry.py", "server"): 3,
    ("src/ptc_agent/agent/agent.py", "tools"): 12,
    ("src/ptc_agent/agent/backends/automations.py", "server"): 1,
    ("src/ptc_agent/agent/backends/channels.py", "server"): 1,
    ("src/ptc_agent/agent/backends/db_json_route.py", "server"): 1,
    ("src/ptc_agent/agent/backends/drive.py", "server"): 5,
    ("src/ptc_agent/agent/backends/langgraph_store.py", "server"): 1,
    ("src/ptc_agent/agent/backends/subagents.py", "server"): 1,
    ("src/ptc_agent/agent/backends/user_data.py", "server"): 2,
    ("src/ptc_agent/agent/claude_code/agent.py", "tools"): 3,
    ("src/ptc_agent/agent/claude_code/cli.py", "server"): 1,
    ("src/ptc_agent/agent/claude_code/compaction.py", "server"): 1,
    ("src/ptc_agent/agent/claude_code/launcher.py", "server"): 2,
    ("src/ptc_agent/agent/claude_code/runtime.py", "tools"): 1,
    ("src/ptc_agent/agent/graph.py", "server"): 6,
    ("src/ptc_agent/agent/graph.py", "tools"): 2,
    ("src/ptc_agent/agent/insight_graph.py", "tools"): 4,
    ("src/ptc_agent/agent/middleware/ask_user.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/ask_user.py", "tools"): 1,
    ("src/ptc_agent/agent/middleware/background_subagent/event_capture.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/background_subagent/outcomes.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/background_subagent/run_executor.py", "tools"): 2,
    ("src/ptc_agent/agent/middleware/background_subagent/subagent.py", "tools"): 1,
    ("src/ptc_agent/agent/middleware/background_subagent/token_forwarder.py", "server"): 2,
    ("src/ptc_agent/agent/middleware/background_subagent/tools.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/background_subagent/tools.py", "tools"): 1,
    ("src/ptc_agent/agent/middleware/background_subagent/utils.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/background_subagent/workflow/driver.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/background_subagent/workflow/emitter.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/background_subagent/workflow/tool.py", "tools"): 1,
    ("src/ptc_agent/agent/middleware/comment_guidance.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/credit_gate.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/file_operations/multimodal.py", "tools"): 1,
    ("src/ptc_agent/agent/middleware/market_watch.py", "data_client"): 2,
    ("src/ptc_agent/agent/middleware/market_watch.py", "tools"): 2,
    ("src/ptc_agent/agent/middleware/plan_close_out.py", "tools"): 1,
    ("src/ptc_agent/agent/middleware/provenance/body_store.py", "server"): 2,
    ("src/ptc_agent/agent/middleware/provenance/command_trace.py", "server"): 7,
    ("src/ptc_agent/agent/middleware/runtime_context/clock.py", "tools"): 1,
    ("src/ptc_agent/agent/middleware/runtime_context/profile.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/runtime_context/surface.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/runtime_context/turn.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/runtime_context/turn_context.py", "server"): 1,
    ("src/ptc_agent/agent/middleware/wakeups.py", "tools"): 1,
    ("src/ptc_agent/agent/subagents/compiler.py", "server"): 1,
    ("src/ptc_agent/agent/tools/artifact_comments.py", "server"): 3,
    ("src/ptc_agent/agent/tools/artifact_comments.py", "tools"): 1,
    ("src/ptc_agent/agent/tools/bash.py", "tools"): 1,
    ("src/ptc_agent/agent/tools/code_admission.py", "server"): 2,
    ("src/ptc_agent/agent/tools/code_execution.py", "tools"): 1,
    ("src/ptc_agent/agent/tools/command_handoff.py", "server"): 4,
    ("src/ptc_agent/agent/tools/command_handoff.py", "tools"): 1,
    ("src/ptc_agent/agent/tools/file_ops.py", "server"): 2,
    ("src/ptc_agent/agent/tools/file_ops.py", "tools"): 1,
    ("src/ptc_agent/agent/tools/glob.py", "tools"): 1,
    ("src/ptc_agent/agent/tools/grep.py", "tools"): 1,
    ("src/ptc_agent/agent/tools/preview_url.py", "server"): 3,
    ("src/ptc_agent/agent/tools/preview_url.py", "tools"): 1,
    ("src/ptc_agent/agent/tools/show_widget.py", "server"): 2,
    ("src/ptc_agent/agent/tools/show_widget.py", "tools"): 1,
    ("src/ptc_agent/agent/tools/utils.py", "server"): 1,
    ("src/ptc_agent/config/utils.py", "tools"): 1,
    ("src/utils/tracking/infrastructure_costs.py", "tools"): 1,
})

#: generic file -> imports of finance modules.
FINANCE_CROSSINGS: Counter[str] = Counter({
    "src/ptc_agent/agent/agent.py": 5,
    "src/ptc_agent/agent/claude_code/agent.py": 1,
    "src/ptc_agent/agent/middleware/__init__.py": 1,
    "src/ptc_agent/agent/middleware/background_subagent/token_forwarder.py": 1,
    "src/ptc_agent/agent/middleware/direct_mcp.py": 1,
    "src/ptc_agent/agent/middleware/runtime_context/clock.py": 1,
    "src/ptc_agent/agent/subagents/compiler.py": 1,
    "src/ptc_agent/agent/tools/command_handoff.py": 1,
    "src/server/app/artifacts/records.py": 1,
    "src/server/app/mcp_catalog.py": 3,
    "src/server/app/mcp_servers.py": 1,
    "src/server/app/setup.py": 14,
    "src/server/app/threads/crud.py": 6,
    "src/server/database/egress_grants.py": 5,
    "src/server/database/runs/command_runs.py": 3,
    "src/server/database/runs/lifecycle.py": 1,
    "src/server/database/runs/outbox.py": 2,
    "src/server/database/wakeups/fire.py": 1,
    "src/server/dependencies/principal.py": 1,
    "src/server/handlers/chat/agent_change.py": 1,
    "src/server/handlers/chat/ptc_run.py": 1,
    "src/server/handlers/chat/request_prep.py": 1,
    "src/server/models/additional_context.py": 1,
    "src/server/models/chat.py": 2,
    "src/server/models/mcp_server.py": 3,
    "src/server/models/workflow.py": 1,
    "src/server/services/artifacts/comments.py": 1,
    "src/server/services/automations/file.py": 1,
    "src/server/services/browser_view.py": 1,
    "src/server/services/cli_token_sweep.py": 1,
    "src/server/services/commands/settle.py": 1,
    "src/server/services/computer_manager/_mcp.py": 3,
    "src/server/services/computer_manager/_types.py": 1,
    "src/server/services/egress/direct_tools.py": 4,
    "src/server/services/egress/policy_gate.py": 1,
    "src/server/services/egress/relay.py": 4,
    "src/server/services/mcp_catalog.py": 2,
    "src/server/services/mcp_catalog_view.py": 1,
    "src/server/services/mcp_config.py": 2,
    "src/server/services/mcp_descriptions/jobs.py": 1,
    "src/server/services/mcp_descriptions/keys.py": 1,
    "src/server/services/mcp_descriptions/prompt_text.py": 1,
    "src/server/services/mcp_descriptions/worker.py": 2,
    "src/server/services/mcp_oauth/connect.py": 3,
    "src/server/services/mcp_oauth/lifecycle.py": 1,
    "src/server/services/mcp_saves.py": 1,
    "src/server/services/mcp_tool_split.py": 2,
    "src/server/services/onboarding.py": 2,
    "src/server/services/org_connectors.py": 1,
    "src/server/services/policy.py": 1,
    "src/server/services/report_back/steer.py": 1,
    "src/server/services/runs/restart_drain.py": 1,
    "src/server/services/setup_settings/apply.py": 2,
    "src/server/services/share_redaction.py": 1,
    "src/server/services/shared_workspaces/turns.py": 2,
    "src/server/services/subagents/context.py": 2,
    "src/server/services/thread_agent.py": 1,
    "src/server/services/tool_binding.py": 2,
    "src/server/services/toolset_sweep.py": 2,
    "src/server/services/user_data_io.py": 2,
    "src/server/services/wakeups/cancel.py": 1,
    "src/server/services/wakeups/changes.py": 1,
    "src/server/services/wakeups/listing.py": 4,
    "src/server/services/wakeups/message.py": 8,
    "src/server/services/wakeups/placed.py": 6,
    "src/tools/secretary/activity.py": 1,
    "src/tools/utils/__init__.py": 1,
    "src/tools/wakeups/describe.py": 3,
    "src/tools/wakeups/tool.py": 4,
})


def _is_finance(rel: str) -> bool:
    return any(
        rel.startswith(path) if path.endswith("/") else rel == path
        for path in FINANCE_PATHS
    )


@functools.cache
def _sources() -> dict[str, Path]:
    return {
        path.relative_to(SRC).as_posix(): path
        for path in sorted(SRC.rglob("*.py"))
    }


@functools.cache
def _modules() -> dict[str, str]:
    """Dotted module name (no ``src.`` prefix) -> file under ``src``."""
    modules = {}
    for rel in _sources():
        parts = rel[: -len(".py")].split("/")
        if parts[-1] == "__init__":
            parts.pop()
        modules[".".join(parts)] = rel
    return modules


def _resolve(dotted: str) -> str | None:
    """The file a dotted name lands in, or ``None`` outside ``src``.

    ``from pkg import name`` may name a submodule or an attribute, so the name
    is tried whole first and then shortened to the module that holds it.
    """
    dotted = dotted.removeprefix("src.")
    modules = _modules()
    while dotted:
        if dotted in modules:
            return modules[dotted]
        dotted, _, _ = dotted.rpartition(".")
    return None


@functools.cache
def _imports(rel: str) -> tuple[frozenset[str], ...]:
    """Per import statement in the file, the files under ``src`` it reaches."""
    tree = ast.parse(_sources()[rel].read_text(), filename=rel)
    package = rel.split("/")[:-1]
    statements = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                base = package[: len(package) - (node.level - 1)]
                module = ".".join(base + ([node.module] if node.module else []))
            else:
                module = node.module or ""
            names = [f"{module}.{alias.name}" for alias in node.names]
        else:
            continue
        reached = frozenset(
            target
            for target in map(_resolve, names)
            if target is not None and target != rel
        )
        if reached:
            statements.append(reached)
    return tuple(statements)


def _compare(found: Counter, allowed: Counter, table: str, new_hint: str) -> None:
    new, stale = found - allowed, allowed - found
    msg = []
    if new:
        msg.append(f"NEW crossings ({new_hint}): {dict(new)}")
    if stale:
        msg.append(
            f"Stale rows in {table}: the crossing was repaired, so lower or "
            f"delete them: {dict(stale)}"
        )
    assert not msg, "\n".join(msg)


def test_the_finance_paths_exist():
    sources = _sources()
    missing = [
        path
        for path in FINANCE_PATHS
        if not (
            any(rel.startswith(path) for rel in sources)
            if path.endswith("/")
            else path in sources
        )
    ]
    assert not missing, f"FINANCE_PATHS names nothing under src/: {missing}"


def test_the_harness_imports_nothing_above_it():
    found: Counter[tuple[str, str]] = Counter()
    for rel in _sources():
        if rel.split("/")[0] not in HARNESS_ROOTS:
            continue
        for reached in _imports(rel):
            for above in {target.split("/")[0] for target in reached}:
                if above in ABOVE_HARNESS:
                    found[(f"src/{rel}", above)] += 1
    _compare(
        found,
        HARNESS_CROSSINGS,
        "HARNESS_CROSSINGS",
        "the harness runs with no server beside it; have the caller pass in "
        "what this needs, or register it from above",
    )


def test_nothing_outside_finance_imports_finance():
    found: Counter[str] = Counter()
    for rel in _sources():
        if _is_finance(rel):
            continue
        for reached in _imports(rel):
            if any(_is_finance(target) for target in reached):
                found[f"src/{rel}"] += 1
    _compare(
        found,
        FINANCE_CROSSINGS,
        "FINANCE_CROSSINGS",
        "generic code names no product area; let the finance code register "
        "itself with the generic code, or move the file into FINANCE_PATHS if "
        "it is finance",
    )
