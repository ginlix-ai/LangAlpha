"""The harness builds and runs an agent with nothing above it present.

``test_layer_boundaries.py`` reads every import statement in the harness;
this runs one turn, so it also sees what a parse cannot: an import inside a
function the turn reaches, a module named in a string, a dependency's side
effect. A fresh interpreter refuses every import of the server, the
server-backed tools, the packs, the data clients and the finance libraries
(``market_protocol``, ``edgar_engine``), by their ``src.`` names and by the
bare names ``src/`` on the path also gives them, then builds an agent through
``build_agent_graph`` with no part installed and the default host, over a stub
sandbox and an empty MCP registry, and runs a turn on a fake model that reads
a memory file and answers. ``chartkit`` is not refused: it is a library the
harness depends on, which reads ``chartkit.protocol`` for the chart file
variables. A refused import fails the test even where the code caught it,
naming the module and the line that asked for it. The same refusal holds
while every module in ``PUBLIC_MODULES`` is imported, so the list names only
modules that exist and the package root stays clear of the layers above, and
while the files a computer is sent are listed, which ship the harness's own
runtimes and skip the packages that are absent.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

#: What the agent alone gives its main agent, so a tool a swallowed exception
#: drops fails the turn's test.
MAIN_AGENT_TOOLS = [
    "AskUserQuestion", "Bash", "Edit", "ExecuteCode", "Glob", "Grep", "Read",
    "Task", "TaskOutput", "UpdatePlan", "Write",
]

#: What the server's own part adds to an agent, none of which the agent alone
#: may have.
SERVER_PART_TOOLS = {
    "GetPreviewUrl", "ShowWidget", "ThreadStatus", "WebCrawl", "WebFetch", "WebMap",
    "WebSearch", "delegate_to_analyst", "list_message_targets", "reply_to_comment",
    "schedule_wakeup", "send_message",
}

_REFUSE = r'''
import importlib.abc
import json
import sys
import traceback

ABOVE = ("server", "tools", "packs", "data_client", "market_protocol", "edgar_engine")
refused = []


class Refuse(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        parts = fullname.split(".")
        top = parts[1] if parts[0] == "src" and len(parts) > 1 else parts[0]
        if top not in ABOVE:
            return None
        stack = traceback.extract_stack()[:-1]
        asked = [f"{f.filename}:{f.lineno}" for f in stack if not f.filename.startswith("<")]
        refused.append({"module": fullname, "asked_at": asked[-1] if asked else "?"})
        raise ModuleNotFoundError(f"{fullname} is above the harness", name=fullname)


sys.meta_path.insert(0, Refuse())
'''

_TURN = _REFUSE + r'''
import asyncio
import posixpath


async def turn():
    from unittest.mock import MagicMock, patch

    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
    from langchain_core.messages import AIMessage, HumanMessage
    from langgraph.store.memory import InMemoryStore

    from harness.agent.backends import user_memory_namespace
    from harness.agent.graph import build_agent_graph
    from harness.config.agent import AgentConfig, LLMConfig
    from harness.config.core import (
        DaytonaConfig, FilesystemConfig, LoggingConfig, MCPConfig, SandboxConfig, SecurityConfig,
    )
    from harness.core.mcp_registry import MCPRegistry
    from harness.core.paths import SandboxLayout
    from harness.core.sandbox.asset_gate import AssetGate

    bound = []

    class Model(GenericFakeChatModel):
        def bind_tools(self, tools, **kwargs):
            bound.append(sorted(getattr(tool, "name", None) or tool["name"] for tool in tools))
            return self

    model = Model(messages=iter([
        AIMessage("", tool_calls=[
            {"id": "read-1", "name": "Read", "args": {"file_path": ".agents/user/memory/notes.md"}},
        ]),
        AIMessage("Your note says to rebalance in March."),
    ]))
    config = AgentConfig(
        llm=LLMConfig(name="claude-haiku-5-5"), security=SecurityConfig(), logging=LoggingConfig(),
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="stub")), mcp=MCPConfig(),
        filesystem=FilesystemConfig(),
    )
    store = InMemoryStore()
    await store.aput(user_memory_namespace("user-1"), "notes.md", {
        "content": "Rebalance in March.\n", "encoding": "utf-8",
        "created_at": "2026-01-01T00:00:00+00:00", "modified_at": "2026-01-01T00:00:00+00:00",
    })
    sandbox = MagicMock()
    sandbox.layout = SandboxLayout("/home/workspace")
    sandbox.normalize_path = lambda path, project=None: posixpath.join("/home/workspace", path)
    sandbox.assets = AssetGate()
    sandbox.livefs = None
    session = MagicMock()
    session.sandbox = sandbox
    session.mcp_registry = MCPRegistry(config.to_core_config())
    session.mcp_tool_summary = ""

    class Sessions:
        async def get_or_create_session(self, conversation_id, sandbox_id=None):
            return session

    with (
        patch.object(AgentConfig, "get_llm_client", return_value=model),
        patch("harness.agent.middleware.compaction.compact.create_llm", return_value=model),
    ):
        graph = await build_agent_graph("conversation-1", config, Sessions(), store=store, user_id="user-1")
        out = await graph.ainvoke(
            {"messages": [HumanMessage("What does my note say?")]},
            {"configurable": {"thread_id": "thread-1", "user_id": "user-1"}},
        )
    messages = [{"type": type(m).__name__, "content": str(m.content)} for m in out["messages"]]
    return messages, bound


try:
    (messages, bound), error = asyncio.run(turn()), None
except BaseException as e:
    messages, bound, error = None, None, "".join(traceback.format_exception(e))[-4000:]
print(json.dumps({"refused": refused, "messages": messages, "tools": bound, "error": error}))
'''


_PUBLIC = _REFUSE + r'''
import importlib

import harness

failed = {}
for name in harness.PUBLIC_MODULES:
    try:
        importlib.import_module(name)
    except Exception as e:
        failed[name] = f"{type(e).__name__}: {e}"
imported = list(refused)

from pathlib import Path

from harness.core.sandbox._shared import _SANDBOX_INTERNAL_PACKAGES, _internal_package_uploads

del refused[:]
shipped = sorted({rel.parts[0] for _, rel, _ in _internal_package_uploads(Path("src"))})
print(json.dumps({
    "refused": imported,
    "public": list(harness.PUBLIC_MODULES),
    "failed": failed,
    "shipped": shipped,
    "probed": sorted(r["module"] for r in refused),
    "packages": _SANDBOX_INTERNAL_PACKAGES,
}))
'''


def _run(script: str) -> dict:
    env = {**os.environ, "PYTHON_DOTENV_DISABLED": "1"}
    done = subprocess.run(
        [sys.executable, "-c", script],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert done.returncode == 0, done.stderr[-4000:]
    return json.loads(done.stdout.strip().splitlines()[-1])


def test_an_agent_runs_a_turn_with_nothing_above_the_harness():
    result = _run(_TURN)

    assert not result["refused"], (
        "The harness imported what sits above it; have the caller pass in "
        "what this needs, give it through an agent part, or read it from the "
        f"host: {result['refused']}"
    )
    assert result["error"] is None, result["error"]
    tool_results = [m["content"] for m in result["messages"] if m["type"] == "ToolMessage"]
    assert len(tool_results) == 1 and "Rebalance in March." in tool_results[0]
    assert result["tools"] == [MAIN_AGENT_TOOLS] * 2
    assert not SERVER_PART_TOOLS & {name for bound in result["tools"] for name in bound}
    assert result["messages"][-1] == {
        "type": "AIMessage",
        "content": "Your note says to rebalance in March.",
    }


def test_every_public_module_imports_with_nothing_above_the_harness():
    """``PUBLIC_MODULES`` names modules that exist, so the list cannot rot,
    and none of them, the package root first, imports what sits above. The
    files a computer is sent are listed there too: the harness's runtimes
    ship, and the packages above it are only looked for, then skipped."""
    result = _run(_PUBLIC)

    assert result["public"] and not result["failed"], result["failed"]
    assert not result["refused"], (
        "A public module imported what sits above the harness: "
        f"{result['refused']}"
    )
    above = {"data_client", "market_protocol", "edgar_engine"}
    packages = result["packages"]
    assert result["probed"] == sorted(packages[name] for name in above)
    assert {"supervisor", "livefs", "browser_runtime", "toolset_runtime", "chartkit"} <= set(
        result["shipped"]
    )
    assert not above & set(result["shipped"])
