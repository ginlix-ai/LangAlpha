"""The harness builds and runs an agent with nothing above it present.

``test_layer_boundaries.py`` reads every import statement in the harness;
this runs one turn, so it also sees what a parse cannot: an import inside a
function the turn reaches, a module named in a string, a dependency's side
effect. A fresh interpreter refuses every import of the server, the
server-backed tools, the packs and the data clients, by their ``src.`` names
and by the bare names ``src/`` on the path also gives them, then builds an
agent through ``build_ptc_graph`` with no part installed and the default host,
over a stub sandbox and an empty MCP registry, and runs a turn on a fake model
that reads a memory file and answers. A refused import fails the test even
where the code caught it, naming the module and the line that asked for it.
The same refusal holds while every module in ``PUBLIC_MODULES`` is imported,
so the list names only modules that exist and the package root stays clear of
the layers above.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

_REFUSE = r'''
import importlib.abc
import json
import sys
import traceback

ABOVE = ("server", "tools", "packs", "data_client")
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
        raise ImportError(f"{fullname} is above the harness")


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

    from ptc_agent.agent.backends import user_memory_namespace
    from ptc_agent.agent.graph import build_ptc_graph
    from ptc_agent.config.agent import AgentConfig, LLMConfig
    from ptc_agent.config.core import (
        DaytonaConfig, FilesystemConfig, LoggingConfig, MCPConfig, SandboxConfig, SecurityConfig,
    )
    from ptc_agent.core.mcp_registry import MCPRegistry
    from ptc_agent.core.paths import SandboxLayout
    from ptc_agent.core.sandbox.asset_gate import AssetGate

    class Model(GenericFakeChatModel):
        def bind_tools(self, tools, **kwargs):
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
        patch("ptc_agent.agent.middleware.compaction.compact.create_llm", return_value=model),
    ):
        graph = await build_ptc_graph("conversation-1", config, Sessions(), store=store, user_id="user-1")
        out = await graph.ainvoke(
            {"messages": [HumanMessage("What does my note say?")]},
            {"configurable": {"thread_id": "thread-1", "user_id": "user-1"}},
        )
    return [{"type": type(m).__name__, "content": str(m.content)} for m in out["messages"]]


try:
    messages, error = asyncio.run(turn()), None
except BaseException as e:
    messages, error = None, "".join(traceback.format_exception(e))[-4000:]
print(json.dumps({"refused": refused, "messages": messages, "error": error}))
'''


_PUBLIC = _REFUSE + r'''
import importlib

import ptc_agent

failed = {}
for name in ptc_agent.PUBLIC_MODULES:
    try:
        importlib.import_module(name)
    except Exception as e:
        failed[name] = f"{type(e).__name__}: {e}"
print(json.dumps({"refused": refused, "public": list(ptc_agent.PUBLIC_MODULES), "failed": failed}))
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
    assert result["messages"][-1] == {
        "type": "AIMessage",
        "content": "Your note says to rebalance in March.",
    }


def test_every_public_module_imports_with_nothing_above_the_harness():
    """``PUBLIC_MODULES`` names modules that exist, so the list cannot rot,
    and none of them, the package root first, imports what sits above."""
    result = _run(_PUBLIC)

    assert result["public"] and not result["failed"], result["failed"]
    assert not result["refused"], (
        "A public module imported what sits above the harness: "
        f"{result['refused']}"
    )
