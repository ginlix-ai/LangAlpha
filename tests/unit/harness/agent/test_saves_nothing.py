"""A turn that may leave nothing on the computer (``ToolCeiling.saves_nothing``).

Its thread is one the computer's other readers may not open, so the tools it
binds are an allowlist, held again at every request and call, and the backend
under the harness's own writes refuses them.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from langchain_core.messages import ToolMessage

from harness.agent.backends.sandbox import SAVES_NOTHING, SandboxBackend
from harness.agent.middleware.compaction.offloading import _upload_error
from harness.agent.middleware.large_result_eviction import (
    NUM_CHARS_PER_TOKEN,
    LargeResultEvictionMiddleware,
)
from harness.agent.middleware.only_tools import OnlyToolsMiddleware
from harness.agent.subagents.ceiling import CeilingPlan, ToolCeiling, sets_off, turn_reach
from tests.unit.harness.agent.backends.test_sandbox_backend import _make_sandbox


def _tool(name: str) -> SimpleNamespace:
    return SimpleNamespace(name=name)


@pytest.mark.asyncio
async def test_the_model_is_offered_the_list_alone_whatever_a_middleware_added():
    only = OnlyToolsMiddleware(frozenset({"Read", "web_search"}))
    request = MagicMock()
    request.tools = [
        _tool("Read"), _tool("Write"), {"name": "web_search"}, {"function": {"name": "save_memory"}}
    ]
    handler = AsyncMock()

    await only.awrap_model_call(request, handler)

    kept = request.override.call_args.kwargs["tools"]
    assert kept == [request.tools[0], request.tools[2]]
    handler.assert_awaited_once_with(request.override.return_value)


@pytest.mark.asyncio
async def test_a_call_past_the_list_never_runs():
    only = OnlyToolsMiddleware(frozenset({"Read"}))
    handler = AsyncMock()
    request = SimpleNamespace(tool_call={"name": "Write", "id": "c-1", "args": {}})

    refused = await only.awrap_tool_call(request, handler)

    handler.assert_not_awaited()
    assert (refused.status, refused.tool_call_id) == ("error", "c-1")
    request.tool_call["name"] = "Read"
    assert await only.awrap_tool_call(request, handler) is handler.return_value


@pytest.mark.asyncio
async def test_the_backend_refuses_every_write_and_command_and_still_reads():
    sandbox = _make_sandbox()
    sandbox.aupload_file_bytes = AsyncMock()
    sandbox.execute_bash_command = AsyncMock()
    sandbox.aread_file_text = AsyncMock(return_value="hi")
    backend = SandboxBackend(sandbox, saves_nothing=True)

    assert (await backend.awrite("a.md", "x", overwrite=True)).error == SAVES_NOTHING
    assert (await backend.aedit("a.md", "x", "y")).error == SAVES_NOTHING
    uploaded = await backend.aupload_files([("a.png", b"x"), ("b.png", b"y")])
    assert [(u.path, u.error) for u in uploaded] == [
        ("a.png", SAVES_NOTHING), ("b.png", SAVES_NOTHING)
    ]
    assert (await backend.aexecute("touch a")).exit_code == 1
    assert await backend.awrite_text("a.md", "x") is False
    assert (await backend.aedit_text("a.md", "x", "y"))["success"] is False
    assert backend.transcripts is None
    for call in (
        sandbox.awrite_file_text, sandbox.aedit_file_text, sandbox.aupload_file_bytes,
        sandbox.execute_bash_command,
    ):
        call.assert_not_awaited()
    assert await backend.aread_text("a.md") == "hi"


@pytest.mark.asyncio
async def test_an_oversized_result_is_cut_to_its_start_and_written_nowhere():
    backend = MagicMock(awrite=AsyncMock())
    evict = LargeResultEvictionMiddleware(
        backend=backend, eviction_dir="/x", tool_token_limit_before_evict=10, saves=False
    )
    text = "abcdefghij" * 50
    result = ToolMessage(content=text, tool_call_id="c-1", name="web_search")
    request = SimpleNamespace(tool_call={"name": "web_search"}, runtime=MagicMock())

    out = await evict.awrap_tool_call(request, AsyncMock(return_value=result))

    kept = 10 * NUM_CHARS_PER_TOKEN
    assert out.content.startswith(text[:kept] + "\n") and text[: kept + 1] not in out.content
    assert "was not saved" in out.content and "/x" not in out.content
    backend.awrite.assert_not_awaited()


@pytest.mark.parametrize(
    ("answer", "error"),
    [
        (None, "backend returned None"),
        ([SimpleNamespace(error=None)], None),
        # One answer per file: a refusal in the list is not a save.
        ([SimpleNamespace(error=None), SimpleNamespace(error="no space")], "no space"),
        (SimpleNamespace(error="gone"), "gone"),
    ],
)
def test_an_image_the_backend_refused_is_not_taken_as_saved(answer, error):
    assert _upload_error(answer) == error


def test_it_reaches_no_server_and_binds_only_what_a_part_names():
    ceiling = ToolCeiling(saves_nothing=True)
    assert turn_reach({"massive": None, "added": None}, ceiling) == frozenset()
    assert {"execute_code", "bash"} <= sets_off(ceiling)
    assert not {"execute_code", "bash"} & sets_off(ToolCeiling())

    given = [
        SimpleNamespace(name="a", skill=None, tools=(), saves_nothing=("quote",)),
        SimpleNamespace(name="b", skill=None, tools=(), saves_nothing=()),
    ]
    plan = CeilingPlan.plan(ceiling, own_tools={}, given=given, skills=frozenset())
    # A part's set that says nothing of itself starts out off.
    assert plan.allowed == {"quote"} and "b" not in plan.kept
    assert CeilingPlan.plan(None, own_tools={}, given=given, skills=frozenset()).allowed is None
