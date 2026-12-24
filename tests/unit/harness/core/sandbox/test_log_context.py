"""Sandbox log lines name the computer and workspace they are about.

An operator reading a slow first setup has only the log; without these a line
from one computer's sandbox reads the same as another's.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
import structlog
from structlog.contextvars import merge_contextvars
from structlog.testing import capture_logs

from harness.core import session as session_module
from harness.core.project_context import ProjectContext, project_bound
from harness.core.sandbox import sandbox as sandbox_module
from harness.core.sandbox.log_context import (
    computer_log_scope,
    context_without_computer,
)
from harness.core.sandbox.sandbox import Sandbox


def _sandbox(computer_id: str | None) -> Sandbox:
    sandbox = Sandbox.__new__(Sandbox)
    sandbox.computer_id = computer_id
    sandbox.sandbox_id = "sb-1"
    sandbox._upload_mcp_server_files_impl = AsyncMock(return_value=set())
    sandbox._upload_internal_packages = AsyncMock()
    sandbox._compute_sandbox_manifest = AsyncMock(return_value={"modules": {}})
    sandbox._write_unified_manifest = AsyncMock()
    return sandbox


@pytest.fixture
def logs(monkeypatch):
    with capture_logs(processors=[merge_contextvars]) as captured:
        # A fresh proxy: the module's own may be cached on an earlier config.
        monkeypatch.setattr(sandbox_module, "logger", structlog.get_logger())
        yield captured


@pytest.mark.asyncio
async def test_a_sandbox_call_names_its_computer_and_the_turns_workspace(logs):
    with project_bound(ProjectContext("ws-1", "research")):
        await _sandbox("comp-1").setup_tools_and_mcp()

    timing = [e for e in logs if e["event"].startswith("[SANDBOX_SETUP] step=upload")]
    assert timing and timing[0]["log_level"] == "info"
    assert all(e["computer"] == "comp-1" and e["workspace"] == "ws-1" for e in logs)


@pytest.mark.asyncio
async def test_nothing_is_named_after_the_call_returns(logs):
    await _sandbox("comp-1").setup_tools_and_mcp()
    structlog.get_logger().info("after")

    assert "computer" not in logs[-1]
    assert all("workspace" not in e for e in logs)


@pytest.mark.asyncio
async def test_a_task_the_call_starts_keeps_its_computer_after_it_returns(logs):
    log = structlog.get_logger()
    release = asyncio.Event()

    async def later() -> None:
        await release.wait()
        log.info("later")

    with computer_log_scope("comp-1"):
        own = asyncio.create_task(later())
        shared = asyncio.get_running_loop().create_task(
            later(), context=context_without_computer()
        )
    release.set()
    await asyncio.gather(own, shared)

    assert sorted(e.get("computer", "-") for e in logs) == ["-", "comp-1"]


@pytest.mark.asyncio
async def test_a_call_into_another_computer_drops_the_outer_workspace(logs):
    log = structlog.get_logger()
    with computer_log_scope("comp-1", "ws-1"):
        with computer_log_scope("comp-2", ""):
            log.info("inner")
        log.info("outer")

    inner, outer = logs
    assert inner["computer"] == "comp-2" and "workspace" not in inner
    assert outer["computer"] == "comp-1" and outer["workspace"] == "ws-1"


@pytest.mark.asyncio
async def test_a_nested_call_keeps_the_workspace_its_caller_named(logs):
    """An asset sync names its folder's workspace by argument, since the
    turn's project is empty there; the sandbox calls it makes keep it."""
    with computer_log_scope("comp-1", "ws-1"):
        await _sandbox("comp-1").setup_tools_and_mcp()

    assert logs and all(e["computer"] == "comp-1" and e["workspace"] == "ws-1" for e in logs)


@pytest.mark.asyncio
async def test_a_workspace_named_by_argument_holds_over_the_turns_in_nested_calls(logs):
    """A sync for one workspace's folder, run while a turn has another's
    project bound, names the folder's on the sandbox calls it makes."""
    with project_bound(ProjectContext("ws-turn", "research")):
        with computer_log_scope("comp-1", "ws-folder"):
            await _sandbox("comp-1").setup_tools_and_mcp()

    assert logs and all(e["workspace"] == "ws-folder" for e in logs)


def test_the_session_hands_its_computer_to_a_cached_sessions_sandbox():
    key = "test-log-context"
    session = session_module.Session("label", config=MagicMock())
    session.sandbox = Sandbox.__new__(Sandbox)
    session_module.SessionManager._sessions[key] = session
    try:
        session_module.SessionManager.get_session(key, MagicMock(), computer_id="comp-9")
    finally:
        session_module.SessionManager._sessions.pop(key, None)

    assert session.sandbox.computer_id == "comp-9"
