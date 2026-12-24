"""LANGALPHA_ALLOWED_SERVERS: exported by a limited subagent's code and shell,
enforced by the sandbox connector client, kept from the shared daemon.

Read under its earlier name too, the only one the server sets this release,
since a computer's client and the server that starts the command can be of
different releases; a reader that missed one name would lift the limit."""

from __future__ import annotations

import re
import shlex
from unittest.mock import AsyncMock, patch

import pytest

from harness.agent.backends.sandbox import SandboxBackend
from harness.agent.tools.bash import create_execute_bash_tool
from harness.agent.tools.code_execution import create_execute_code_tool
from harness.config.core import (
    CoreConfig,
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    SandboxConfig,
    SecurityConfig,
)
from harness.core.sandbox import mcp_client_runtime as client
from harness.core.sandbox._shared import ALLOWED_SERVERS_ENV, PREVIOUS_ENV_NAMES
from harness.core.sandbox.runtime import (
    ExecResult,
    SandboxProvider,
    SandboxRuntime,
)
from tests.unit.harness.agent.job_fakes import invoked

ENV = ALLOWED_SERVERS_ENV
PREVIOUS = PREVIOUS_ENV_NAMES[ALLOWED_SERVERS_ENV]
WORK_DIR = "/home/workspace"


class TestTheClientGate:
    @pytest.fixture(autouse=True)
    def workspace(self, monkeypatch):
        monkeypatch.setattr(
            client, "_workspace_view", lambda: {"servers": {"srv_a": {}, "srv_b": {}}}
        )
        monkeypatch.delenv(ENV, raising=False)
        monkeypatch.delenv(PREVIOUS, raising=False)

    @pytest.mark.parametrize(
        "names",
        [(ENV,), (PREVIOUS,), (ENV, PREVIOUS)],
        ids=["the-name", "the-previous-release-name", "both"],
    )
    @pytest.mark.parametrize(
        ("limit", "server", "allowed"),
        [
            (None, "srv_a", True),
            (None, "srv_b", True),
            ("srv_a", "srv_a", True),
            ("srv_a", "srv_b", False),
            ("srv_a,srv_b", "srv_b", True),
            # Set but empty is a subagent allowed nothing, not an unlimited one.
            ("", "srv_a", False),
            # A list of names, not a string to search in.
            ("srv_ab", "srv_a", False),
            # The limit narrows the workspace's set and never widens it.
            ("srv_c", "srv_c", False),
        ],
    )
    def test_a_call_is_refused_outside_the_limit(
        self, monkeypatch, names, limit, server, allowed
    ):
        if limit is not None:
            for name in names:
                monkeypatch.setenv(name, limit)

        if allowed:
            client._require_enabled(server)
        else:
            with pytest.raises(RuntimeError, match=f"'{server}'"):
                client._require_enabled(server)

    def test_the_shared_daemon_never_inherits_the_limit(self, monkeypatch, tmp_path):
        """The daemon serves every agent on the computer, so a limit it
        inherited from the subagent that started it would bind the others."""
        package = tmp_path / client._LAYOUT["INTERNAL_SRC_DIR"] / client._SUPERVISOR_PACKAGE
        package.mkdir(parents=True)
        (package / "daemon.py").write_text("")
        monkeypatch.setattr(client, "_WORK_DIR", str(tmp_path))
        monkeypatch.setattr(client, "_INTERNAL_ROOT", str(tmp_path / "_internal"))
        started: list[dict[str, str]] = []
        monkeypatch.setattr(client, "_socket_alive", lambda path: bool(started))
        monkeypatch.setattr(
            client.subprocess, "Popen", lambda *args, env, **kwargs: started.append(env)
        )
        monkeypatch.setenv(ENV, "srv_a")
        monkeypatch.setenv(PREVIOUS, "srv_a")
        monkeypatch.setenv("LANGALPHA_PLACEHOLDER_KEPT", "1")

        assert client._start_supervisor(str(tmp_path / "daemon.sock")) is True

        (env,) = started
        assert ENV not in env
        assert PREVIOUS not in env
        assert env["LANGALPHA_PLACEHOLDER_KEPT"] == "1"


async def _passthrough_runtime_call(func, *args, **kwargs):
    for retry_kwarg in (
        "retry_policy",
        "allow_reconnect",
        "retries",
        "initial_delay_s",
        "total_timeout",
    ):
        kwargs.pop(retry_kwarg, None)
    return await func(*args, **kwargs)


@pytest.fixture
def runtime():
    fake = AsyncMock(spec=SandboxRuntime)
    fake.working_dir = WORK_DIR
    fake.fetch_working_dir = AsyncMock(return_value=WORK_DIR)
    fake.exec = AsyncMock(return_value=ExecResult("", "", 0))
    fake.upload_file = AsyncMock()
    return fake


@pytest.fixture
def sandbox(runtime):
    from harness.core.sandbox.sandbox import Sandbox

    config = CoreConfig(
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
        security=SecurityConfig(),
        mcp=MCPConfig(),
        logging=LoggingConfig(),
        filesystem=FilesystemConfig(),
    )
    with patch("harness.core.sandbox.sandbox.create_provider"):
        box = Sandbox(config=config)
    box.provider = AsyncMock(spec=SandboxProvider)
    box.runtime = runtime
    box._work_dir = WORK_DIR
    box._runtime_call = AsyncMock(side_effect=_passthrough_runtime_call)
    box.aread_file_text = AsyncMock(return_value="")
    return box


def _launch_env(runtime) -> dict[str, str]:
    """What a job's wrapper starts with: the launch's export, before its exec."""
    (script, *_) = [
        c.args[0] for c in runtime.exec.await_args_list if "MCP_TRACE_FILE=" in c.args[0]
    ]
    words = re.search(r"\( export ([^;]*); exec ", script).group(1)
    return dict(word.split("=", 1) for word in shlex.split(words))


LIMITS = [
    (None, None),
    (frozenset({"srv_b", "srv_a"}), "srv_a,srv_b"),
    (frozenset(), ""),
]
LIMIT_IDS = ["unlimited", "two-servers", "none-allowed"]


class TestTheExport:
    """What a limited subagent's tools put in the environment its code starts
    with, from the tool down: a link that drops it lifts the limit silently."""

    @pytest.mark.parametrize(("allowed", "exported"), LIMITS, ids=LIMIT_IDS)
    @pytest.mark.asyncio
    async def test_execute_code(self, sandbox, runtime, allowed, exported):
        tool = create_execute_code_tool(SandboxBackend(sandbox), None, allowed_servers=allowed)

        await invoked(tool, code="print(1)")

        env = _launch_env(runtime)
        # The earlier name alone, which a client of either release reads.
        assert (env.get(PREVIOUS), ENV in env) == (exported, False)

    @pytest.mark.parametrize(("allowed", "exported"), LIMITS, ids=LIMIT_IDS)
    @pytest.mark.asyncio
    async def test_bash(self, sandbox, runtime, allowed, exported):
        tool = create_execute_bash_tool(SandboxBackend(sandbox), allowed_servers=allowed)

        await invoked(tool, command="pwd")

        env = _launch_env(runtime)
        # The earlier name alone, which a client of either release reads.
        assert (env.get(PREVIOUS), ENV in env) == (exported, False)
