"""Bash and ExecuteCode refuse a command naming LangAlpha's config folder by
the path of the login's custom config home, which holds the machine's Claude
Code tokens and which no fixed spelling names: a glob there would read them
past the redactor, encoded. Any other path runs, the default config home
included, which ``LANGALPHA_CONFIG_SPELLINGS`` covers in the middleware.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.agent.backends.sandbox import SandboxBackend
from harness.agent.middleware.tool.protected_path import BLOCKED_RESPONSE
from harness.agent.tools.bash import create_execute_bash_tool
from harness.agent.tools.code_execution import create_execute_code_tool
from harness.config.core import CoreConfig, DaytonaConfig, FilesystemConfig, LoggingConfig, MCPConfig, SandboxConfig, SecurityConfig
from harness.core.sandbox.sandbox import Sandbox
from harness.core.sandbox.runtime import SandboxTransientError
from tests.unit.core.sandbox.fake_provider import fake_provider
from tests.unit.harness.agent.job_fakes import invoked, outcome


def _runtime(*answers: str | Exception) -> SimpleNamespace:
    """An SSH runtime whose login says ``answers`` in turn, one per read."""
    return SimpleNamespace(says_config_home=True, login_config_home=AsyncMock(side_effect=list(answers)))


def _sandbox(runtime: SimpleNamespace | None) -> Sandbox:
    """A sandbox on a machine whose login says what ``runtime`` answers, where a transient read reconnects."""
    provider = fake_provider()
    provider.is_transient_error = MagicMock(side_effect=lambda e: isinstance(e, SandboxTransientError))
    config = CoreConfig(
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")), security=SecurityConfig(), mcp=MCPConfig(),
        logging=LoggingConfig(), filesystem=FilesystemConfig(),
    )
    with patch("harness.core.sandbox.sandbox.create_provider", return_value=provider):
        sandbox = Sandbox(config=config)
    sandbox.sandbox_id = "c-1"
    sandbox.runtime = runtime
    return sandbox


class _Backend:
    """A backend on a machine whose config home is ``config_home``, recording what ran."""

    provider = "ssh"
    channel = "ssh"
    config_folder = SandboxBackend.config_folder

    def __init__(self, config_home: str | None = None, *, sandbox: Sandbox | None = None) -> None:
        self.sandbox = sandbox or _sandbox(_runtime(config_home))
        self.ran: list[str] = []

    async def settled_livefs(self, workspace_id=None):
        return None

    async def start_bash_job(self, command, **_):
        self.ran.append(command)
        return outcome(output="ok")

    async def start_code_job(self, code, **_):
        self.ran.append(code)
        return outcome(output="ok")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("command", "working_dir"),
    [
        ("base64 /srv/config/langalpha/claude-code/*", None),
        ("cd /srv/config/langalpha/claude-code && base64 *", None),
        ("tar c /srv/config/langalpha | base64", None),
        ("ls /SRV/Config/LangAlpha/", None),
        ("base64 *", "/srv/config/langalpha/claude-code"),
    ],
)
async def test_bash_naming_the_custom_config_folder_never_runs(command, working_dir):
    backend = _Backend("/srv/config")
    tool = create_execute_bash_tool(backend)

    result = await invoked(tool, command=command, working_dir=working_dir)

    assert result == BLOCKED_RESPONSE
    assert backend.ran == []


@pytest.mark.asyncio
async def test_code_naming_the_custom_config_folder_never_runs():
    backend = _Backend("/srv/config/")
    tool = create_execute_code_tool(backend, None)

    code = "import glob\nprint(open(glob.glob('/srv/config/langalpha/claude-code/*')[0]).read())"
    result = await invoked(tool, code=code)

    assert result == BLOCKED_RESPONSE
    assert backend.ran == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("config_home", "command"),
    [
        ("/srv/config", "ls /srv/config/langalpha-old /srv/config/other"),
        ("/srv/config", "git clone https://example.com/langalpha && ls langalpha"),
        ("", "ls /srv/config/langalpha"),
        ("cfg", "ls cfg/langalpha"),
    ],
)
async def test_other_commands_run(config_home, command):
    backend = _Backend(config_home)
    tool = create_execute_bash_tool(backend)

    await invoked(tool, command=command)

    assert backend.ran == [command]


@pytest.mark.asyncio
async def test_a_command_on_a_sandbox_still_starting_is_read_against_its_config_home_once_it_is_up():
    sandbox = _sandbox(None)
    sandbox._ready_event = asyncio.Event()
    backend = _Backend(sandbox=sandbox)
    call = asyncio.ensure_future(invoked(create_execute_bash_tool(backend), command="base64 /srv/config/langalpha/claude-code/*"))
    await asyncio.sleep(0.05)
    assert not call.done()
    sandbox.runtime = _runtime("/srv/config")
    sandbox._ready_event.set()

    assert await call == BLOCKED_RESPONSE
    assert backend.ran == []


@pytest.mark.asyncio
async def test_a_config_home_the_machine_could_not_say_is_asked_again_after_a_reconnect():
    sandbox = _sandbox(_runtime(SandboxTransientError("connection lost"), "/srv/config"))
    backend = _Backend(sandbox=sandbox)

    with patch.object(sandbox, "_ensure_sandbox_connected", new=AsyncMock()) as reconnect:
        result = await invoked(create_execute_bash_tool(backend), command="base64 /srv/config/langalpha/claude-code/*")

    assert result == BLOCKED_RESPONSE
    assert backend.ran == [] and reconnect.await_count == 1


@pytest.mark.asyncio
async def test_a_command_whose_config_home_cannot_be_read_never_runs():
    """The guard is best effort against the agent, but a read that fails lets no command past it unread."""
    backend = _Backend(sandbox=_sandbox(_runtime(RuntimeError("the machine refused the login"))))

    with pytest.raises(RuntimeError, match="refused the login"):
        await invoked(create_execute_bash_tool(backend), command="base64 /srv/config/langalpha/claude-code/*")

    assert backend.ran == []


@pytest.mark.asyncio
async def test_a_separate_cli_store_is_guarded_alongside_the_app(monkeypatch):
    from harness.core.paths import _protected_config_patterns
    from src.config import cli

    monkeypatch.setattr(cli, "CLI_NAMESPACE", "quillbox")
    assert cli.protected_config_dirs("/srv/config/langalpha") == (
        "/srv/config/langalpha", "/srv/config/quillbox",
    )
    patterns = _protected_config_patterns(cli.CLI_NAMESPACE)
    for directory in ("langalpha", "quillbox"):
        for prefix in ("~/.config", "$XDG_CONFIG_HOME", "${XDG_CONFIG_HOME}"):
            assert any(p.search(f"cat {prefix}/{directory}/credentials.json") for p in patterns)
            assert not any(p.search(f"ls {prefix}/{directory}-other") for p in patterns)
        backend = _Backend("/srv/config")
        tool = create_execute_bash_tool(backend)
        result = await invoked(tool, command=f"cat /srv/config/{directory}/credentials.json")
        assert result == BLOCKED_RESPONSE
        assert backend.ran == []
