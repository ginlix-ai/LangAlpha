"""Mock aiodocker objects for the Docker provider's tests.

``make_mock_container`` is a container whose ``show`` answers its info,
``make_exec_mock`` one exec's output and exit code, and ``Forwarders`` the
execs a container's preview forwarders answer. ``stub_sandbox_network``
stands in for the sandbox network and the server's gateway, which a mocked
daemon has no API for.
"""

from __future__ import annotations

import asyncio
import itertools
import shlex
from unittest.mock import AsyncMock, MagicMock

import pytest

from harness.core.sandbox.providers import docker as docker_provider
from harness.core.sandbox.providers._docker_network import SANDBOX_NETWORK


def stub_sandbox_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """The network exists and the server has no gateway. A network's own
    tests call the real ``_ensure_sandbox_network``, the gateway's
    ``_server_gateway``."""
    monkeypatch.setattr(
        docker_provider,
        "_ensure_sandbox_network",
        AsyncMock(return_value=SANDBOX_NETWORK),
    )
    monkeypatch.setattr(docker_provider, "_server_gateway", AsyncMock(return_value=None))


def make_mock_container(
    *,
    status: str = "running",
    container_id: str = "abc123",
    mounts: list | None = None,
) -> MagicMock:
    """Build a mock aiodocker DockerContainer."""
    container = MagicMock()
    container.start = AsyncMock()
    container.stop = AsyncMock()
    container.delete = AsyncMock()
    container.put_archive = AsyncMock()

    # show() returns container info dict
    container_info = {
        "State": {"Status": status},
        "Id": container_id,
        "Config": {"WorkingDir": "/home/workspace", "Env": []},
        "Mounts": mounts or [],
    }
    container._container = container_info
    container.show = AsyncMock(return_value=container_info)

    return container


def make_exec_mock(output: str = "", exit_code: int = 0) -> MagicMock:
    """Build a mock exec object matching the aiodocker exec API."""
    msg = MagicMock()
    msg.data = output.encode("utf-8")
    # The output then end-of-stream, again on every exec: one mock often
    # answers several execs.
    reads = itertools.cycle([msg, None])

    stream = AsyncMock()
    stream.read_out = AsyncMock(side_effect=lambda: next(reads))

    exec_obj = MagicMock()
    # exec_obj.start() returns an async context manager
    ctx_mgr = AsyncMock()
    ctx_mgr.__aenter__ = AsyncMock(return_value=stream)
    ctx_mgr.__aexit__ = AsyncMock(return_value=False)
    exec_obj.start = MagicMock(return_value=ctx_mgr)
    exec_obj.inspect = AsyncMock(return_value={"ExitCode": exit_code})

    return exec_obj


def exec_command(*args, **kwargs) -> str:
    """The command an exec was asked to run, without the wrapper that names
    its process group."""
    cmd = kwargs.get("cmd", args[0] if args else None)
    command = cmd[-1] if isinstance(cmd, list) else str(cmd)
    if command.startswith("set -m; { bash -c "):
        # set -m; { bash -c <leader> stream <command> 2>&3 3>&- & } ...
        return shlex.split(command.split(" 2>&3 3>&- & }")[0])[7]
    return command


class Forwarders:
    """A container's preview forwarders, answering the runtime's execs.

    ``listening`` maps a port to the target its forwarder serves (None for a
    listener that is no forwarder), ``starting`` a port with a forwarder not
    yet listening to that forwarder's target; one in ``comes_up`` listens once
    a probe waits for it. A started forwarder listens for its target unless
    ``stolen`` names the port: another setup's forwarder then binds it first.
    """

    def __init__(
        self,
        listening=None,
        starting=None,
        stolen=None,
        never_listens=False,
        comes_up=(),
    ):
        self.listening: dict[int, int | None] = dict(listening or {})
        self.starting: dict[int, int | None] = dict(starting or {})
        self.stolen: dict[int, int] = dict(stolen or {})
        self.never_listens = never_listens
        self.comes_up = set(comes_up)
        self.commands: list[str] = []
        self.started: list[tuple[int, int]] = []

    async def exec(self, *args, **kwargs):
        cmd = exec_command(*args, **kwargs)
        self.commands.append(cmd)
        # A real exec yields, which is where concurrent setups interleave.
        await asyncio.sleep(0)
        if cmd.startswith("python3 ") and "/proc/net/tcp" in cmd:
            words = shlex.split(cmd)
            args = words[words.index("-c") + 2 :]
            if args[:1] == ["--wait"]:
                waited = int(args[1])
                if waited in self.comes_up and waited in self.starting:
                    self.listening[waited] = self.starting.pop(waited)
                args = args[2:]
            ports = [int(a) for a in args]
            rows = []
            for port in ports:
                if port in self.listening:
                    target = self.listening[port]
                    rows.append(f"{port} listen {'-' if target is None else target}")
                elif port in self.starting:
                    target = self.starting[port]
                    rows.append(f"{port} starting {'-' if target is None else target}")
                else:
                    rows.append(f"{port} free -")
            return make_exec_mock("\n".join(rows) + "\n")
        if "nohup" in cmd:
            port = int(cmd.split("TCP-LISTEN:")[1].split(",")[0])
            target = int(cmd.split("TCP:localhost:")[1].split()[0])
            self.started.append((port, target))
            if port in self.stolen:
                self.listening[port] = self.stolen[port]
            elif not self.never_listens:
                self.listening[port] = target
            return make_exec_mock("12345\n")
        return make_exec_mock("")
