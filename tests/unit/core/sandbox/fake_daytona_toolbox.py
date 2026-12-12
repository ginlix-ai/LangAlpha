"""A Daytona toolbox answering through the SDK's API client, for tests that fake
the sandbox's ``process``.

The runtime reads exec output and session command logs off the API client's
raw responses, in chunks, rather than through ``process.exec`` and
``process.get_session_command_logs``. ``route_through_toolbox`` puts a client
on a faked ``process`` that answers each call from those two, so a test keeps
faking and asserting on them; ``FakeResponse`` is one raw answer, for a test
of what the reader does with a body, and ``toolbox_process`` a ``process``
that gives it to every call. ``fake_sdk_sandbox`` is a started SDK sandbox
whose ``process`` answers through the toolbox.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from daytona_toolbox_api_client_async import ApiClient


class FakeContent:
    """An aiohttp response's content, handed out ``chunk`` bytes at a time."""

    def __init__(self, body: bytes, chunk: int) -> None:
        self._body = body
        self._chunk = chunk
        self.read_bytes = 0

    async def iter_chunked(self, n: int) -> AsyncIterator[bytes]:
        step = min(n, self._chunk)
        while self.read_bytes < len(self._body):
            piece = self._body[self.read_bytes : self.read_bytes + step]
            self.read_bytes += len(piece)
            yield piece

    async def read(self, n: int = -1) -> bytes:
        end = len(self._body) if n < 0 else self.read_bytes + min(n, self._chunk)
        piece = self._body[self.read_bytes : end]
        self.read_bytes += len(piece)
        return piece


class FakeResponse:
    """An unread aiohttp response."""

    def __init__(self, body: bytes | str, *, status: int = 200, chunk: int = 7) -> None:
        self.status = status
        self.reason = "OK" if status == 200 else "Error"
        self.headers = {"content-type": "application/json"}
        self.content = FakeContent(body.encode() if isinstance(body, str) else body, chunk)
        self.closed = False

    def close(self) -> None:
        self.closed = True


def toolbox_client(**calls: Any) -> SimpleNamespace:
    """A ProcessApi with the given ``*_without_preload_content`` methods and
    the real client that turns an error status into its exception."""
    return SimpleNamespace(api_client=ApiClient(), **calls)


def route_through_toolbox(process: Any) -> Any:
    """Answer the runtime's toolbox calls from ``process.exec`` and
    ``process.get_session_command_logs``, as a test fakes them."""

    async def execute(*, request: Any, _request_timeout: Any = None) -> FakeResponse:
        kwargs: dict[str, Any] = {}
        if request.cwd is not None:
            kwargs["cwd"] = request.cwd
        if request.envs:
            kwargs["env"] = request.envs
        if request.timeout is not None:
            kwargs["timeout"] = request.timeout
        result = await process.exec(request.command, **kwargs)
        return FakeResponse(json.dumps({"exitCode": result.exit_code, "result": result.result}))

    async def logs(
        *, session_id: str, command_id: str, _request_timeout: Any = None
    ) -> FakeResponse:
        result = await process.get_session_command_logs(
            session_id, command_id, request_timeout=_request_timeout
        )
        stdout, stderr = result.stdout or "", result.stderr or ""
        return FakeResponse(
            json.dumps({"output": stdout + stderr, "stdout": stdout, "stderr": stderr})
        )

    process._api_client = toolbox_client(
        execute_command_without_preload_content=execute,
        get_session_command_logs_without_preload_content=logs,
    )
    return process


def toolbox_process(response: FakeResponse) -> SimpleNamespace:
    """A ``process`` whose exec and session command logs both answer *response*."""
    return SimpleNamespace(
        _api_client=toolbox_client(
            execute_command_without_preload_content=AsyncMock(return_value=response),
            get_session_command_logs_without_preload_content=AsyncMock(return_value=response),
        )
    )


def fake_sdk_sandbox() -> AsyncMock:
    """A started Daytona SDK sandbox whose ``exec`` answers ``hello``."""
    sandbox = AsyncMock()
    sandbox.id = "daytona-123"
    sandbox.state = "started"
    sandbox.process.exec = AsyncMock(
        return_value=SimpleNamespace(result="hello", exit_code=0)
    )
    route_through_toolbox(sandbox.process)
    sandbox.fs.upload_file = AsyncMock()
    sandbox.fs.upload_files = AsyncMock()
    sandbox.fs.list_files = AsyncMock(return_value=[])
    sandbox.start = AsyncMock()
    sandbox.stop = AsyncMock()
    sandbox.delete = AsyncMock()
    sandbox.archive = AsyncMock()
    sandbox.get_work_dir = MagicMock(return_value="/home/workspace")
    sandbox.cpu = "2"
    sandbox.memory = "4096"
    sandbox.created_at = "2026-01-01T00:00:00Z"
    sandbox.auto_stop_interval = 3600
    return sandbox
