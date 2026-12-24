"""An E2B client and a sandbox whose commands run over scripted envd events.

``e2b_client`` answers the SDK's sandbox and template calls. ``command_sandbox``
is a sandbox whose ``commands.run`` starts the SDK's real
``AsyncCommandHandle`` over the events a script yields (``data_event``,
``end_event``), so a test sees what the runtime reads, when it kills the
command, and how much the handle held.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

from connectrpc.code import Code
from connectrpc.errors import ConnectError
from e2b.envd.process import process_pb
from e2b.sandbox_async.commands.command_handle import AsyncCommandHandle
from protobuf import Oneof


def e2b_info(state: str = "running", left_s: float = 3600) -> SimpleNamespace:
    now = datetime.now(UTC)
    return SimpleNamespace(
        sandbox_id="sbx-1",
        name="langalpha-standard-abc",
        state=SimpleNamespace(value=state),
        started_at=now,
        end_at=now + timedelta(seconds=left_s),
        cpu_count=1,
        memory_mb=1024,
    )


def e2b_client(
    info: SimpleNamespace | None = None, *, template: str = "ready"
) -> SimpleNamespace:
    sandbox_api = SimpleNamespace(
        get_info=AsyncMock(return_value=info or e2b_info()),
        connect=AsyncMock(),
        set_timeout=AsyncMock(),
        pause=AsyncMock(return_value=True),
        kill=AsyncMock(return_value=True),
        create=AsyncMock(),
    )
    template_api = SimpleNamespace(
        get_tags=AsyncMock(return_value=[SimpleNamespace(tag="default", build_id="b1")]),
        get_build_status=AsyncMock(
            return_value=SimpleNamespace(status=SimpleNamespace(value=template))
        ),
        build=AsyncMock(),
    )
    return SimpleNamespace(AsyncSandbox=sandbox_api, AsyncTemplate=template_api)


def data_event(stream: str, chunk: bytes) -> process_pb.StartResponse:
    data = process_pb.ProcessEvent.DataEvent(output=Oneof(stream, chunk))
    return process_pb.StartResponse(event=process_pb.ProcessEvent(event=Oneof("data", data)))


def end_event(exit_code: int, error: str | None = None) -> process_pb.StartResponse:
    fields = {"exit_code": exit_code, "exited": True, "status": "exited"}
    if error is not None:
        fields["error"] = error
    end = process_pb.ProcessEvent.EndEvent(**fields)
    return process_pb.StartResponse(event=process_pb.ProcessEvent(event=Oneof("end", end)))


class FakeCommands:
    """``sandbox.commands`` whose ``run`` starts a real ``AsyncCommandHandle``
    over the events ``script`` yields, given this fake to see a kill by."""

    def __init__(self, script):
        self.script = script
        self.killed = asyncio.Event()
        self.handle: AsyncCommandHandle | None = None
        self.most_chunks_held = 0
        self.run_args: tuple = ()
        self.run_kwargs: dict = {}

    async def run(self, cmd, background=None, **kwargs):
        self.run_args, self.run_kwargs = (cmd,), {"background": background, **kwargs}

        async def kill() -> bool:
            self.killed.set()
            return True

        # As the SDK does, the stream opens, and its start event is read, in
        # the caller's task, under the deadline ``timeout`` sets.
        events = self._watched(kwargs.get("timeout"))
        await anext(events)
        self.handle = AsyncCommandHandle(
            pid=7,
            handle_kill=kill,
            events=events,
            on_stdout=kwargs.get("on_stdout"),
            on_stderr=kwargs.get("on_stderr"),
        )
        return self.handle if background else await self.handle.wait()

    async def _watched(self, timeout: float | None):
        # connectrpc's bound on a whole stream: an ``asyncio.timeout`` entered
        # when the stream opens, so its deadline cancels the task that opened
        # it, and read as DEADLINE_EXCEEDED.
        try:
            async with asyncio.timeout(timeout or None):
                yield None
                async for event in self.script(self):
                    held = len(self.handle._stdout_chunks) + len(self.handle._stderr_chunks)
                    self.most_chunks_held = max(self.most_chunks_held, held)
                    yield event
        except TimeoutError as e:
            raise ConnectError(Code.DEADLINE_EXCEEDED, "Request timed out") from e


def command_sandbox(script) -> SimpleNamespace:
    return SimpleNamespace(commands=FakeCommands(script))
