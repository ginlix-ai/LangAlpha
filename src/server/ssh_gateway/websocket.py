"""Loopback WebSocket ingress for a TLS proxy on the gateway host.

The SSH listener still owns admission, key verification and login timeouts.
The trusted proxy must replace X-Real-IP with the actual peer address.
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
from collections.abc import Coroutine
from http import HTTPStatus
from typing import TYPE_CHECKING

import asyncssh
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Request

from src.server.ssh_gateway import admission
from src.server.ssh_gateway.login import Login

if TYPE_CHECKING:
    from src.server.ssh_gateway.server import Gateway

_FRAME = 64 * 1024
_STALL = 60
_MAX_CONNECTIONS = 256


def _accept(ws: ServerConnection, request: Request):
    if request.path != "/langalpha/ssh" or "Origin" in request.headers:
        return ws.respond(HTTPStatus.FORBIDDEN, "Invalid helper request\n")
    sources = request.headers.get_all("X-Real-IP")
    try:
        if len(sources) != 1 or "%" in sources[0]:
            raise ValueError
        ipaddress.ip_address(sources[0])
    except ValueError:
        return ws.respond(HTTPStatus.BAD_REQUEST, "Expected a single proxy address\n")
    return None


async def _flush(transport: asyncio.WriteTransport, write: Coroutine):
    """Give a blocked write another interval while its socket queue drains."""
    task = asyncio.create_task(write)
    try:
        # Let the writer enqueue the frame before sampling its buffer.
        await asyncio.sleep(0)
        while not task.done():
            queued = transport.get_write_buffer_size()
            done, _ = await asyncio.wait({task}, timeout=_STALL)
            if not done and transport.get_write_buffer_size() >= queued:
                raise TimeoutError("SSH relay write stalled")
        await task
    except BaseException:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise


async def _copy(
    ws: ServerConnection, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
):
    async def upload():
        async for data in ws:
            if not isinstance(data, bytes):
                await ws.close(1003, "Binary messages required")
                return
            writer.write(data)
            await _flush(writer.transport, writer.drain())

    async def download():
        while data := await reader.read(_FRAME):
            await _flush(ws.transport, ws.send(data))

    tasks = [asyncio.create_task(upload()), asyncio.create_task(download())]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        writer.close()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def listener(port: int, gateway: Gateway, options: asyncssh.SSHServerConnectionOptions):
    # Spend at most a quarter of the file limit on this listener. Each
    # relay holds a client socket and a socket pair. Leave one more socket
    # per relay for upgrades, which start before the relay semaphore.
    budget = admission.unchecked_slots()
    capacity = min(_MAX_CONNECTIONS, budget // 4)
    slots = asyncio.Semaphore(capacity)
    clients: set[ServerConnection] = set()

    class Ingress(ServerConnection):
        def connection_made(self, transport: asyncio.BaseTransport) -> None:
            if len(clients) >= budget - 2 * capacity:
                transport.close()
                return
            clients.add(self)
            super().connection_made(transport)

        def connection_lost(self, exc: Exception | None) -> None:
            if self in clients:
                clients.remove(self)
                super().connection_lost(exc)

    async def relay(ws: ServerConnection):
        if slots.locked():
            await ws.close(1013, "Gateway busy")
            return
        async with slots:
            assert ws.request is not None
            source = ws.request.headers["X-Real-IP"]
            left, right = socket.socketpair()
            left.setblocking(False)
            right.setblocking(False)
            try:
                reader, writer = await asyncio.open_connection(sock=left)
                async with asyncio.TaskGroup() as tasks:
                    tasks.create_task(_copy(ws, reader, writer))
                    try:
                        async with asyncssh.run_server(
                            right,
                            options=options,
                            server_factory=lambda: Login(
                                gateway, dialer=False, machines=True, source=source
                            ),
                        ) as conn:
                            await conn.wait_closed()
                    except (asyncssh.Error, OSError):
                        writer.close()
            except* (ConnectionClosed, OSError):
                pass
            finally:
                left.close()
                right.close()

    return serve(
        relay,
        "127.0.0.1",
        port,
        create_connection=Ingress,
        # Bound the burst accepted before connection_made callbacks run.
        backlog=min(100, max(1, capacity)),
        process_request=_accept,
        compression=None,
        max_size=_FRAME,
        max_queue=8,
        open_timeout=5,
        close_timeout=2,
        ping_interval=None,
        ping_timeout=None,
    )
