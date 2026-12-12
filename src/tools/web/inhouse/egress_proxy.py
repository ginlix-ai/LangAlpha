"""A loopback forward proxy that lets the crawler's engines reach public addresses only.

curl_cffi and the browser tiers resolve names, follow redirects and load
subresources inside their own network stacks, where no Python check sees a
hop. Pointed at this proxy, every connection they open arrives here first, as
a ``CONNECT host:port`` or an absolute-form ``http://`` request. The proxy
resolves the host itself under the policy every host-side egress uses
(``egress_guard.resolve_public_ips``: every address public, none listed as an
exception), refuses it otherwise, and dials the address it checked, so a
resolver that answers differently a moment later (rebinding) is never asked.
The wire, a plain-http connection carrying one request only, is the browser
runtime's proxy's (``proxy_wire``).

An https tunnel carries the engine's own TLS end to end, so the fingerprint
the fetch tiers rely on is unchanged.

One proxy serves one fetch (:func:`egress_proxy`): it binds an ephemeral
loopback port and closes every connection it carried on the way out, so
nothing it opened outlives the fetch.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator

from harness.core.sandbox.browser_runtime import proxy_wire
from src.utils.egress_guard import (
    EgressBlockedError,
    EgressResolutionError,
    resolve_public_ips,
)
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

# How long a request head, or the other side once one side has ended, is awaited.
_IDLE_S = 10.0


class EgressProxy:
    """One running proxy: ``url`` to hand an engine, and ``failure``, why a
    connection it was asked for was not made: ``EgressBlockedError`` for a
    refused address, ``EgressResolutionError`` for a host that did not
    resolve, ``ConnectionRefusedError`` for one that refused the connection.
    A refusal is kept over any other failure, else the first."""

    def __init__(self) -> None:
        self.url = ""
        self.failure: Exception | None = None
        self._connections: set[asyncio.Task] = set()
        # Both ends of every connection carried, closed outright on the way out.
        self._writers: set[asyncio.StreamWriter] = set()

    @property
    def refusal(self) -> EgressBlockedError | None:
        """``failure`` when it is a refused address."""
        failure = self.failure
        if isinstance(failure, EgressBlockedError) and not isinstance(
            failure, EgressResolutionError
        ):
            return failure
        return None

    async def _connect(self, host: str, port: int) -> proxy_wire.Streams | bytes:
        try:
            streams = await proxy_wire.dial(await resolve_public_ips(host, port=port), port)
            self._writers.add(streams[1])
            return streams
        except EgressResolutionError as e:
            self.failure = self.failure or e
            return b"502 Bad Gateway"
        except EgressBlockedError as e:
            if self.refusal is None:
                self.failure = e
            refused(logger, "egress.destination", "crawler connection refused: %s", e, key=host)
            return b"403 Forbidden"
        except (OSError, asyncio.TimeoutError) as e:
            if isinstance(e, ConnectionRefusedError):
                self.failure = self.failure or e
            return b"502 Bad Gateway"

    async def _serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._connections.add(task)
        self._writers.add(writer)
        try:
            await proxy_wire.forward(reader, writer, self._connect, idle_s=_IDLE_S)
        except Exception:
            logger.debug("Crawler egress connection ended with an error", exc_info=True)
        finally:
            writer.close()
            if task is not None:
                self._connections.discard(task)


@contextlib.asynccontextmanager
async def egress_proxy() -> AsyncIterator[EgressProxy]:
    """A proxy on an ephemeral loopback port for the length of the block."""
    proxy = EgressProxy()
    server = await asyncio.start_server(
        proxy._serve, "127.0.0.1", 0, limit=proxy_wire.HEAD_LIMIT
    )
    port = server.sockets[0].getsockname()[1]
    proxy.url = f"http://127.0.0.1:{port}"
    try:
        yield proxy
    finally:
        server.close()
        live = list(proxy._connections)
        for task in live:
            task.cancel()
        await asyncio.gather(*live, return_exceptions=True)
        # The fetch is over, so nothing still buffered is owed to anyone. A
        # graceful close waits for a peer to read it first, and a peer that
        # stopped reading would hold the socket, and with asyncio's loop
        # ``wait_closed``, for as long as it lives. Done by hand: uvloop's
        # Server, which the server runs on, has no ``abort_clients``.
        for writer in proxy._writers:
            writer.transport.abort()
        await server.wait_closed()
