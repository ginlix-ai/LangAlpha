"""One connection pool for clients that are built per call.

An httpx client that is opened for a request and dropped takes its connection
with it, so the next one pays for TCP and TLS again. Clients built on one
:class:`SharedTransport` (httpx) or :class:`SharedTransport2` (httpx2) send
through the same pool instead. Each keeps its own headers, cookies and hooks,
so nothing of one caller's crosses to another's.
"""

from __future__ import annotations

import asyncio
import socket
import threading
import urllib.request
from typing import Any

import httpx
import httpx2

__all__ = ["KEEPALIVE_EXPIRY_S", "SharedTransport", "SharedTransport2", "proxied"]

#: Seconds an idle connection is kept. httpx's own 5 is shorter than most
#: pauses between two calls; gateways commonly drop an idle connection after 60.
KEEPALIVE_EXPIRY_S = 50.0


def _give_up_when_dead(after: int) -> list[tuple[int, int, int]]:
    """Socket options that end a connection on which nothing was acknowledged
    for ``after`` seconds. Its probes are answered while a reply is only slow."""
    options = [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)]
    for name, value in (
        ("TCP_KEEPIDLE", after // 3),
        ("TCP_KEEPALIVE", after // 3),  # the same on macOS
        ("TCP_KEEPINTVL", after // 6),
        ("TCP_KEEPCNT", 4),
        ("TCP_USER_TIMEOUT", after * 1000),
    ):
        if hasattr(socket, name):
            options.append((socket.IPPROTO_TCP, getattr(socket, name), value))
    return options


def proxied() -> bool:
    """Whether the environment names a proxy. httpx reads it only for a client
    given no transport, so such a client has to be left without one."""
    return not {"http", "https", "all"}.isdisjoint(urllib.request.getproxies())


def _shared_transport_class(hx: Any) -> type:
    """The transport for one httpx line (``httpx`` or ``httpx2``), whose
    request and transport types it must use."""

    class SharedTransport(hx.AsyncBaseTransport):
        """One pool per event loop, since a connection belongs to the loop that
        opened it. Closing a client leaves the pool open: others send on it.

        HTTP/1.1, where a request that times out takes its connection with it;
        on HTTP/2 a dead connection would go on failing every caller. Open
        connections are not capped, as they were not across separate clients.

        The far end may close a kept connection just as a request goes out on
        it. The caller's own retries cover that, as they do for a client that
        sends twice: only it knows whether its request may be sent again.

        It can also die without a word: a laptop changes network, a router
        forgets it. A request on one would wait out the caller's read timeout,
        ten minutes for a model call, so it is given up after ``dead_after``
        seconds of silence from the network.
        """

        def __init__(self, *, max_idle: int, dead_after: int) -> None:
            self._max_idle = max_idle
            self._dead_after = dead_after
            self._ssl_context: Any = None
            self._pools: dict[asyncio.AbstractEventLoop, Any] = {}
            self._opening = threading.Lock()  # loops may run in threads of their own

        def _open_pool(self) -> Any:
            if self._ssl_context is None:
                self._ssl_context = hx.create_ssl_context()
            return hx.AsyncHTTPTransport(
                verify=self._ssl_context,
                limits=hx.Limits(
                    max_connections=None,
                    max_keepalive_connections=self._max_idle,
                    keepalive_expiry=KEEPALIVE_EXPIRY_S,
                ),
                socket_options=_give_up_when_dead(self._dead_after),
            )

        async def handle_async_request(self, request: Any) -> Any:
            loop = asyncio.get_running_loop()
            pool = self._pools.get(loop)
            if pool is None:
                with self._opening:
                    # An idle connection holds its loop, so one that has closed
                    # goes only once its pool is let go.
                    for old in [old for old in self._pools if old.is_closed()]:
                        del self._pools[old]
                    pool = self._pools[loop] = self._open_pool()
            return await pool.handle_async_request(request)

        async def aclose(self) -> None:
            pass

    return SharedTransport


SharedTransport = _shared_transport_class(httpx)
SharedTransport2 = _shared_transport_class(httpx2)
