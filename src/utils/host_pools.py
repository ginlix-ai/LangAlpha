"""One connection pool per hostname, for requests dialled at a pinned address.

A pinned request (:meth:`src.utils.egress_guard.PinnedTarget.pinned_kwargs`,
:class:`src.utils.guarded_fetch.GuardedAsyncTransport`) names the validated IP
in its URL and carries the hostname only as the ``Host`` header and the TLS
``sni_hostname`` extension. httpcore keys a pool's connections by the URL's
origin (scheme, host, port), so one pool per hostname keeps a connection
reused only for the name it was opened and verified for.

:class:`HostPoolTransport` (httpx) and :class:`HostPoolTransport2` (httpx2)
send each request through the pool for its hostname (:func:`pool_name`), so a
connection is only ever reused for the name it was opened and verified for,
and keep-alive still works within a name. The pool settings (``limits`` included) apply per
hostname. Past ``max_hosts`` names, the least recently used pools with no
response open are closed, which closes only their idle connections. A pool
with no response open for its keep-alive expiry is closed too: httpcore drops
an expired connection only when its own pool is next used, so a hostname
fetched once would otherwise hold its sockets, server-closed ones included,
for as long as the transport lives.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from typing import Any

import httpx
import httpx2

__all__ = ["HostPoolTransport", "HostPoolTransport2", "pool_name"]

#: Hostnames whose pools are kept once idle. Past it the least recently used
#: idle pool is closed; a pool with a response still open is never closed.
MAX_HOSTS = 256


def pool_name(request: httpx.Request | httpx2.Request) -> tuple[str, str]:
    """What a connection serves: the name its TLS session is verified for
    (the SNI extension, else the URL's host) and the ``Host`` it is sent
    under, which picks the site on a plain-http connection."""
    tls_name = request.extensions.get("sni_hostname") or request.url.host or ""
    return tls_name.lower(), (request.headers.get("host") or "").lower()


def _host_pool_class(hx: Any) -> type:
    """The transport for one httpx line (``httpx`` or ``httpx2``), whose
    request, response and transport types it must use."""

    class _Released(hx.AsyncByteStream):
        """A response body that hands its pool back once closed."""

        def __init__(self, inner: Any, release: Any) -> None:
            self._inner = inner
            self._release = release

        async def __aiter__(self):
            async for chunk in self._inner:
                yield chunk

        async def aclose(self) -> None:
            try:
                await self._inner.aclose()
            finally:
                self._release()

    class _Pool:
        def __init__(self, transport: Any) -> None:
            self.transport = transport
            self.open = 0
            self.expiry: asyncio.TimerHandle | None = None

    class HostPoolTransport(hx.AsyncBaseTransport):
        """``AsyncHTTPTransport`` with one pool per hostname (see the module
        docstring). Takes ``AsyncHTTPTransport``'s arguments; the TLS context
        they describe is built once and shared by every pool."""

        def __init__(
            self, *, max_hosts: int = MAX_HOSTS, **transport_kwargs: Any
        ) -> None:
            verify = transport_kwargs.pop("verify", True)
            cert = transport_kwargs.pop("cert", None)
            transport_kwargs["verify"] = hx.create_ssl_context(
                verify=verify,
                cert=cert,
                trust_env=transport_kwargs.get("trust_env", True),
            )
            self._kwargs = transport_kwargs
            self._max_hosts = max_hosts
            self._keepalive_expiry = transport_kwargs.get(
                "limits", hx.Limits()
            ).keepalive_expiry
            self._pools: OrderedDict[tuple[str, str], _Pool] = OrderedDict()
            self._closing: set[asyncio.Task] = set()

        def transport_for(self, request: Any) -> Any:
            """The ``AsyncHTTPTransport`` that sends ``request``."""
            return self._pool(pool_name(request)).transport

        def _pool(self, name: tuple[str, str]) -> _Pool:
            pool = self._pools.get(name)
            if pool is None:
                pool = self._pools[name] = _Pool(hx.AsyncHTTPTransport(**self._kwargs))
            self._pools.move_to_end(name)
            return pool

        async def handle_async_request(self, request: Any) -> Any:
            name = pool_name(request)
            pool = self._pool(name)
            # Counted before anything awaits, so another request's trim never
            # closes the pool this one is about to send on.
            pool.open += 1
            if pool.expiry is not None:
                pool.expiry.cancel()
                pool.expiry = None
            released = False

            def release() -> None:
                nonlocal released
                if not released:
                    released = True
                    pool.open -= 1
                    if pool.open == 0:
                        self._expire_later(name, pool)
                        # Pools past the cap that were kept for their open
                        # responses are trimmed as those responses close.
                        self._trim()

            try:
                self._trim()
                response = await pool.transport.handle_async_request(request)
            except BaseException:
                release()
                raise
            response.stream = _Released(response.stream, release)
            return response

        def _trim(self) -> None:
            # Popped before closing, with no await between the check and the
            # pop, so no request can start on a pool being closed.
            for name in list(self._pools):
                if len(self._pools) <= self._max_hosts:
                    return
                pool = self._pools.get(name)
                if pool is not None and pool.open == 0:
                    del self._pools[name]
                    if pool.expiry is not None:
                        pool.expiry.cancel()
                        pool.expiry = None
                    self._close_later(pool)

        def _close_later(self, pool: _Pool) -> None:
            # In a task of its own, which a cancelled request does not cut
            # short, kept until done so ``aclose`` can wait for it.
            task = asyncio.ensure_future(pool.transport.aclose())
            self._closing.add(task)
            task.add_done_callback(self._closing.discard)

        def _expire_later(self, name: tuple[str, str], pool: _Pool) -> None:
            if self._keepalive_expiry is None:
                return
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return
            pool.expiry = loop.call_later(
                self._keepalive_expiry, self._expire, name, pool
            )

        def _expire(self, name: tuple[str, str], pool: _Pool) -> None:
            # Every connection in it has been idle for the keep-alive expiry,
            # so httpcore would not reuse one; popped before the close, as in
            # _trim, so no request starts on it.
            pool.expiry = None
            if pool.open or self._pools.get(name) is not pool:
                return
            del self._pools[name]
            self._close_later(pool)

        async def aclose(self) -> None:
            pools, self._pools = list(self._pools.values()), OrderedDict()
            for pool in pools:
                if pool.expiry is not None:
                    pool.expiry.cancel()
                await pool.transport.aclose()
            # The pools a trim or an expiry took out are closing in tasks of
            # their own; this returns once they are closed too.
            if self._closing:
                await asyncio.gather(*self._closing, return_exceptions=True)

    return HostPoolTransport


HostPoolTransport = _host_pool_class(httpx)
HostPoolTransport2 = _host_pool_class(httpx2)
