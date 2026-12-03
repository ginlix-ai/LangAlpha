"""Telling a credential kind its credential was refused.

A vendor may refuse a lapsed credential with a 401 or 403, or inside an
answer that is otherwise normal. Either way the call's own reply goes to the
sandbox as it came, and the kind is told apart from it
(``CredentialKind.invalidate``), with the version the call carried, so the
call after it is refused before any dial rather than spent on a credential
the vendor no longer takes.

The computer writes the frame, so neither signal is taken at its word. Only
a ``tools/call`` reply is judged. A 401 or 403 is first asked again with a
frame the relay writes itself (``initialize``, the same credential, the same
pinned address), and only a second refusal invalidates: a frame shaped to
draw a 403 that has nothing to do with the credential (a gateway rule, a
tool the account may not use) draws none from that probe.

Every such check runs apart from the call, under a time limit, once at a
time for one credential (user, server, version).
"""

from __future__ import annotations

import asyncio
import json
import logging
import itertools
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING

import httpx
from mcp.types import LATEST_PROTOCOL_VERSION

from src.server.services.egress.builtin_parts import (
    REFUSAL_SCAN_BYTES,
    Caller,
    Credential,
    CredentialKind,
)

if TYPE_CHECKING:
    from src.server.services.egress.relay import PreparedRelay

logger = logging.getLogger(__name__)

#: How long one check may run: a probe and the kind's own write.
CHECK_TIMEOUT_S = 15.0
#: How long shutdown waits for checks under way before cancelling them.
DRAIN_TIMEOUT_S = 2.0

# The checks under way, by what they are about, so a burst of refused calls
# with one credential runs one; held, too, so none is collected before it
# ends. Execution context only: losing one costs a later call refused again.
_running: dict[tuple[str, ...], asyncio.Task[None]] = {}
_judgements = itertools.count()


def _invalidation(caller: Caller, version: str | None) -> tuple[str, ...]:
    # One check of one credential at a time, whichever signal started it.
    return ("invalidate", caller.user_id, caller.server_name, str(version))


def _detach(key: tuple[str, ...], work: Callable[[], Awaitable[None]], what: str) -> None:
    """Run ``work`` apart from the request, unless the same check is under
    way, bounded by ``CHECK_TIMEOUT_S``; a failure is logged by type."""
    if key in _running:
        return

    async def _bounded() -> None:
        try:
            async with asyncio.timeout(CHECK_TIMEOUT_S):
                await work()
        except TimeoutError:
            logger.warning("[egress_relay] %s took over %ss and was dropped", what, CHECK_TIMEOUT_S)
        except Exception as e:  # noqa: BLE001 - the reply has gone; this is a log line
            # By type alone: a kind's error may quote what it read.
            logger.warning("[egress_relay] %s failed (%s)", what, type(e).__name__)

    task = asyncio.ensure_future(_bounded())
    _running[key] = task
    task.add_done_callback(lambda done: _running.pop(key, None) if _running.get(key) is done else None)


async def drain(timeout: float = DRAIN_TIMEOUT_S) -> None:
    """At shutdown: let the checks under way finish for a moment, then
    cancel the rest. A check cut short costs one call refused again by the
    vendor, which starts it over in the next process, so shutdown does not
    wait on a slow vendor or a slow pack."""
    tasks = list(_running.values())
    if not tasks:
        return
    _, pending = await asyncio.wait(tasks, timeout=timeout)
    for task in pending:
        task.cancel()
    await asyncio.gather(*pending, return_exceptions=True)


def _kind_of(prepared: PreparedRelay) -> tuple[CredentialKind, Caller] | None:
    platform, caller = prepared.platform, prepared.caller
    if platform is None or caller is None or platform.kind is None:
        return None
    if platform.kind.invalidate is None:
        return None
    return platform.kind, caller


def _invalidating(
    kind: CredentialKind, caller: Caller, version: str | None, why: str
) -> Callable[[], Awaitable[None]]:
    async def _invalidate() -> None:
        assert kind.invalidate is not None
        await kind.invalidate(caller, version)
        logger.info(
            "[egress_relay] credential of user %s for %r invalidated after %s",
            caller.user_id, caller.server_name, why,
        )

    return _invalidate


_PROBE = json.dumps(
    {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": LATEST_PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": {"name": "credential-check", "version": "1"},
        },
    },
    separators=(",", ":"),
).encode()


def recheck_refused(prepared: PreparedRelay) -> None:
    """The vendor answered a platform grant's call 401 or 403: ask it again
    with the relay's own ``initialize`` and the same credential, and tell
    the kind only if that is refused too."""
    found = _kind_of(prepared)
    if found is None:
        return
    kind, caller = found
    version = prepared.credential.version
    credential = dict(prepared.credential.headers)
    target = prepared.target

    async def _probe() -> None:
        from src.server.services.egress import relay

        client = relay.get_relay_client()
        url, headers, extensions = target.pinned_kwargs(
            {
                "accept": "application/json, text/event-stream",
                "content-type": "application/json",
                **credential,
            }
        )
        request = client.build_request(
            "POST", url, headers=headers, content=_PROBE, extensions=extensions
        )
        try:
            response = await client.send(request, stream=True)
        except httpx.HTTPError as e:
            logger.info(
                "[egress_relay] could not ask %r again about a refused credential (%s)",
                caller.server_name, type(e).__name__,
            )
            return
        status = response.status_code
        await response.aclose()
        if status not in (401, 403):
            logger.info(
                "[egress_relay] %r refused a call of user %s but not the credential "
                "itself (HTTP %s); left as it is",
                caller.server_name, caller.user_id, status,
            )
            return
        await _invalidating(kind, caller, version, "the vendor refused it twice")()

    _detach(
        _invalidation(caller, version),
        _probe,
        f"checking the credential of user {caller.user_id} for {caller.server_name!r}",
    )


def discovery_refused(
    kind: CredentialKind, server: str, credential: Credential
) -> Callable[[], None] | None:
    """What host discovery calls when ``server`` refuses the credential
    ``kind`` lent it, so the kind stops lending that one."""
    told = kind.discovery_refused
    if told is None:
        return None

    def _refused() -> None:
        _detach(
            ("discovery", server, str(credential.version)),
            lambda: told(credential),
            f"telling the credential kind of {server!r} its lent credential was refused",
        )

    return _refused


class RefusalWatch:
    """A ``tools/call`` reply kept for its kind's ``refused``, up to
    ``REFUSAL_SCAN_BYTES``; past that nothing is kept and nothing judged."""

    __slots__ = ("_caller", "_chunks", "_kind", "_over", "_size", "_version")

    def __init__(self, kind: CredentialKind, caller: Caller, version: str | None) -> None:
        self._kind = kind
        self._caller = caller
        self._version = version
        self._chunks: list[bytes] = []
        self._size = 0
        self._over = False

    def observe(self, chunk: bytes) -> None:
        if self._over:
            return
        self._size += len(chunk)
        if self._size > REFUSAL_SCAN_BYTES:
            self._over = True
            self._chunks.clear()
            return
        self._chunks.append(chunk)

    def finish(self, status: int | None, *, complete: bool) -> None:
        """Judge the reply apart from the response, once it has all gone
        out: only one that ended normally, and not a 401 or 403, which is
        checked on its own (``recheck_refused``)."""
        body = b"".join(self._chunks)
        self._chunks.clear()
        if self._over or not complete or status is None or status in (401, 403):
            return
        kind, caller, version = self._kind, self._caller, self._version

        async def _judge() -> None:
            assert kind.refused is not None
            if kind.refused(body):
                _detach(
                    _invalidation(caller, version),
                    _invalidating(kind, caller, version, "a refusal in its reply"),
                    f"invalidating the credential of user {caller.user_id} "
                    f"for {caller.server_name!r}",
                )

        # Every reply is judged; only the invalidation is one at a time.
        _detach(
            ("judge", str(next(_judgements))),
            _judge,
            f"judging a reply to user {caller.user_id} from {caller.server_name!r}",
        )


def watch_for(prepared: PreparedRelay) -> RefusalWatch | None:
    """The watch a platform grant's ``tools/call`` reply is fed to, when its
    kind judges replies; None for any other call."""
    if prepared.canonical.method != "tools/call":
        return None
    found = _kind_of(prepared)
    if found is None or found[0].refused is None:
        return None
    kind, caller = found
    return RefusalWatch(kind, caller, prepared.credential.version)
