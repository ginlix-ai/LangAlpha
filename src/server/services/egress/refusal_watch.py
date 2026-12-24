"""Telling a credential kind its credential was refused.

Only the kind judges: a vendor's status says nothing by itself, since a
call's headers carry more than the caller's credential (a key the operator
configured for everyone, say), and only the kind's author knows which one a
vendor's refusal is about. The kind is shown a relayed reply with its status
(``CredentialKind.refused``); the reply goes to the sandbox as it came
either way.

A ``tools/call`` answered 2xx that the kind judges refused is told to it at
once (``CredentialKind.invalidate``), with the version the call carried, so
the next call is refused before any dial. An error status the kind judges
refused, on any method, is not taken at its word, since the computer writes
the frame: the relay asks the vendor again with a frame it writes itself
(``initialize``, the same credential, the same pinned address), and the
kind is told only if it judges that answer refused too. Every method is
watched because a computer whose credential lapsed never gets past its
handshake to a ``tools/call``.

Every such check runs apart from the call, under a time limit, and one
probe and one invalidation at a time for one credential (user, server,
version).
"""

from __future__ import annotations

import asyncio
import inspect
import itertools
import json
import logging
from collections.abc import Awaitable, Callable, Mapping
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
    from src.utils.egress_guard import PinnedTarget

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
    task.add_done_callback(
        lambda done: _running.pop(key, None) if _running.get(key) is done else None
    )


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


def _kind_of(prepared: PreparedRelay) -> tuple[CredentialKind, Caller, str] | None:
    platform, caller = prepared.platform, prepared.caller
    if platform is None or caller is None or platform.kind is None:
        return None
    if platform.kind.refused is None or platform.kind.invalidate is None:
        return None
    return platform.kind, caller, platform.config.auth or ""


# Words whose ``refused`` answered something other than a bool, so the log
# says so once per process rather than once per reply.
_odd_answers: set[str] = set()


def _judged_refused(kind: CredentialKind, word: str, status: int, body: bytes) -> bool:
    """Whether ``kind`` judges this answer refused: only a ``True`` counts,
    since a coroutine or any other truthy answer would invalidate every good
    credential."""
    assert kind.refused is not None
    answer = kind.refused(status, body)
    if answer is True or answer is False:
        return answer
    if inspect.iscoroutine(answer):
        answer.close()
    if word not in _odd_answers:
        _odd_answers.add(word)
        logger.warning(
            "[egress_relay] the credential kind %r judged a reply with a %s, not a "
            "bool; taken as not refused",
            word, type(answer).__name__,
        )
    return False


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


def _probe_frame() -> bytes:
    """The relay's own ``initialize``, naming the deployment as its client
    as every relayed request to a built-in does."""
    from src.server.services.egress.caller_identity import client_info

    return json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": LATEST_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": client_info(None),
            },
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()


def _successful(status: int) -> bool:
    return 200 <= status < 300


async def _read_bounded(response: httpx.Response) -> bytes | None:
    """The probe's answer, or None past ``REFUSAL_SCAN_BYTES``, which the
    kind is never shown, as for a call's."""
    chunks: list[bytes] = []
    size = 0
    async for chunk in response.aiter_bytes():
        size += len(chunk)
        if size > REFUSAL_SCAN_BYTES:
            return None
        chunks.append(chunk)
    return b"".join(chunks)


def _rechecking(
    kind: CredentialKind,
    word: str,
    caller: Caller,
    version: str | None,
    credential: Mapping[str, str],
    target: PinnedTarget,
) -> Callable[[], Awaitable[None]]:
    """Ask the vendor again with the relay's own ``initialize`` and the same
    credential at the same pinned address, and invalidate only if the kind
    judges that answer refused too, whatever its status. ``credential`` is
    every header the call carried but the transport's, its client and its
    caller's identity included, so a vendor that refuses a request naming
    no one is not taken to refuse the credential."""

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
            "POST", url, headers=headers, content=_probe_frame(), extensions=extensions
        )
        try:
            response = await client.send(request, stream=True)
        except httpx.HTTPError as e:
            logger.info(
                "[egress_relay] could not ask %r again about a refused credential (%s)",
                caller.server_name, type(e).__name__,
            )
            return
        try:
            status = response.status_code
            body = await _read_bounded(response)
        finally:
            await response.aclose()
        if body is None or not _judged_refused(kind, word, status, body):
            logger.info(
                "[egress_relay] %r refused a call of user %s but not the credential "
                "itself (HTTP %s); left as it is",
                caller.server_name, caller.user_id, status,
            )
            return
        await _invalidating(kind, caller, version, "the vendor refused it twice")()

    return _probe


def discovery_refused(
    kind: CredentialKind, server: str, credential: Credential
) -> Callable[[int], None] | None:
    """What host discovery calls with the status when ``server`` refuses
    the credential ``kind`` lent it, so the kind can stop lending that one."""
    told = kind.discovery_refused
    if told is None:
        return None

    def _refused(status: int) -> None:
        _detach(
            ("discovery", server, str(credential.version)),
            lambda: told(credential, status),
            f"telling the credential kind of {server!r} its lent credential was refused",
        )

    return _refused


class RefusalWatch:
    """A relayed reply kept for its kind's ``refused``, up to
    ``REFUSAL_SCAN_BYTES``; past that nothing is kept and nothing judged."""

    __slots__ = (
        "_caller", "_chunks", "_credential", "_kind", "_over", "_size", "_target",
        "_version", "_word",
    )

    def __init__(
        self,
        kind: CredentialKind,
        word: str,
        caller: Caller,
        version: str | None,
        credential: Mapping[str, str],
        target: PinnedTarget,
    ) -> None:
        self._kind = kind
        self._word = word
        self._caller = caller
        self._version = version
        self._credential = credential
        self._target = target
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
        out, and only one that ended normally."""
        body = b"".join(self._chunks)
        self._chunks.clear()
        if self._over or not complete or status is None:
            return
        kind, word, caller, version = self._kind, self._word, self._caller, self._version
        credential, target = self._credential, self._target
        what = f"the credential of user {caller.user_id} for {caller.server_name!r}"

        async def _judge() -> None:
            if not _judged_refused(kind, word, status, body):
                return
            # One of each at a time for one credential: a probe under way for
            # an earlier error never holds up a refusal the kind read in an
            # answer, which needs no probe.
            if _successful(status):
                _detach(
                    ("invalidate", caller.user_id, caller.server_name, str(version)),
                    _invalidating(kind, caller, version, "a refusal in its reply"),
                    f"invalidating {what}",
                )
            else:
                _detach(
                    ("probe", caller.user_id, caller.server_name, str(version)),
                    _rechecking(kind, word, caller, version, credential, target),
                    f"checking {what}",
                )

        # Every reply is judged; only what follows is one at a time.
        _detach(
            ("judge", str(next(_judgements))),
            _judge,
            f"judging a reply to user {caller.user_id} from {caller.server_name!r}",
        )


def watch_for(prepared: PreparedRelay, status: int) -> RefusalWatch | None:
    """The watch a platform grant's reply, answered ``status``, is fed to
    when its kind judges replies: any method's error, and a ``tools/call``'s
    2xx. None for a 2xx of any other method, which is never a call's answer."""
    found = _kind_of(prepared)
    if found is None:
        return None
    if _successful(status) and prepared.canonical.method != "tools/call":
        return None
    kind, caller, word = found
    return RefusalWatch(
        kind,
        word,
        caller,
        prepared.credential.version,
        dict(prepared.credential.headers),
        prepared.target,
    )
