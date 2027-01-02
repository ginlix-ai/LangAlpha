"""Sandbox egress relay — the only path from a sandbox to an OAuth vendor.

POST /v1/egress/{grant_id}: the sandbox's generated MCP client dials this
route instead of the vendor; the relay authenticates the sandbox (relay JWT —
NEVER the app's user auth, which would let any logged-in browser drive
grants), attaches the vendor bearer host-side, and streams the exchange
through. No vendor token ever exists inside a sandbox in any form.

Deliberately outside the /api namespace: a machine endpoint, with clean
URLs on a dedicated API host (api.example.com/v1/egress/...).

Ships in OSS as an ordinary route: with no EGRESS_RELAY_SECRET configured, or
one shorter than 32 bytes (which also stops the server at start-up), it
answers 503 and is inert.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable
from contextlib import AsyncExitStack

import anyio
import httpx
from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.requests import ClientDisconnect

from src.server.services.egress.errors import RelayError, RelayRejection
from src.server.services.egress.host_arguments import (
    ListingRewrite,
    ListingUnreadable,
    listing_rewrite,
)
from src.server.services.egress.governed_reply import governed_reply
from src.server.services.egress.jsonrpc import (
    MAX_BODY_BYTES,
    JsonRpcRejected,
    canonicalize_request,
)
from src.server.services.egress.limits import (
    SLOT_WAIT_S,
    HeldSlot,
    SharedSlot,
    acquire_slot,
    shared_key_slot,
)
from src.server.services.egress.metering import MeteredCall, admit, paid_meter
from src.server.services.egress.refusal_watch import watch_for
from src.server.services.egress.relay import (
    MAX_RESPONSE_BYTES,
    WALL_CLOCK_S,
    authenticate_relay,
    call_limit,
    log_governed_frame,
    log_org_frame,
    open_upstream,
    prepare_relay,
    sandbox_response_headers,
)
from src.server.services.egress.relay_jwt import CALLER_HOST
from src.utils.guarded_fetch import plain_chunks

logger = logging.getLogger(__name__)

router = APIRouter(tags=["Egress Relay"])


def _reject(e: RelayRejection, *, to_host: bool = False) -> Response:
    headers = {"X-Relay-Error": e.code}
    if e.retry_after is not None:
        headers["Retry-After"] = str(e.retry_after)
    if to_host:
        # The host's client is the MCP SDK's, which reads no header of ours and
        # passes on an error's words only from a JSON-RPC body: anything else
        # reaches the agent as "Server returned an error response".
        message = e.detail if e.detail == e.code else f"{e.detail} [{e.code}]"
        return JSONResponse(
            {"jsonrpc": "2.0", "id": None, "error": {"code": -32603, "message": message}},
            status_code=e.status,
            headers=headers,
        )
    return Response(
        status_code=e.status,
        content=e.detail,
        media_type="text/plain",
        headers=headers,
    )


async def _read_capped_body(request: Request) -> bytes:
    """Buffer the body, refusing anything past the canonical cap.

    Content-Length (when present and parseable) is rejected up front; the
    streaming read then enforces the same bound so a chunked or lying-length
    body can't slip a huge payload into memory. Same 400/"exceeds" contract the
    canonicalizer would raise — only now the bytes are never all held at once.

    A caller that hangs up mid-body is refused rather than left to raise: the
    refusal path is what releases the slot and the upstream connection, and it
    is the difference between one line and an ASGI traceback for a client that
    merely went away.
    """
    cap = MAX_BODY_BYTES
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            declared = int(content_length)
        except ValueError:
            declared = None
        if declared is not None and declared > cap:
            raise RelayRejection(
                400, RelayError.BAD_REQUEST, f"body exceeds {cap} bytes"
            )
    chunks: list[bytes] = []
    total = 0
    try:
        async for chunk in request.stream():
            total += len(chunk)
            if total > cap:
                raise RelayRejection(
                    400, RelayError.BAD_REQUEST, f"body exceeds {cap} bytes"
                )
            chunks.append(chunk)
    except ClientDisconnect:
        raise RelayRejection(
            400, RelayError.BAD_REQUEST, "client closed the request"
        ) from None
    return b"".join(chunks)


def _answers_a_request(raw_body: bytes) -> bool:
    """Whether the host is answering a question a vendor asked mid-call.

    Such a frame holds no slot: the call it answers holds one already and
    waits on it, so a grant whose slots that call and others fill would
    refuse the answer and leave the call to run out the wall clock.
    """
    try:
        return canonicalize_request(raw_body).method is None
    except JsonRpcRejected:
        return False


async def _abandon(
    resources: AsyncExitStack, metered: MeteredCall | None, shared: SharedSlot
) -> None:
    """Release what a call that ended before relaying a reply holds.
    Shielded: a cancellation here (client gone during setup) would otherwise
    skip aclose and leak the slot + connection."""
    with anyio.CancelScope(shield=True):
        await resources.aclose()
        if metered is not None:
            await metered.finish(None, complete=False)
        # The vendor counts only a call it was sent, so the minute does too.
        if metered is None or not metered.dispatch.sent:
            await shared.unspend()


@router.post("/v1/egress/{grant_id}")
async def relay(grant_id: str, request: Request) -> Response:
    # One wall-clock budget covers authenticate-to-last-byte, and the
    # concurrency slot is entered BEFORE the expensive grant read + token
    # decrypt so those run throttled — never after, where a flood would drive
    # unbounded key derivations and DB connections past the limiter.
    loop = asyncio.get_running_loop()
    started = loop.time()
    # Time spent waiting for slots, which the clock does not count: a call
    # that queued still has its whole clock for the rest. Every wait together
    # is at most ``SLOT_WAIT_S`` from the start.
    queued = 0.0
    deadline = started + WALL_CLOCK_S
    resources = AsyncExitStack()

    async def _queue_for(gate, clock):
        """Enter the slot ``gate(budget_s)`` opens, waiting at most what is
        left of ``SLOT_WAIT_S``; the clock is held off while it waits and
        then moved on by the wait."""
        nonlocal queued, deadline
        budget = max(0.0, started + SLOT_WAIT_S - loop.time())
        clock.reschedule(deadline + budget)
        entered = loop.time()
        held = await resources.enter_async_context(gate(budget))
        # Capped: a gate's last Redis try may end a round trip past its
        # cutoff, and that overrun comes out of the call's clock instead.
        queued = min(SLOT_WAIT_S, queued + loop.time() - entered)
        deadline = started + queued + WALL_CLOCK_S
        clock.reschedule(deadline)
        return held

    def _grant_slot(budget: float):
        return acquire_slot(grant_id, budget_s=budget, lane=claims.lane)

    # A paid call's hold, owned from admission: released if the call provably
    # never left, else settled from whatever came back. Its place in a shared
    # key's minute is given back on the same terms.
    metered: MeteredCall | None = None
    shared = SharedSlot()
    to_host = False
    try:
        # A malformed grant id answers the same uniform 404 as an unknown one
        # (the column is a uuid) — never a 500 with a stack trace. Canonicalize,
        # not just validate: the limiter keys Redis by this string while
        # Postgres' uuid cast accepts every spelling (case, hyphens, braces), so
        # a respelled id would otherwise mint itself a fresh rate bucket.
        try:
            grant_id = str(uuid.UUID(grant_id))
        except ValueError:
            raise RelayRejection(404, RelayError.NOT_FOUND)
        try:
            async with asyncio.timeout_at(deadline) as clock:
                # Authenticate first — before the body read and before a slot
                # is taken — so an unauthenticated caller spends neither worker
                # memory nor a concurrency slot. The host's body is read first
                # to see whether it answers a call already holding one.
                claims = authenticate_relay(request.headers.get("authorization"))
                to_host = claims.caller == CALLER_HOST
                if to_host:
                    raw_body = await _read_capped_body(request)
                    slot = (
                        HeldSlot()
                        if _answers_a_request(raw_body)
                        else await _queue_for(_grant_slot, clock)
                    )
                else:
                    slot = await _queue_for(_grant_slot, clock)
                    raw_body = await _read_capped_body(request)
                incoming = dict(request.headers)
                prepared = await prepare_relay(
                    grant_id, claims=claims, raw_body=raw_body, headers=incoming
                )
                # A paid call on a key every user shares waits here for its
                # user's slot and the deployment's minute, before its hold, so
                # a waiting call holds no credits.
                meter = paid_meter(prepared)
                limits = prepared.platform.account.shared_limits if meter is not None else None
                if limits is not None:
                    user_id = prepared.grant["user_id"]
                    shared = await _queue_for(
                        lambda budget: shared_key_slot(limits, user_id, budget_s=budget), clock
                    )
                # Last before sending, after every check of the call itself.
                # From here a failure (the pin, the connect, the wall clock, the
                # caller going away) ends in ``_abandon`` below, which frees
                # the hold only if the request never started out, since the
                # vendor bills a call it received whether or not it answered.
                metered = await admit(prepared, incoming, meter)
                # A built-in's own limit, for the exchange with the vendor
                # alone: everything before it (the grant, the credential, the
                # meter's reads and hold) stays under the fixed clock. The
                # same clock from the same start, the slot waits not counted,
                # only longer or shorter; a limit already spent ends the call
                # here, since the send need not yield to the loop before its
                # bytes go out. The stream below reads ``deadline`` too.
                limit = call_limit(prepared)
                if limit is not None:
                    deadline = started + queued + limit
                    if loop.time() >= deadline:
                        raise TimeoutError
                    clock.reschedule(deadline)
                    await slot.outlast(limit - WALL_CLOCK_S)
                upstream = await open_upstream(
                    prepared,
                    incoming,
                    metered.dispatch if metered else None,
                    metered.ceiling_headers() if metered else None,
                )
                # After the vendor answered, so the one line a governed call writes
                # carries the status rather than only the intent.
                log_governed_frame(prepared, upstream.status_code)
                log_org_frame(prepared, upstream.status_code)
        except TimeoutError:
            raise RelayRejection(
                504, RelayError.WALL_CLOCK, "relay wall clock exceeded"
            )
    except RelayRejection as e:
        await _abandon(resources, metered, shared)
        return _reject(e, to_host=to_host)
    except BaseException:
        await _abandon(resources, metered, shared)
        raise

    complete = False
    # Apart from the meter's buffer, which keeps only a paid call's 200: this
    # keeps any answer of a kind that judges replies, and at most 64 KiB.
    watch = watch_for(prepared, upstream.status_code)
    # A tool list of a server whose host fills some arguments reaches the
    # computer only as read and written out again without them, a JSON body
    # once whole and an SSE event once it ends; a part cut short is not
    # passed on.
    rewrite = listing_rewrite(
        prepared.platform.config if prepared.platform is not None else None,
        prepared.canonical.method,
        upstream.status_code,
        upstream.headers.get("content-type"),
    )

    async def stream() -> AsyncGenerator[bytes, None]:
        nonlocal complete
        # The vendor stream lives INSIDE the generator: starlette runs this
        # (and the finally) whether the exchange completes, the wall clock
        # fires, or the sandbox disconnects mid-stream.
        try:
            aiter = plain_chunks(upstream)
            relayed = 0
            while True:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    logger.warning(
                        "[egress_relay] wall clock cut stream for grant %s",
                        grant_id,
                    )
                    break
                try:
                    chunk = await asyncio.wait_for(
                        aiter.__anext__(), timeout=remaining
                    )
                except StopAsyncIteration:
                    complete = True
                    break
                except TimeoutError:
                    logger.warning(
                        "[egress_relay] wall clock cut stream for grant %s",
                        grant_id,
                    )
                    break
                except httpx.HTTPError as e:
                    # The idle read expiring or the vendor dropping mid-reply.
                    # The status went out already, so the body stops as the
                    # wall clock stops it, rather than the error ending the
                    # response as a server fault. Named by type: a protocol
                    # error can quote the request's headers.
                    logger.warning(
                        "[egress_relay] upstream stream for grant %s ended: %s",
                        grant_id,
                        type(e).__name__,
                    )
                    break
                relayed += len(chunk)
                if relayed > MAX_RESPONSE_BYTES:
                    # Cut the same way the wall clock does: the body simply
                    # stops. Truncation is already a shape both clients handle
                    # (the reply fails to parse and surfaces as a tool error),
                    # so a flood needs no new error code to be diagnosable, and
                    # the response headers went out long before the first byte
                    # arrived — there is no status left to change.
                    logger.warning(
                        "[egress_relay] response cap cut stream for grant %s "
                        "after %d bytes",
                        grant_id,
                        relayed,
                    )
                    break
                if metered is not None:
                    # The cap above bounds what is kept.
                    metered.observe(chunk)
                if watch is not None:
                    watch.observe(chunk)
                if rewrite is not None:
                    if out := await _rewritten(rewrite, rewrite.feed(chunk), grant_id):
                        yield out
                    if rewrite.done:
                        break
                    continue
                yield chunk
            if rewrite is not None and complete:
                if out := await _rewritten(rewrite, rewrite.end(), grant_id):
                    yield out
        finally:
            # Starlette runs this generator inside an anyio cancel scope that
            # re-delivers CancelledError at EVERY await, so an unshielded first
            # close would take the cancellation and skip the slot + connection
            # release — leaking a concurrency slot that never ages out (each new
            # request re-EXPIREs the key) and an upstream connection. Shield so
            # both closes run to completion.
            with anyio.CancelScope(shield=True):
                await upstream.aclose()
                # The slot first: settling is ledger writes, which need not
                # hold up the grant's next call.
                await resources.aclose()
                # Shielded too, and after the bytes went out: the vendor has
                # charged for the call whether or not the sandbox stayed to
                # read all of it.
                if metered is not None:
                    await metered.finish(upstream.status_code, complete=complete)
            # Last, after the slot and the connection are released, so nothing
            # it does can hold either; it only starts work apart from the
            # response.
            if watch is not None:
                watch.finish(upstream.status_code, complete=complete)

    body = stream()
    if rewrite is not None:
        # Held until the reply itself is read, so a list that cannot be read
        # is answered as an error rather than as the vendor's status.
        try:
            primed = await _prime(body, rewrite)
        except ListingUnreadable as e:
            return _reject(
                RelayRejection(502, RelayError.REPLY_UNREADABLE, str(e)), to_host=to_host
            )
        body = _after(primed, body)
    elif prepared.governed is not None:
        body = governed_reply(
            body,
            prepared.governed,
            upstream.headers.get("content-type"),
            (prepared.canonical.frame or {}).get("id"),
            deadline,
        )
    return StreamingResponse(
        body,
        status_code=upstream.status_code,
        headers=sandbox_response_headers(upstream),
    )


async def _rewritten(rewrite: ListingRewrite, step: Awaitable[bytes], grant_id: str) -> bytes:
    """What ``step`` of a rewritten list passes on. Past the reply, what
    cannot be read ends the stream, since the status went out with it;
    before it, the route answers the error."""
    try:
        return await step
    except ListingUnreadable as e:
        if not rewrite.answered:
            raise
        logger.warning(
            "[egress_relay] stopped a tool list for grant %s after its reply: %s", grant_id, e
        )
        rewrite.done = True
        return b""


async def _prime(body: AsyncGenerator[bytes, None], rewrite: ListingRewrite) -> list[bytes]:
    """What ``body`` passes on up to and with the reply."""
    primed: list[bytes] = []
    try:
        async for piece in body:
            primed.append(piece)
            if rewrite.answered:
                break
    except BaseException:
        # A cancellation here would otherwise leave the stream's release to
        # the collector.
        with anyio.CancelScope(shield=True):
            await body.aclose()
        raise
    return primed


async def _after(primed: list[bytes], body: AsyncGenerator[bytes, None]) -> AsyncIterator[bytes]:
    try:
        for piece in primed:
            yield piece
        async for piece in body:
            yield piece
    finally:
        with anyio.CancelScope(shield=True):
            await body.aclose()
