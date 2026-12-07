"""A credential kind: what the egress relay sends a reading service the
operator declares as a built-in MCP server with ``auth: example_reader``.

Each user has a token of their own (``reader_store``), which every call sends
as a bearer. The service lists the same tools for everyone, so its tools are
listed with the newest token not marked refused; until there is one, the
server awaits a credential. When the service answers a call with its
signed-out error, or with a plain 401, that token is marked refused, and the
user's next call is refused before it leaves, with how they renew it. A 401
counts here because the token is the only credential a call carries; it is
marked only once the relay's own probe with that token is refused too. A
token lent to list the tools is marked refused on a 401 the same way, and a
403 is left alone there as on a call: this service answers 403 for what an
account may not do, not for a token it no longer takes.

A kind whose calls also carry a header the operator configured for everyone
(a shared key beside the user's token) leaves statuses alone: a 401 there
may mean the shared key is wrong, and taking it as the user's would mark
every user's good token refused in turn, telling each to sign in again,
which cannot help. Such a kind judges only a marker that names the user's
credential, in a 2xx or in the error's body, and when a token it lent to list
the tools is refused, only stops lending it rather than marking it refused.

What lending for discovery discloses: every worker's boot and background
reconnect list the tools under that one user's token, so the service sees
that user's account on traffic nobody asked for, and may bill or rate-limit
it, and the tool list everyone gets is that account's view. A real kind lends
a service credential where the vendor offers one.

The functions import ``reader_store`` where they run, as a kind's functions
import their readers: the pack's declaration is read where the pack does not
run too.
"""

from __future__ import annotations

import asyncio
import json

from src.server.pack_api.relay import (
    Caller,
    Credential,
    CredentialKind,
    CredentialPending,
    RelayError,
    RelayRejection,
)

#: The JSON-RPC error the reading service answers a call with when the token
#: it was sent is signed out: a code and a reason the service sets, which no
#: argument of the call can put there.
SIGNED_OUT_CODE = -32001
SIGNED_OUT_REASON = "reader_signed_out"


def _missing() -> str | None:
    from src.packs.example.reader_store import STORE_ENV, store_path

    return None if store_path() is not None else f"{STORE_ENV} is not set"


async def _credential_for(caller: Caller) -> Credential:
    from src.packs.example.reader_store import store_path, usable

    path = store_path()
    if path is None:
        raise RelayRejection(
            503, RelayError.SERVER_UNCONFIGURED, "the reading service is not set up here"
        )
    stored = await asyncio.to_thread(usable, path, caller.user_id)
    if stored is None:
        # How the user renews, never the token.
        raise RelayRejection(
            403,
            RelayError.CREDENTIAL_MISSING,
            "they renew it by giving the operator a new reading-service token",
        )
    return Credential(headers={"authorization": f"Bearer {stored.token}"}, version=stored.version)


async def _discovery_headers() -> Credential:
    from src.packs.example.reader_store import newest_usable, store_path

    path = store_path()
    stored = await asyncio.to_thread(newest_usable, path) if path is not None else None
    if stored is None:
        raise CredentialPending("no user has stored a reading-service token yet")
    return Credential(headers={"authorization": f"Bearer {stored.token}"}, version=stored.version)


async def _discovery_refused(lent: Credential, status: int) -> None:
    from src.packs.example.reader_store import invalidate_version, store_path

    path = store_path()
    if status == 401 and path is not None and lent.version is not None:
        await asyncio.to_thread(invalidate_version, path, lent.version)


def _frames(body: bytes) -> list[dict]:
    """The JSON-RPC answers in a reply, whether one JSON body or SSE events."""
    text = body.decode("utf-8", "replace")
    payloads = [text] if text.lstrip().startswith("{") else [
        line[5:].strip() for line in text.splitlines() if line.startswith("data:")
    ]
    frames = []
    for payload in payloads:
        try:
            frame = json.loads(payload)
        except ValueError:
            continue
        if isinstance(frame, dict):
            frames.append(frame)
    return frames


def _refused(status: int, body: bytes) -> bool:
    """A 401, or a 2xx holding the service's signed-out error, by its code
    and its reason. Never a message's text: a service may echo the call's
    arguments there."""
    if status == 401:
        return True
    if not 200 <= status < 300:
        return False
    for frame in _frames(body):
        error = frame.get("error")
        if not isinstance(error, dict) or error.get("code") != SIGNED_OUT_CODE:
            continue
        data = error.get("data")
        if isinstance(data, dict) and data.get("reason") == SIGNED_OUT_REASON:
            return True
    return False


async def _invalidate(caller: Caller, version: str | None) -> None:
    from src.packs.example.reader_store import invalidate, store_path

    path = store_path()
    if path is not None:
        await asyncio.to_thread(invalidate, path, caller.user_id, version)


READER = CredentialKind(
    sets=frozenset({"authorization"}),
    credential_for=_credential_for,
    missing=_missing,
    discovery_headers=_discovery_headers,
    discovery_refused=_discovery_refused,
    refused=_refused,
    invalidate=_invalidate,
)
