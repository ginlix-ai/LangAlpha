"""What a part defines for the built-in MCP servers the operator's config
declares: the credential kinds an ``auth`` word names, and the headers such a
server is sent, by the relay on a call and by host discovery alike.

A built-in whose ``auth`` names a kind is reached only through the egress
relay, on a ``platform_mcp`` grant, and the relay asks the kind for the
caller's credential on every request, laid over the server's own configured
headers. The kinds are declared by the server's own parts and the packs
(``ServerPart.credential_kinds``) and read from the code on disk, the same
on every worker. A word no running part declares stops the load of the
operator's config, and leaves a bundle's server out (``McpWords``).

This module is what a pack's declaration imports, so it imports little
beyond the types it names.
"""

from __future__ import annotations

import inspect
import logging
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from functools import lru_cache
from types import MappingProxyType
from typing import TYPE_CHECKING, ClassVar

import src.packs as packs
from harness.agent.host import CredentialPending, LentHeaders
from harness.config import HeaderExpansionError, expand_headers
from harness.config.core import CONFIG_WORD, DATA_TOKEN_AUTH
from src.packs import PackError
from src.server.services.egress.errors import RelayError, RelayRejection
from src.utils.egress_guard import RESERVED_HEADERS

if TYPE_CHECKING:
    from harness.config.core import MCPServerConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Caller:
    """Who a relayed call is for.

    ``user_id`` and ``server_name`` are the grant's. ``computer_id`` is the
    machine the relay token was minted for, None for a token that names
    none. ``tool_name`` is the tool the canonical frame calls, after every
    policy check has passed it, and the one field that starts on the
    computer. No workspace is named: one token and one grant serve every
    workspace on a computer, so the relay cannot tell which one is calling.
    """

    user_id: str
    computer_id: str | None
    server_name: str
    tool_name: str | None


@dataclass(frozen=True)
class Credential:
    """The headers a kind authenticates one call with, and the version of
    the credential they carry. The relay sends only the names its kind
    ``sets``, lower-cased, and hands ``version`` back to ``invalidate``, so a
    credential renewed since this one was read is not the one invalidated.
    A ``version`` of None says the kind keeps none, and then cannot tell a
    renewed credential from a refused one: a kind that invalidates sets it.

    A credential lent for discovery comes back to ``discovery_refused`` on
    its own, with no caller, so its ``version`` alone has to say which
    credential was lent."""

    headers: Mapping[str, str]
    version: str | None = None


#: The most of a reply ``CredentialKind.refused`` is shown; a longer reply is
#: never judged.
REFUSAL_SCAN_BYTES = 64 * 1024


def _ready() -> str | None:
    return None


@dataclass(frozen=True, kw_only=True)
class CredentialKind:
    """A credential the relay attaches for the caller to a built-in whose
    ``auth`` names this kind.

    ``credential_for`` runs on every request, after the destination is
    pinned and before anything is dialled. ``sets`` names the headers it
    owns, none the relay keeps for itself (``host``, the framing, the MCP
    protocol's); the relay sends no other header from it, and lays them over
    the server's own configured headers, which it sends too, except those
    named in ``sets``: a configured header the kind sets is never sent on a
    call.

    When there is nothing to send it raises ``RelayRejection`` with one of
    three codes: ``CREDENTIAL_MISSING`` (403) when the person's own
    credential is missing or has lapsed and only they can renew it, with a
    detail saying how; ``SERVER_UNCONFIGURED`` (503) when the deployment
    lacks what the kind needs; ``CREDENTIAL_UNAVAILABLE`` (503 with
    ``retry_after``) for a fault a retry may clear. The detail is stripped
    of control characters, its whitespace collapsed and clipped to 300
    characters, and the model reads it after the code's hint, in
    parentheses, so it says what the user does in the kind's own words,
    quoting neither the credential nor anything the vendor said. Any other
    code, and any other exception, is answered as ``CREDENTIAL_UNAVAILABLE``
    with nothing of it sent and only its type logged.

    ``missing`` says, at startup, what the deployment lacks for any caller's
    credential, in words for the operator's log that name a setting and
    never its value, or None when nothing is missing; a server on a kind
    that lacks something is turned off and the words logged. ``per_person``
    says the credential is the caller's own, so a shared workspace's
    computer, whose calls are made for its holder rather than a person, goes
    without the server.

    ``discovery_headers`` lends a credential for listing the server's tools
    at startup, its headers restricted to ``sets`` and laid over the
    configured headers as a call's are; they stay in the server's process.
    The tool list is shared by every user and every worker's discovery goes
    out under it, so what is lent is best a service credential, and never
    one person's view. None discovers with the configured headers alone. It
    raises ``CredentialPending`` when there is nothing to lend yet. When the
    server refuses what was lent with a 401 or 403, ``discovery_refused`` is
    told, with the credential and the status, so the kind can stop lending
    that one; the server's answer is not read, so a kind whose discovery
    also sends a header the operator configured for everyone stops lending
    without taking the credential as dead, as ``refused`` leaves such
    statuses alone. Either way the server is awaiting a credential, which
    does not fail readiness, and each worker asks again about every minute.
    Where the kind keeps "stop lending that one" is its own: in its storage,
    so every worker stops at once, or in process memory, which serves only
    because every worker asks the vendor itself and a wrong guess costs one
    refused listing.

    ``refused`` and ``invalidate`` come together or not at all: only the
    kind's own judgement invalidates, and a status by itself does nothing.
    ``refused`` is shown a relayed reply's status and body once the body has
    all arrived within ``REFUSAL_SCAN_BYTES``; a longer or unfinished one is
    never judged. It sees an error status on any method, since a computer
    whose credential lapsed is refused at its handshake and never reaches a
    ``tools/call``, and a 2xx only on a ``tools/call``. A ``tools/call``
    answered 2xx that it judges refused (a vendor that refuses a lapsed
    credential inside a normal answer) invalidates at once. An error status
    it judges refused, a 401 or 403 most often, invalidates only once the
    relay has asked the vendor again, with an ``initialize`` it writes
    itself carrying the same credential to the same address, and
    ``refused``, asked about that answer as it was about the call's,
    whatever its status, judges it refused too: the computer writes the
    call's frame, and can shape one that draws a refusal unrelated to the
    credential. A kind matching how its vendor refuses a ``tools/call``
    recognises how it refuses an ``initialize`` as well. A kind whose calls
    also carry a header the operator configured for everyone (a shared key)
    answers False for an error status unless its body says which header was
    refused, or a wrong shared key would invalidate every user's good
    credential in turn. Vendors echo a call's arguments, which the computer
    chose, so it matches a structured field the vendor sets (an error code,
    a reason in ``error.data``), never free text. It is a plain function
    returning a bool, run on the server's event loop, so it is fast and
    linear in the body; only ``True`` counts as refused. ``invalidate`` is
    called with the caller and the ``Credential.version`` the call carried.
    The call's own reply passes through untouched either way; the next call
    is the one refused.

    ``credential_for``, ``discovery_headers``, ``discovery_refused`` and
    ``invalidate`` are coroutine functions (``async def``), and ``missing``
    and ``refused`` plain ones; a kind declaring one the other way is
    refused where the process puts its parts together. ``invalidate`` and
    ``discovery_refused`` run apart from any request, under a time limit,
    and may be called more than once for one version, so each is
    idempotent. A failure in any of these functions is logged by its type
    alone and goes no further. A kind that invalidates is ``per_person``:
    one person's computer must never revoke a credential everyone shares.

    These functions are read from packs on disk that do not run too, so a
    kind's module imports its readers (the pack's tables, its settings) in
    the functions that use them.

    Every call on such a server is held to what any platform grant is: a
    suspended user is refused, and only the server's ``tools`` and the
    frames a platform grant forwards pass. The meter that prices a vendor's
    calls and the vendor terms a user accepts first are a vendor account's,
    which a kind declared here does not carry.
    """

    #: The codes a kind's refusal may carry; a vendor account's adds its terms.
    codes: ClassVar[frozenset[RelayError]] = frozenset(
        {
            RelayError.CREDENTIAL_MISSING,
            RelayError.SERVER_UNCONFIGURED,
            RelayError.CREDENTIAL_UNAVAILABLE,
        }
    )

    sets: frozenset[str]
    credential_for: Callable[[Caller], Awaitable[Credential]]
    missing: Callable[[], str | None] = _ready
    per_person: bool = True
    discovery_headers: Callable[[], Awaitable[Credential]] | None = None
    discovery_refused: Callable[[Credential, int], Awaitable[None]] | None = None
    refused: Callable[[int, bytes], bool] | None = None
    invalidate: Callable[[Caller, str | None], Awaitable[None]] | None = None


#: The kind's functions that are awaited, and those that are called.
_AWAITED = ("credential_for", "discovery_headers", "discovery_refused", "invalidate")
_CALLED = ("missing", "refused")


def _is_coroutine_function(fn: object) -> bool:
    # A callable object counts by its ``__call__``.
    return inspect.iscoroutinefunction(fn) or inspect.iscoroutinefunction(
        getattr(fn, "__call__", None)
    )


def _shape_refusal(kind: CredentialKind) -> str | None:
    """Which of ``kind``'s functions is the wrong shape, if one is: an awaited
    one that is not a coroutine function would fail every time it is used,
    and a called one that is would answer with a coroutine, which ``missing``
    reads as words and ``refused`` as truthy."""
    for name in _AWAITED:
        fn = getattr(kind, name)
        if fn is not None and not _is_coroutine_function(fn):
            return f"``{name}`` a plain function; it is awaited, so it is an ``async def``"
    for name in _CALLED:
        fn = getattr(kind, name)
        if fn is not None and _is_coroutine_function(fn):
            return f"``{name}`` an ``async def``; it is called, so it is a plain function"
    return None


@dataclass(frozen=True)
class _Registry:
    #: Word -> kind, for the server's own parts and the running packs.
    running: Mapping[str, CredentialKind]
    #: Word -> the name of the part that declares it, for every part on disk.
    owners: Mapping[str, str]


def registry() -> _Registry:
    """The credential kinds of every part on disk. Read where a process puts
    its parts together (``src.server.builtin.check_clashes``), so a clash
    stops it before any config names a word."""
    return _registry(packs.declared("credential_kinds"))


@lru_cache(maxsize=8)
def _registry(declared: packs.Declared) -> _Registry:
    # Keyed on the parts' factories, running and not, so a test that runs
    # other packs reads its own kinds and nothing has to be reset.
    running_parts = {name for name, _ in declared.running}
    owners: dict[str, str] = {}
    running: dict[str, CredentialKind] = {}
    for part, factory in declared.all:
        for word, kind in factory().items():
            if word == DATA_TOKEN_AUTH:
                raise PackError(
                    f"{packs.owner_words(part)} declares the credential kind {word!r}, "
                    f"which is the computer's own data token"
                )
            if not CONFIG_WORD.fullmatch(word):
                raise PackError(
                    f"{packs.owner_words(part)} declares the credential kind {word!r}, "
                    f"which is not a word in lower case"
                )
            if not isinstance(kind, CredentialKind):
                raise PackError(
                    f"{packs.owner_words(part)} declares the credential kind {word!r} "
                    f"as a {type(kind).__name__}, not a CredentialKind"
                )
            # The credential goes on the wire last, so a reserved name would
            # override the pinned host, the framing, or the tool name the
            # policy judged.
            reserved = sorted({name.lower() for name in kind.sets} & RESERVED_HEADERS)
            if reserved:
                raise PackError(
                    f"{packs.owner_words(part)} declares the credential kind {word!r} "
                    f"setting the header {reserved[0]!r}, which the relay keeps for itself"
                )
            shape = _shape_refusal(kind)
            if shape is not None:
                raise PackError(
                    f"{packs.owner_words(part)} declares the credential kind {word!r} "
                    f"with {shape}"
                )
            # Judging a reply serves only to invalidate what it refused, and
            # only the kind's judgement invalidates.
            if (kind.refused is None) != (kind.invalidate is None):
                given, missing = (
                    ("refused", "invalidate") if kind.refused is not None
                    else ("invalidate", "refused")
                )
                raise PackError(
                    f"{packs.owner_words(part)} declares the credential kind {word!r} "
                    f"with ``{given}`` and no ``{missing}``"
                )
            # A credential shared by everyone, revoked because one person's
            # computer drew a refusal, would be revoked for everyone.
            if kind.invalidate is not None and not kind.per_person:
                raise PackError(
                    f"{packs.owner_words(part)} declares the credential kind {word!r} "
                    f"invalidating a credential that is not per person"
                )
            # A server naming the word would be served by whichever part was
            # read first, with the other's credential never sent.
            if word in owners:
                raise PackError(
                    f"{packs.owner_words(owners[word], part)} both declare the "
                    f"credential kind {word!r}"
                )
            owners[word] = part
            if part in running_parts:
                running[word] = kind
    return _Registry(running=MappingProxyType(running), owners=MappingProxyType(owners))


def credential_kinds() -> Mapping[str, CredentialKind]:
    """The kinds a server here may name, by word: the server's own parts'
    and the running packs'."""
    return registry().running


def declared_by_absent(field: str, word: str) -> bool:
    """Whether a pack on disk this deployment does not run declares ``word``
    for ``field``."""
    if field != "auth":
        return False
    kinds = registry()
    return word in kinds.owners and word not in kinds.running


def word_refusal(field: str, word: str) -> str | None:
    """Why ``word`` cannot stand in an MCP server's ``field``, None when it
    can: the server's side of ``harness.agent.host.McpWords``."""
    if field != "auth":
        return f"no part declares a word for {field!r}"
    kinds = registry()
    if word in kinds.running:
        return None
    owner = kinds.owners.get(word)
    if owner is not None:
        return (
            f"the credential kind {word!r} is declared by {packs.owner_words(owner)}, "
            f"which this deployment does not run"
        )
    return f"no part declares the credential kind {word!r}"


def headers_refusal(word: str, header_names: list[str]) -> str | None:
    """Why a server on the kind ``word`` cannot configure ``header_names``,
    None when it can: a header the kind sets and lends for discovery too
    would never be sent, so the operator would read a value nothing uses.
    One it does not lend for is what discovery sends, as a vendor account's
    shared key is."""
    kind = credential_kinds().get(word)
    if kind is None or kind.discovery_headers is None:
        return None
    owned = owned_headers(kind)
    overlap = sorted(name for name in header_names if name.lower() in owned)
    if overlap:
        return (
            f"{overlap[0]!r} is set by the credential kind {word!r}, for its calls "
            f"and its discovery, so the configured value is never sent"
        )
    return None


def owned_headers(kind: CredentialKind | None) -> frozenset[str]:
    """The header names ``kind`` sets, lower-cased, without the relay's own."""
    if kind is None:
        return frozenset()
    return frozenset(name.lower() for name in kind.sets) - RESERVED_HEADERS


def builtin_headers(
    config: MCPServerConfig,
    kind: CredentialKind | None,
    given: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """What a relay-bound built-in is sent: its configured headers, expanded
    strictly from this process's environment, with what its kind ``given``
    laid over them, every name lower-cased.

    The headers the kind sets are left out of the configured ones before
    expanding, so a variable only discovery needs (an account's shared key)
    is never one a call depends on. Of ``given`` only the kind's own names
    are kept: anything else would reach the vendor on a name no one
    declared. The relay's reserved names never, though the config and the
    kind naming one are refused at load. Raises ``HeaderExpansionError``.
    """
    owned = owned_headers(kind)
    configured = {k: v for k, v in config.headers.items() if k.lower() not in owned}
    headers = {
        k.lower(): v
        for k, v in expand_headers(config.name, configured).items()
        if k.lower() not in RESERVED_HEADERS
    }
    if given:
        headers.update({k.lower(): v for k, v in given.items() if k.lower() in owned})
    return headers


def server_unconfigured(name: str, why: str) -> RelayRejection:
    """A built-in the deployment has not given what it needs: the
    operator's to fix, so the caller is told no more than that."""
    logger.warning("[egress_relay] built-in %r is not configured: %s", name, why)
    return RelayRejection(
        503,
        RelayError.SERVER_UNCONFIGURED,
        "this server is not configured on this deployment",
    )


#: What of a kind's refusal the sandbox's client shows the model.
DETAIL_MAX = 300

_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")


def _detail(text: str) -> str:
    detail = " ".join(_CONTROL.sub(" ", text).split())
    if len(detail) > DETAIL_MAX:
        detail = detail[: DETAIL_MAX - 3] + "..."
    return detail


def _unavailable() -> RelayRejection:
    return RelayRejection(
        503,
        RelayError.CREDENTIAL_UNAVAILABLE,
        "the credential for this service could not be read",
        retry_after=30,
    )


def _answered(kind: CredentialKind, word: str, rejection: RelayRejection) -> RelayRejection:
    """A kind's refusal as the relay sends it: one of its codes, with its
    detail made safe to show."""
    if rejection.code not in kind.codes or not 400 <= rejection.status < 600:
        logger.warning(
            "[egress_relay] the credential kind %r refused with %s %s, which a kind "
            "may not; answered as %s",
            word, rejection.status, rejection.code.value,
            RelayError.CREDENTIAL_UNAVAILABLE.value,
        )
        return _unavailable()
    return RelayRejection(
        rejection.status, rejection.code, _detail(rejection.detail),
        retry_after=rejection.retry_after,
    )


async def call_credential(
    config: MCPServerConfig, kind: CredentialKind | None, caller: Caller
) -> Credential:
    """The headers one relayed call to ``config`` is sent with, for
    ``caller``, and the version of the kind's credential among them; or the
    ``RelayRejection`` the relay answers with.

    Expanded before the kind is asked, so an unconfigured server costs no
    credential request.
    """
    try:
        headers = builtin_headers(config, kind)
    except HeaderExpansionError as e:
        raise server_unconfigured(config.name, str(e)) from None
    if kind is None:
        return Credential(headers=headers)
    word = config.auth or ""
    try:
        credential = await kind.credential_for(caller)
    except RelayRejection as e:
        raise _answered(kind, word, e) from None
    except Exception as e:  # noqa: BLE001 - answered, and logged by type
        # By type alone: a kind's error may quote what it read.
        logger.warning(
            "[egress_relay] the credential kind %r failed for user %s (%s)",
            word, caller.user_id, type(e).__name__,
        )
        raise _unavailable() from None
    owned = owned_headers(kind)
    headers.update({k.lower(): v for k, v in credential.headers.items() if k.lower() in owned})
    return Credential(headers=headers, version=credential.version)


async def wire_headers(
    config: MCPServerConfig, kind: CredentialKind, caller: Caller
) -> dict[str, str]:
    """The credential and configured headers the relay would attach to a
    call to ``config`` for ``caller`` on ``kind``, merged as the relay
    merges them (not the request headers it passes through from the
    caller), or the ``RelayRejection`` it would answer with, its detail as
    the model would read it. For a pack's tests, which see what reaches the
    vendor without the relay's own functions."""
    return dict((await call_credential(config, kind, caller)).headers)


async def lent_headers(config: MCPServerConfig, kind: CredentialKind | None) -> LentHeaders | None:
    """The headers to list ``config``'s tools with when ``kind`` lends a
    credential, merged as a call's are, and whom to tell if the server
    refuses it; None when it lends nothing, and discovery sends the
    configured headers alone (``harness.agent.host.McpDiscovery``).

    Raises ``CredentialPending`` while the kind has nothing to lend, and
    ``HeaderExpansionError`` for a configured header the deployment has not
    set. Any other failure of the kind is named by its type alone.
    """
    from src.server.services.egress.refusal_watch import discovery_refused

    if kind is None or kind.discovery_headers is None:
        return None
    try:
        lent = await kind.discovery_headers()
    except CredentialPending:
        raise
    except Exception as e:
        raise RuntimeError(
            f"the credential kind {config.auth!r} could not lend headers to list "
            f"{config.name!r}'s tools ({type(e).__name__})"
        ) from None
    return LentHeaders(
        headers=builtin_headers(config, kind, lent.headers),
        refused=discovery_refused(kind, config.name, lent),
    )


async def discovery_headers_for(config: MCPServerConfig) -> LentHeaders | None:
    """What host discovery lends ``config`` (``lent_headers``) on its kind
    as this deployment declares it; None for a server that is not a
    relay-bound built-in."""
    if config.source != "builtin" or not config.relay_bound:
        return None
    return await lent_headers(config, credential_kinds().get(config.auth or ""))


@dataclass(frozen=True)
class _Lending:
    kind: CredentialKind

    async def headers(self, config: MCPServerConfig) -> LentHeaders | None:
        return await lent_headers(config, self.kind)


async def discovery_wire_headers(config: MCPServerConfig, kind: CredentialKind) -> dict[str, str]:
    """The headers host discovery would send to list ``config``'s tools on
    ``kind``, exactly as the connector dials them, chosen by its own
    function: what the kind lends, merged as a call's are and so with every
    name lower-cased, or the configured headers alone, spelt as configured,
    when it lends nothing. For a pack's tests, beside ``wire_headers``.

    Raises ``CredentialPending`` while the kind has nothing to lend,
    ``HeaderExpansionError`` for a configured header the deployment has not
    set, and ``RuntimeError`` naming the kind and the error's type for any
    other failure of its ``discovery_headers``."""
    from harness.core.mcp_registry import discovery_headers

    headers, _ = await discovery_headers(config, _Lending(kind))
    return headers or {}
