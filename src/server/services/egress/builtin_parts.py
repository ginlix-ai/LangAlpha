"""What a part defines for the built-in MCP servers the operator's config
declares: the credential kinds an ``auth`` word names, the argument sources a
``host_arguments`` word names, the audience sources an ``audience``'s
``role_source`` names, the caller values an ``identity_headers`` word names,
and the headers such a server is sent, by the relay on a call and by host
discovery alike.

A built-in whose ``auth`` names a kind is reached only through the egress
relay, on a ``platform_mcp`` grant, and the relay asks the kind for the
caller's credential on every request, laid over the server's own configured
headers. The kinds, sources and values are declared by the server's own
parts and the packs (``ServerPart.credential_kinds``,
``ServerPart.argument_sources``, ``ServerPart.audience_sources``,
``ServerPart.caller_values``) and read from the code on disk, the same on
every worker. A word no running part declares stops the load of the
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
from typing import TYPE_CHECKING, Any, ClassVar

import src.packs as packs
from harness.agent.host import CredentialPending, LentHeaders
from harness.config import HeaderExpansionError, expand_headers
from harness.config.core import (
    CONFIG_WORD,
    DATA_TOKEN_AUTH,
    PARAMETER_NAME,
    RELAY_CLIENT_HEADERS,
    header_key,
)
from harness.core.mcp_registry import fold_name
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
    credential in turn. The same holds on a server with ``identity_headers``,
    which the probe sends as the call did: a vendor that answers a caller
    value it does not accept (a stale id, an unknown tenant) with the status
    or code it uses for a dead credential has that credential invalidated, so
    such a kind answers True only for what is certainly the credential's
    refusal. Vendors echo a call's arguments, which the computer
    chose, so it matches a structured field the vendor sets (an error code,
    a reason in ``error.data``), never free text. It is a plain function
    returning a bool, run on the server's event loop, so it is fast and
    linear in the body; only ``True`` counts as refused. ``invalidate`` is
    called with the caller and the ``Credential.version`` the call carried.
    The call's own reply passes through untouched either way; the next call
    is the one refused.

    ``credential_for(caller)``, ``discovery_headers()``,
    ``discovery_refused(credential, status)`` and ``invalidate(caller,
    version)`` are coroutine functions (``async def``), and ``missing()``
    and ``refused(status, body)`` plain ones, called with those positional
    arguments; a kind declaring one the other way, or one that cannot take
    its call, is refused where the process puts its parts together.
    ``invalidate`` and ``discovery_refused`` run apart from any request,
    under a time limit, and may be called more than once for one version, so
    each is idempotent. A failure in any of these functions is logged by its type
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


@dataclass(frozen=True, kw_only=True)
class ArgumentSource:
    """What fills the parameters a built-in's ``host_arguments`` name with
    this source's word, from the caller, on every ``tools/call``.

    ``params`` names the parameters it fills, in the vendor's spelling, and
    a server naming the word names exactly these. ``fill`` is a coroutine
    function given the ``Caller`` (its user is the grant's, never anything
    the frame says) that returns exactly ``params``, each a JSON value; the
    relay writes them over whatever the computer sent, after every policy
    check and before the family's approval, the meter, the credential and
    any dial, so what it returns is what each of them and the vendor see.

    A value is one the vendor reads as a restriction. An empty list or map
    is forwarded as it is, so it means whatever the vendor makes of it; a
    person who may reach nothing is the 403 refusal below, never an empty
    value. ``None`` or an empty string, another key, a value JSON cannot
    carry, or a frame grown past the relay's request cap is a source fault,
    answered as the 503 below and logged by word and parameter.

    When it cannot say, it raises ``RelayRejection`` with one of two codes.
    ``CALLER_UNRESOLVED``: 403 when the person has no value and someone else
    has to give them one (an operator putting them in a tenant), 503 when
    looking it up failed. ``CREDENTIAL_MISSING``, 403 only, when the value
    comes from the person's own sign-in and it is missing or has lapsed, so
    signing in again is what they do. Either 403 carries a detail saying
    what the user does, which the model reads after the code's hint, in
    parentheses, clipped to 300 characters, as a credential kind's. Nothing
    is dialled and nothing falls back to an unfilled call. Any other code or
    status, and any other exception, are answered 503 ``CALLER_UNRESOLVED``
    with nothing of them sent and only their type logged.

    A server naming a source needs a person, so a shared workspace's
    computer, whose calls are made for its holder, goes without it. Like a
    credential kind's, ``fill`` is read from packs on disk that do not run
    too, so it imports its readers where it runs.
    """

    #: The code and status pairs a source's refusal may carry.
    answers: ClassVar[frozenset[tuple[RelayError, int]]] = frozenset(
        {
            (RelayError.CALLER_UNRESOLVED, 403),
            (RelayError.CALLER_UNRESOLVED, 503),
            (RelayError.CREDENTIAL_MISSING, 403),
        }
    )

    params: frozenset[str]
    fill: Callable[[Caller], Awaitable[Mapping[str, Any]]]


#: How long one ``CallerValue.value`` call may take before the request is
#: refused. Read where it is used, so a test patching it here is obeyed.
CALLER_VALUE_TIMEOUT_S = 5.0

#: The longest value, in characters of printable ASCII, a ``CallerValue``
#: may answer; a longer one refuses the request. Read where it is used.
MAX_CALLER_VALUE_CHARS = 1024


@dataclass(frozen=True, kw_only=True)
class CallerValue:
    """What a built-in's ``identity_headers`` send under a header whose word
    is this value's: who the caller is, as a vendor that attributes,
    limits or scopes per person reads it.

    ``value(caller)`` is a coroutine function given the ``Caller`` (its user
    is the grant's, never anything the frame says) that returns the value as
    a string, or None when the caller has none, which leaves the header out
    of the request. None is the only answer that does: spaces and tabs at
    either end are trimmed, and a value that is then empty, longer than
    ``MAX_CALLER_VALUE_CHARS``, or holds anything but printable ASCII (a
    control character, a letter outside ASCII) refuses the request, as an
    unread one does, since sending it without the header would tell the
    vendor the person has none. A value that may not fit returns None itself
    when leaving the header out is what it means. A comma is sent as it is,
    and a vendor may read the header as a list. The server's log names the
    server, the header, the word and the user, never the value. The relay
    sends these last, over the server's configured headers and its
    credential kind's, so nothing the computer sends and nothing configured
    reaches the vendor under the same name.

    It is asked on every request the relay sends to such a server, whatever
    the method, once per word, and nothing is kept between requests. A call
    that raises, answers anything but a string or None, or has not answered
    within ``CALLER_VALUE_TIMEOUT_S`` refuses the request before anything is
    dialled, answered 503 ``CALLER_UNRESOLVED`` with only the error's type
    logged: a vendor that trusts the header would otherwise take a person
    whose value could not be read for one who has none. It runs on the
    server's event loop, so it must not block it (a file or a driver without
    async goes through ``asyncio.to_thread``) and must let cancellation
    through; an answer that arrives past the limit is discarded. The limit
    is the cancellation's, so a value that swallows it holds the request.

    The values name a person, so a shared workspace's computer, whose calls
    are made for its holder rather than a person, goes without a server
    that sends any. Like a credential kind's, ``value`` is read from packs on
    disk that do not run too, so it imports its readers where it runs.
    """

    value: Callable[[Caller], Awaitable[str | None]]


async def _user_id(caller: Caller) -> str | None:
    return caller.user_id


#: The caller value every deployment has (``USER_ID_VALUE``), declared by the
#: server's own MCP part.
USER_ID = CallerValue(value=_user_id)


#: How long one ``AudienceSource.roles`` call may take before its answer is
#: taken as unknown.
ROLE_LOOKUP_TIMEOUT_S = 5.0

#: How long an unknown answer for one user from one source is remembered, so
#: the source is not asked for that user again until it has passed.
UNKNOWN_ROLES_MEMO_S = 20


@dataclass(frozen=True, kw_only=True)
class AudienceSource:
    """What says which roles a user holds, for a built-in whose ``audience``
    lists ``roles`` and names this source's word as its ``role_source``. A
    user holding any of the listed roles is offered the server; a user listed
    by id in the audience's ``users`` is offered it without the source being
    asked.

    ``roles(user_id)`` is a coroutine function returning the roles the user
    holds as a ``frozenset`` of strings, compared exactly with the ones the
    config lists; an empty set when they hold none; and None when it cannot
    say (a read that failed). Unknown withholds the server as surely as no
    role does, and so does an answer of another type or a call that raises,
    which is logged by its type alone.

    It runs on the server's event loop, so it must not block it (a file or a
    driver without async goes through ``asyncio.to_thread``), and must let
    cancellation through. It is held to ``ROLE_LOOKUP_TIMEOUT_S``: cut off
    then, and an answer that still arrives later is discarded as unknown.

    It is asked on every relayed request to such a server, after the cheap
    refusals and before anything is dialled; wherever a user's servers are
    resolved (each turn on a workspace whose config has moved, the built-in
    and plugin listings, the skills listing and pages, the vault's
    blueprints, the subagent settings), once per word each time; and on every
    turn, for the skills a computer is given, when the server's bundle ships
    skills. A set of roles is never kept between those calls, so a role taken
    away is refused at the relay on the very next request; a source that
    adds a cache of its own makes every revocation wait out its lifetime, and
    says so. Only "unknown" is kept, for ``UNKNOWN_ROLES_MEMO_S`` per word
    and user, while Redis answers: an outage then costs one bounded lookup
    per user per that time rather than one per turn and per request, and the
    server is withheld throughout. An unknown answer at a resolve also
    retires the user's grant to the server until a resolve that admits them
    mints it again.

    A turn's tools, wrappers, docs and prompt are resolved again only when
    the workspace's MCP config version moves, so whatever writes a user's
    roles bumps every workspace of theirs in the same transaction
    (``src.server.pack_api.mcp_catalog.bump_user_versions``, after
    ``src.server.pack_api.db.lock_user_writes``), for a role gained as well
    as one lost: either is seen on the user's next turn, or, on a computer
    with a session already open, within the 30 s it goes between reads of
    that version. Where roles change
    without such a write (a source that reads another service), a warm
    computer shows neither a gain nor a loss until something else moves the
    version, though the relay follows the source on every request.

    Like a credential kind's, ``roles`` is read from packs on disk that do
    not run too, so it imports its readers where it runs.
    """

    roles: Callable[[str], Awaitable[frozenset[str] | None]]


@dataclass(frozen=True)
class _Call:
    """How the base calls one of a part's functions: awaited or not, and
    with which positional arguments, by the names a message gives them."""

    awaited: bool
    args: tuple[str, ...]


_KIND_CALLS: Mapping[str, _Call] = MappingProxyType(
    {
        "credential_for": _Call(awaited=True, args=("caller",)),
        "discovery_headers": _Call(awaited=True, args=()),
        "discovery_refused": _Call(awaited=True, args=("credential", "status")),
        "invalidate": _Call(awaited=True, args=("caller", "version")),
        "missing": _Call(awaited=False, args=()),
        "refused": _Call(awaited=False, args=("status", "body")),
    }
)
_SOURCE_CALLS: Mapping[str, _Call] = MappingProxyType(
    {"fill": _Call(awaited=True, args=("caller",))}
)
_AUDIENCE_CALLS: Mapping[str, _Call] = MappingProxyType(
    {"roles": _Call(awaited=True, args=("user_id",))}
)
_VALUE_CALLS: Mapping[str, _Call] = MappingProxyType(
    {"value": _Call(awaited=True, args=("caller",))}
)


def _is_coroutine_function(fn: object) -> bool:
    # A callable object counts by its ``__call__``.
    return inspect.iscoroutinefunction(fn) or inspect.iscoroutinefunction(
        getattr(fn, "__call__", None)
    )


def _takes(fn: object, count: int) -> bool:
    """Whether ``fn`` can be called with ``count`` positional arguments; one
    whose signature cannot be read is taken at its word."""
    try:
        # Not through ``__wrapped__``: a decorator that supplies an argument
        # of its own is called as the wrapper it returns.
        signature = inspect.signature(fn, follow_wrapped=False)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return True
    try:
        signature.bind(*(None,) * count)
    except TypeError:
        return False
    return True


def function_refusal(declared: object, calls: Mapping[str, _Call]) -> str | None:
    """Which of ``declared``'s functions the base could not call as it does,
    if one: the shape first, then the arguments. An awaited one that is not a
    coroutine function would fail every time it is used, a called one that
    is would answer with a coroutine (which ``missing`` reads as words and
    ``refused`` as truthy), and one that cannot take the arguments it is
    given raises where the relay calls it, apart from any request, where a
    failure is logged by type and goes no further. Said where a process puts
    its parts together, so a part's own tests, which call it as they choose,
    cannot hide it."""
    present = [(name, call, getattr(declared, name)) for name, call in calls.items()]
    present = [(name, call, fn) for name, call, fn in present if fn is not None]
    for name, call, fn in present:
        if call.awaited and not _is_coroutine_function(fn):
            return f"``{name}`` a plain function; it is awaited, so it is an ``async def``"
    for name, call, fn in present:
        if not call.awaited and _is_coroutine_function(fn):
            return f"``{name}`` an ``async def``; it is called, so it is a plain function"
    for name, call, fn in present:
        if not _takes(fn, len(call.args)):
            return (
                f"``{name}`` unable to take the arguments it is called with: "
                f"({', '.join(call.args)})"
            )
    return None


@dataclass(frozen=True)
class _Registry:
    #: Word -> what it names, for the server's own parts and the running packs.
    running: Mapping[str, Any]
    #: Word -> the name of the part that declares it, for every part on disk.
    owners: Mapping[str, str]


def _build(
    declared: packs.Declared, what: str, check: Callable[[str, Any], str | None]
) -> _Registry:
    """The words a ``ServerPart`` field declares, refusing one that is not a
    word, one ``check`` refuses (it says what follows the word in the
    message), and one two parts declare."""
    running_parts = {name for name, _ in declared.running}
    owners: dict[str, str] = {}
    running: dict[str, Any] = {}
    for part, factory in declared.all:
        for word, value in factory().items():
            refusal = (
                ", which is not a word in lower case"
                if not CONFIG_WORD.fullmatch(word)
                else check(word, value)
            )
            if refusal is not None:
                raise PackError(f"{packs.owner_words(part)} declares the {what} {word!r}{refusal}")
            # A server naming the word would be served by whichever part was
            # read first, with the other's never used.
            if word in owners:
                raise PackError(
                    f"{packs.owner_words(owners[word], part)} both declare the {what} {word!r}"
                )
            owners[word] = part
            if part in running_parts:
                running[word] = value
    return _Registry(running=MappingProxyType(running), owners=MappingProxyType(owners))


def registry() -> _Registry:
    """The credential kinds of every part on disk. Read where a process puts
    its parts together (``src.server.builtin.check_clashes``), so a clash
    stops it before any config names a word."""
    return _registry(packs.declared("credential_kinds"))


def _kind_refusal(word: str, kind: Any) -> str | None:
    if word == DATA_TOKEN_AUTH:
        return ", which is the computer's own data token"
    if not isinstance(kind, CredentialKind):
        return f" as a {type(kind).__name__}, not a CredentialKind"
    # The credential goes on the wire last but for the client the relay
    # names, so a reserved name would override the pinned host, the framing,
    # or the tool name the policy judged, and the client's would never be
    # sent.
    reserved = sorted(
        {header_key(name) for name in kind.sets} & (RESERVED_HEADERS | RELAY_CLIENT_HEADERS)
    )
    if reserved:
        return f" setting the header {reserved[0]!r}, which the relay keeps for itself"
    shape = function_refusal(kind, _KIND_CALLS)
    if shape is not None:
        return f" with {shape}"
    # Judging a reply serves only to invalidate what it refused, and only the
    # kind's judgement invalidates.
    if (kind.refused is None) != (kind.invalidate is None):
        given, missing = (
            ("refused", "invalidate") if kind.refused is not None else ("invalidate", "refused")
        )
        return f" with ``{given}`` and no ``{missing}``"
    # A credential shared by everyone, revoked because one person's computer
    # drew a refusal, would be revoked for everyone.
    if kind.invalidate is not None and not kind.per_person:
        return " invalidating a credential that is not per person"
    return None


@lru_cache(maxsize=8)
def _registry(declared: packs.Declared) -> _Registry:
    # Keyed on the parts' factories, running and not, so a test that runs
    # other packs reads its own kinds and nothing has to be reset.
    return _build(declared, "credential kind", _kind_refusal)


def source_registry() -> _Registry:
    """The argument sources of every part on disk, read where ``registry``
    is."""
    return _source_registry(packs.declared("argument_sources"))


def _source_refusal(word: str, source: Any) -> str | None:
    if not isinstance(source, ArgumentSource):
        return f" as {type(source).__name__!r}, not an ArgumentSource"
    params = source.params
    if not isinstance(params, frozenset) or not params:
        return " filling no parameter; ``params`` is a frozenset naming at least one"
    bad = sorted(
        (p for p in params if not isinstance(p, str) or not PARAMETER_NAME.fullmatch(p)), key=repr
    )
    if bad:
        return f" filling {bad[0]!r}, which is not a parameter name"
    if len({fold_name(p) for p in params}) != len(params):
        return " filling two parameters whose names differ only in case"
    shape = function_refusal(source, _SOURCE_CALLS)
    if shape is not None:
        return f" with {shape}"
    return None


@lru_cache(maxsize=8)
def _source_registry(declared: packs.Declared) -> _Registry:
    return _build(declared, "argument source", _source_refusal)


def audience_registry() -> _Registry:
    """The audience sources of every part on disk, read where ``registry``
    is."""
    return _audience_registry(packs.declared("audience_sources"))


def _audience_refusal(word: str, source: Any) -> str | None:
    if not isinstance(source, AudienceSource):
        return f" as {type(source).__name__!r}, not an AudienceSource"
    shape = function_refusal(source, _AUDIENCE_CALLS)
    if shape is not None:
        return f" with {shape}"
    return None


@lru_cache(maxsize=8)
def _audience_registry(declared: packs.Declared) -> _Registry:
    return _build(declared, "audience source", _audience_refusal)


def value_registry() -> _Registry:
    """The caller values of every part on disk, read where ``registry`` is."""
    return _value_registry(packs.declared("caller_values"))


def _value_refusal(word: str, value: Any) -> str | None:
    if not isinstance(value, CallerValue):
        return f" as {type(value).__name__!r}, not a CallerValue"
    shape = function_refusal(value, _VALUE_CALLS)
    if shape is not None:
        return f" with {shape}"
    return None


@lru_cache(maxsize=8)
def _value_registry(declared: packs.Declared) -> _Registry:
    return _build(declared, "caller value", _value_refusal)


#: What each config field's words name, and where they are declared.
_FIELDS: Mapping[str, tuple[str, Callable[[], _Registry]]] = MappingProxyType(
    {
        "auth": ("credential kind", registry),
        "host_arguments": ("argument source", source_registry),
        "audience": ("audience source", audience_registry),
        "identity_headers": ("caller value", value_registry),
    }
)


def credential_kinds() -> Mapping[str, CredentialKind]:
    """The kinds a server here may name, by word: the server's own parts'
    and the running packs'."""
    return registry().running


def argument_sources() -> Mapping[str, ArgumentSource]:
    """The argument sources a server here may name in its
    ``host_arguments``, by word: the server's own parts' and the running
    packs'."""
    return source_registry().running


def audience_sources() -> Mapping[str, AudienceSource]:
    """The audience sources a server here may name as its audience's
    ``role_source``, by word: the server's own parts' and the running
    packs'."""
    return audience_registry().running


def caller_values() -> Mapping[str, CallerValue]:
    """The caller values a server here may name in its
    ``identity_headers``, by word: the server's own parts' and the running
    packs'."""
    return value_registry().running


def declared_by_absent(field: str, word: str) -> bool:
    """Whether a pack on disk this deployment does not run declares ``word``
    for ``field``."""
    if field not in _FIELDS:
        return False
    words = _FIELDS[field][1]()
    return word in words.owners and word not in words.running


def word_refusal(field: str, word: str) -> str | None:
    """Why ``word`` cannot stand in an MCP server's ``field``, None when it
    can: the server's side of ``harness.agent.host.McpWords``."""
    if field not in _FIELDS:
        return f"no part declares a word for {field!r}"
    what, read = _FIELDS[field]
    words = read()
    if word in words.running:
        return None
    owner = words.owners.get(word)
    if owner is not None:
        return (
            f"the {what} {word!r} is declared by {packs.owner_words(owner)}, "
            f"which this deployment does not run"
        )
    return f"no part declares the {what} {word!r}"


def host_arguments_refusal(word: str, params: list[str]) -> str | None:
    """Why a server cannot name the argument source ``word`` for exactly
    ``params``, None when it can: a parameter the source does not fill would
    reach the vendor as the computer wrote it, and one it fills that the
    server leaves out would be filled where no one declared it."""
    source = argument_sources().get(word)
    if source is None:
        return None
    if set(params) == set(source.params):
        return None
    return (
        f"the argument source {word!r} fills {', '.join(sorted(source.params))}, "
        f"and a server naming it names exactly those, not {', '.join(sorted(params))}"
    )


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


def identity_headers_refusal(word: str, header_names: list[str]) -> str | None:
    """Why a server on the kind ``word`` cannot send its caller's values
    under ``header_names``, None when it can: the relay lays them over what
    the kind sets, so the kind's own value under that name would never be
    sent, and a vendor reading ``_`` as ``-`` would take either."""
    owned = {header_key(name) for name in owned_headers(credential_kinds().get(word))}
    overlap = sorted(name for name in header_names if header_key(name) in owned)
    if overlap:
        return (
            f"{overlap[0]!r} is set by the credential kind {word!r}, and the relay "
            f"sends the caller's value under it in its place"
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


#: What of a kind's or a source's refusal the sandbox's client shows the model.
DETAIL_MAX = 300

_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")


def clip_detail(text: str) -> str:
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
        rejection.status, rejection.code, clip_detail(rejection.detail),
        retry_after=rejection.retry_after,
    )


async def call_credential(
    config: MCPServerConfig, kind: CredentialKind | None, caller: Caller
) -> Credential:
    """The headers one relayed call to ``config`` is sent with, for
    ``caller``, and the version of the kind's credential among them; or the
    ``RelayRejection`` the relay answers with.

    The configured headers, then the kind's over them, then the client and
    the caller's identity (``caller_identity.client_headers``) over both,
    whatever either spelt the name as (``header_key``), so nothing configured
    or credentialed speaks for the caller. Expanded before the kind is asked, so an
    unconfigured server costs no credential request, and the kind asked
    before any caller value, so a credential the user must renew is what
    they are told first.
    """
    from src.server.services.egress.caller_identity import client_headers

    try:
        headers = builtin_headers(config, kind)
    except HeaderExpansionError as e:
        raise server_unconfigured(config.name, str(e)) from None
    version: str | None = None
    if kind is not None:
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
        headers.update(
            {k.lower(): v for k, v in credential.headers.items() if k.lower() in owned}
        )
        version = credential.version
    identity = await client_headers(config, caller)
    # Every name the server keeps for its caller, sent or not: a caller with
    # no value goes without the header, not with someone else's.
    named = {header_key(name) for name in (*identity, *config.identity_headers)}
    headers = {k: v for k, v in headers.items() if header_key(k) not in named}
    headers.update(identity)
    return Credential(headers=headers, version=version)


async def wire_headers(
    config: MCPServerConfig, kind: CredentialKind | None, caller: Caller
) -> dict[str, str]:
    """The headers the relay would attach to a call to ``config`` for
    ``caller`` on ``kind`` (None for a server with no credential kind),
    merged as the relay merges them: the configured headers, the kind's, the
    product as ``user-agent`` and the server's ``identity_headers``, every
    name lower-cased (not the request headers it passes through from the
    caller). Or the ``RelayRejection`` it would answer with, its detail as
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
