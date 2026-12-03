"""What a part defines for the built-in MCP servers the operator's config
declares: the credential kinds an ``auth`` word names.

A built-in whose ``auth`` names a kind is reached only through the egress
relay, on a ``platform_mcp`` grant, and the relay asks the kind for the
caller's credential on every request, laid over the server's own configured
headers. The kinds are declared by the server's
own parts and the packs (``ServerPart.credential_kinds``) and read from the
code on disk, the same on every worker. A word no running part declares
stops the load of the operator's config, and leaves a bundle's server out
(``McpWords``).

This module is what a pack's declaration imports, so it imports little
beyond the types it names.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from functools import lru_cache
from types import MappingProxyType

import src.packs as packs
from harness.config.core import CONFIG_WORD, DATA_TOKEN_AUTH
from src.packs import PackError
from src.utils.egress_guard import RESERVED_HEADERS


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
    """The headers a kind authenticates one call with. The relay sends only
    the names its kind ``sets``, lower-cased."""

    headers: Mapping[str, str]


def _always() -> bool:
    return True


@dataclass(frozen=True, kw_only=True)
class CredentialKind:
    """A credential the relay attaches for the caller to a built-in whose
    ``auth`` names this kind.

    ``credential_for`` runs on every request, after the destination is
    pinned and before anything is dialled, and raises ``RelayRejection`` when
    there is nothing to send, without quoting the credential. ``sets`` names
    the headers it owns, none the relay keeps for itself (``host``, the
    framing, the MCP protocol's), and the relay sends no other header from
    it. ``configured`` says, at startup, whether the deployment holds what
    any caller's credential needs; a server on a kind that does not is
    turned off and said so. ``per_person`` says the credential is the
    caller's own, so a shared workspace's computer, whose calls are made for
    its holder rather than a person, goes without the server.

    Every call on such a server is held to what any platform grant is: a
    suspended user is refused, and only the server's ``tools`` and the
    frames a platform grant forwards pass. The meter that prices a vendor's calls and the
    vendor terms a user accepts first are a vendor account's, which a kind
    declared here does not carry.
    """

    sets: frozenset[str]
    credential_for: Callable[[Caller], Awaitable[Credential]]
    configured: Callable[[], bool] = _always
    per_person: bool = True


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
