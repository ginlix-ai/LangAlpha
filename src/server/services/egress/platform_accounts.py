"""The vendor accounts the host keeps per user for built-in servers.

A credential kind that carries an account (``AccountKind``) sends the user's
key on that account, and pairs it with the meter that prices
the vendor's calls and the terms the user accepts first, so the relay, the
meter and the charge read one declaration and no generic module names a
vendor.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar

from harness.config.core import DATA_TOKEN_AUTH
from src.server.services.egress import builtin_parts
from src.server.services.egress.builtin_parts import Caller, Credential, CredentialKind
from src.server.services.egress.errors import AccountUnavailable, RelayError, RelayRejection
from src.utils.egress_guard import Network

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from harness.config.core import MCPServerConfig
    from src.server.services.egress.metering import Meter


@dataclass(frozen=True)
class PlatformAccount:
    #: The user's key; raises ``AccountUnavailable`` when none can be had,
    #: or ``RelayRejection`` when the user may not have one yet. Never
    #: creates the account: without one it asks for the vendor's terms.
    key_for: Callable[[str], Awaitable[str]]
    #: Creates the user's account unless they have one, run when they accept
    #: the vendor's terms; raises as ``key_for`` does.
    provision: Callable[[str], Awaitable[None]]
    #: Replaces the user's key if the vendor no longer accepts it, run in the
    #: background after a call answered with a tool error, which is how a
    #: vendor may report a revoked key; the next call sends the replacement.
    #: Never raises.
    recheck_key: Callable[[str], Awaitable[None]]
    #: Whether the deployment holds what ``key_for`` needs to give any user a
    #: key; read at startup.
    configured: Callable[[], bool]
    meter: Meter
    #: The vendor's Terms of Service, which the user accepts to have their
    #: account created (``services.vendor_terms``).
    vendor: str
    name: str
    terms_url: str


@dataclass(frozen=True, kw_only=True)
class AccountKind(CredentialKind):
    """A credential kind whose credential is the user's key on a vendor
    account the host keeps for them: its paid calls are priced by the
    account's meter, and the account is created only once the user accepts
    the vendor's terms."""

    codes: ClassVar[frozenset[RelayError]] = CredentialKind.codes | {RelayError.TERMS_REQUIRED}

    account: PlatformAccount


def account_kind(account: PlatformAccount) -> AccountKind:
    """The credential kind that sends the user's key on ``account`` as a
    bearer token."""

    async def credential_for(caller: Caller) -> Credential:
        from src.server.services.vendor_terms import TERMS_REQUIRED

        try:
            key = await account.key_for(caller.user_id)
        except AccountUnavailable as e:
            logger.warning(
                "[egress_relay] no %s key for user %s: %s",
                caller.server_name, caller.user_id, e.code,
            )
            if e.code == TERMS_REQUIRED:
                raise RelayRejection(
                    403,
                    RelayError.TERMS_REQUIRED,
                    f"the user has not accepted {account.name}'s Terms of Service",
                ) from e
            raise RelayRejection(
                503 if e.retryable else 403,
                RelayError.CREDENTIAL_UNAVAILABLE,
                "this service's account could not be set up for this user",
                retry_after=30 if e.retryable else None,
            ) from e
        return Credential(headers={"authorization": f"Bearer {key}"})

    def missing() -> str | None:
        if account.configured():
            return None
        return f"the keys or settings {account.name} needs are not configured"

    return AccountKind(
        sets=frozenset({"authorization"}),
        credential_for=credential_for,
        missing=missing,
        account=account,
    )


def platform_accounts() -> dict[str, PlatformAccount]:
    """The accounts of the credential kinds a server here may name that carry
    one, by ``MCPServerConfig.auth`` word."""
    return {
        word: kind.account
        for word, kind in builtin_parts.credential_kinds().items()
        if isinstance(kind, AccountKind)
    }


@dataclass(frozen=True)
class PlatformServer:
    """A platform grant's built-in as the operator's config declares it now,
    with the credential kind its ``auth`` names (None for one the relay
    reaches with its configured headers alone), and the networks the
    operator lets the relay dial built-ins on."""

    config: MCPServerConfig
    kind: CredentialKind | None
    networks: tuple[Network, ...] = ()

    @property
    def account(self) -> PlatformAccount | None:
        return self.kind.account if isinstance(self.kind, AccountKind) else None


def meter_for_vendor(vendor: str) -> Meter | None:
    """The meter whose ledger rows carry ``vendor``."""
    return next(
        (a.meter for a in platform_accounts().values() if a.meter.vendor == vendor), None
    )


def disable_unreachable_platform_servers(config: Any) -> None:
    """Turn off, at startup, each relay-bound built-in no call could reach:
    the egress relay is off (no ``EGRESS_RELAY_SECRET``), or the deployment
    lacks what its credential kind needs (``CredentialKind.missing``).

    The relay is the only path to such a server: the sandbox is given no
    vendor URL and no key. Left on, its tools are listed and every call
    fails, so it is turned off and said so instead.
    """
    from src.config.env import EGRESS_RELAY_SECRET

    kinds = builtin_parts.credential_kinds()
    servers = getattr(getattr(config, "mcp", None), "servers", None) or []
    for server in servers:
        if not server.enabled or server.source != "builtin" or not server.relay_bound:
            continue
        kind = kinds.get(server.auth or "")
        if not EGRESS_RELAY_SECRET:
            reason = "it is reached only through the egress relay, and EGRESS_RELAY_SECRET is unset"
        elif kind is None:
            if server.auth in (None, DATA_TOKEN_AUTH):
                continue
            # Refused at load; a config built another way still never runs
            # on a word with nothing behind it.
            reason = f"no running part declares the credential kind {server.auth!r}"
        elif (missing := kind.missing()) is not None:
            reason = (
                missing
                if isinstance(kind, AccountKind)
                else f"its credential kind {server.auth!r} cannot run here: {missing}"
            )
        else:
            continue
        server.enabled = False
        logger.warning("MCP server %r is turned off: %s", server.name, reason)


def platform_accounts_configured() -> bool:
    """Whether the operator's config declares any server on a platform account."""
    from src.server import runtime

    config = runtime.agent_config
    if config is None:
        return False
    accounts = platform_accounts()
    return any(s.enabled and s.auth in accounts for s in config.mcp.servers)
