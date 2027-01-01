"""The vendor credential one grant puts on the wire, resolved per request.

A grant stores a reference, never a value, so this is where the kinds part
company: ``oauth_mcp`` mints a bearer from the connection's token store,
``header_mcp`` expands the catalog row's own headers against the user's vault,
the tier the row's probe verdict was earned against, ``platform_mcp`` sends
the built-in's configured headers, expanded from the backend's environment,
with what its credential kind gives for the caller over them, none of which
any sandbox file carries, and ``org_mcp`` asks the auth service for a shared
connector's headers or mints the member's own bearer, after reading the
account again.
All are read fresh on every call, which is what makes a rotated key and a
revoked connection take effect on the next request rather than at the next
sync. A header value also rides the sandbox's vault file for every workspace
the user runs, so for that kind resolving per request buys rotation and
revocation, not confinement.

Resolution is also the second half of revocation, for every kind. The relay
authorizes against the grant row, and a catalog row that has been deleted,
switched off, taken out of delivery by its plugin, or (for headers) repointed,
like a built-in the operator dropped or the user switched off, has no
credential to resolve -- so the call is refused here, before anything is
dialled, however long the grant row itself takes to be retired.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from src.server.database.egress_grants import (
    GRANT_KIND_HEADER_MCP,
    GRANT_KIND_ORG_MCP,
)
from src.server.database.mcp_oauth import (
    ConnectionStatus,
    get_connection,
    get_connection_by_id,
)
from src.server.database.mcp_servers import get_catalog_server
from src.server.database.user_vault_secrets import get_user_secrets_decrypted
from src.server.services.egress import builtin_parts
from src.server.services.egress.builtin_parts import Caller
from src.server.services.egress.errors import RelayError, RelayRejection
from src.server.services.egress.platform_accounts import PlatformServer
from src.server.services.mcp_oauth.lifecycle import (
    AccessToken,
    TokenUnavailable,
    ensure_fresh_access_token,
)
from harness.config.core import DATA_TOKEN_AUTH, MCPConfig
from src.utils.egress_guard import RESERVED_HEADERS

if TYPE_CHECKING:
    from harness.config.core import MCPServerConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class VendorCredential:
    """The headers this call authenticates with, and the bundle they came from.

    ``token`` is set only where there is a rotating one behind the headers: it
    is what the vendor's 401 is re-examined against, and its absence is what
    says a 401 is the vendor's final answer rather than a stale-token race.
    """

    headers: Mapping[str, str] = field(default_factory=dict)
    token: AccessToken | None = None
    #: The version of a credential kind's credential among the headers,
    #: which ``CredentialKind.invalidate`` is handed back.
    version: str | None = None


async def resolve_vendor_credential(
    grant: Mapping[str, Any],
    canonical: Any = None,
    *,
    platform: PlatformServer | None = None,
    caller: Caller | None = None,
) -> VendorCredential:
    """Ready the credential for one authorized grant, or refuse the request.

    ``canonical`` is the frame being relayed, which an organization
    connector's credential request names. ``platform`` is the built-in a
    platform grant names, already resolved by ``platform_server``, and
    ``caller`` who its credential kind is asked for.
    """
    if platform is not None:
        if caller is None:
            raise TypeError("a platform grant's credential is asked for a caller")
        return await _platform_credential(caller, platform)
    kind = grant.get("kind")
    if kind == GRANT_KIND_HEADER_MCP:
        return await _header_credential(grant)
    if kind == GRANT_KIND_ORG_MCP:
        return await _org_credential(grant, canonical)
    return await _oauth_credential(grant)


def _unconfigured(server_name: str, why: str) -> RelayRejection:
    """One refusal for every way a row stops being able to authenticate.

    The reason is logged rather than returned: which of them it was is a fact
    about the user's own catalog, and the caller's repair is the same in every
    case.
    """
    logger.warning("[egress_relay] no credential for server %r: %s", server_name, why)
    return RelayRejection(
        401, RelayError.NEEDS_REAUTH, "this server's credentials are not configured"
    )


def _require_deliverable(name: str, row: Mapping[str, Any] | None) -> Mapping[str, Any]:
    """The row gate both kinds share: a server the user has taken out of
    delivery has no credential to resolve, however it authenticates.

    A plugin's disable leaves its rows' own flag alone, and the plugin's is what
    takes them out of delivery, so it has to take them off the relay too.
    """
    if row is None or not row.get("enabled"):
        raise _unconfigured(name, "the row is gone or switched off")
    if row.get("plugin_enabled") is False:
        raise _unconfigured(name, "its plugin is switched off")
    return row


async def _oauth_credential(grant: Mapping[str, Any]) -> VendorCredential:
    connection_id = grant["connection_id"]
    # A connection is bound to the catalog row of its own name, so the row
    # governs this kind too: a bearer mints just as happily for a server the
    # user has switched off. Read before the mint, so a refusal never spends a
    # refresh round trip at the vendor; a connection gone entirely is left to
    # the lifecycle below, which carries the reason for it.
    connection = await get_connection_by_id(connection_id)
    if connection is not None:
        _require_deliverable(
            connection.server_name,
            await get_catalog_server(connection.user_id, connection.server_name),
        )
    try:
        token = await ensure_fresh_access_token(connection_id)
    except TokenUnavailable as e:
        if e.reason == "refresh_in_progress":
            raise RelayRejection(503, RelayError.REFRESH_IN_PROGRESS)
        raise RelayRejection(401, RelayError.NEEDS_REAUTH, e.reason)
    # A grant no sync has rewritten since the user signed in somewhere else
    # still dials the old address, where neither this token nor the consent
    # given with it belongs.
    if not token.belongs_at(grant.get("destination_url")):
        raise _unconfigured(
            connection.server_name if connection is not None else "",
            "the connection now signs in somewhere else",
        )
    return VendorCredential(headers={"authorization": token.header()}, token=token)


def _org_unavailable(grant: Mapping[str, Any], why: str) -> RelayRejection:
    logger.warning(
        "[egress_relay] organization connector %r refused for user %s: %s",
        grant.get("server_name"), grant.get("user_id"), why,
    )
    return RelayRejection(
        403,
        RelayError.ORG_CONNECTOR_UNAVAILABLE,
        "this connector is not offered by the user's organization",
    )


def _org_unreachable() -> RelayRejection:
    return RelayRejection(
        503,
        RelayError.ORG_UNREACHABLE,
        "the organization connector's credential could not be obtained",
        retry_after=30,
    )


async def _org_credential(
    grant: Mapping[str, Any], canonical: Any
) -> VendorCredential:
    """An organization connector's credential, with the account read again.

    The definitions come from the cached membership, so a member removed, a
    connector withdrawn or repointed, or an account that cannot be read is
    refused here at its next call, whatever the grant row still says. Nothing
    falls back to another credential: a shared connector's headers come from
    the auth service for this call alone, and one members sign in to spends
    only the member's own connection, given for the connector's url.
    """
    from src.server.services.mcp_config import same_consented_url, servable_member_connection
    from src.server.services.org_connectors import (
        CredentialRefused,
        CredentialUnavailable,
        connector_with_id,
        org_connectors_for,
        shared_credential,
    )

    user_id = str(grant["user_id"])
    connectors = await org_connectors_for(user_id)
    if connectors is None:
        logger.warning(
            "[egress_relay] organization connector %r refused for user %s: "
            "the account is unknown",
            grant.get("server_name"), user_id,
        )
        raise _org_unreachable()
    connector_id = str((grant.get("resolver_config") or {}).get("connector_id") or "")
    connector = connector_with_id(connectors, connector_id) if connector_id else None
    if connector is None:
        raise _org_unavailable(grant, "the organization no longer lists it")
    if not same_consented_url(connector.url, grant.get("destination_url")):
        raise _org_unavailable(grant, "it now points somewhere else")

    if connector.auth == "shared":
        try:
            headers = await shared_credential(
                user_id,
                connector,
                method=getattr(canonical, "method", None),
                tool=getattr(canonical, "tool_name", None),
            )
        except CredentialRefused:
            raise _org_unavailable(grant, "the auth service refused it") from None
        except CredentialUnavailable:
            raise _org_unreachable() from None
        # No token: a static credential, so the vendor's 401 is its answer.
        return VendorCredential(headers=headers)

    connection_id = grant.get("connection_id")
    connection = await get_connection_by_id(connection_id) if connection_id else None
    if not servable_member_connection(connector, connection) or connection.user_id != user_id:
        # Includes a grant written while the connector was shared: the
        # member has not signed in to it since it became theirs to sign in to.
        raise RelayRejection(
            401, RelayError.ORG_SIGN_IN_REQUIRED, "sign in to this connector in Plugins"
        )
    try:
        token = await ensure_fresh_access_token(connection.connection_id)
    except TokenUnavailable as e:
        if e.reason == "refresh_in_progress":
            raise RelayRejection(503, RelayError.REFRESH_IN_PROGRESS)
        raise RelayRejection(401, RelayError.ORG_SIGN_IN_REQUIRED, e.reason)
    # The mint read the connection again, so it may be a later sign-in's.
    if not token.belongs_at(grant.get("destination_url")):
        raise RelayRejection(
            401, RelayError.ORG_SIGN_IN_REQUIRED, "the connection now signs in somewhere else"
        )
    return VendorCredential(headers={"authorization": token.header()}, token=token)


async def _header_credential(grant: Mapping[str, Any]) -> VendorCredential:
    from src.server.services.mcp_config import same_consented_url
    from src.server.services.mcp_probe import (
        RejectedHeaderValue,
        resolve_header_refs,
        vault_ref_names,
    )

    name = grant.get("server_name") or ""
    user_id = grant["user_id"]
    row = _require_deliverable(name, await get_catalog_server(user_id, name))
    # ``http`` exactly, the same predicate that earns the grant: the relay
    # dials streamable HTTP, so a row edited onto legacy ``sse`` is one the
    # next sync will retire and one no call should be resolved for meanwhile.
    if row.get("transport") != "http":
        raise _unconfigured(name, "the row is no longer streamable HTTP")
    # A connection that has not been revoked still claims the row, whatever
    # its state: the user was told these headers are not sent while the server
    # is OAuth-connected, and an expired token must not quietly change that.
    connection = await get_connection(user_id, name)
    if connection is not None and connection.status is not ConnectionStatus.REVOKED:
        raise _unconfigured(name, "an OAuth connection claims this row")
    # The address the grant was issued for is the address these headers belong
    # to. An edit that repoints the row wins the next sync, and until then this
    # is what keeps the key for one host from being sent to another.
    if not same_consented_url(row.get("url"), grant.get("destination_url")):
        raise _unconfigured(name, "the row now points somewhere else")
    refs = vault_ref_names((row.get("headers") or {}).values())
    # The vault, which is what host-side discovery resolved to earn this row's
    # verdict.
    try:
        headers, missing = resolve_header_refs(
            row.get("headers"),
            await get_user_secrets_decrypted(user_id, refs) if refs else {},
        )
    except RejectedHeaderValue as e:
        raise _unconfigured(
            name, f"header {e.header!r} resolves to a value HTTP cannot frame"
        ) from e
    if missing:
        # Sending the literal ``${vault:NAME}`` would come back as a rejected
        # key, which reads as a wrong credential rather than an absent one.
        raise _unconfigured(name, "missing vault secret(s): " + ", ".join(missing))
    # Lowercased for the reason ``_vendor_headers`` normalizes: a row spelling
    # a header the allowlist also passes would otherwise put it on the wire
    # twice. The row supplies authentication and nothing else: a name in
    # ``RESERVED_HEADERS`` would route the vendor on one the policy never saw,
    # overwrite what the MCP client negotiated, or corrupt the framing the
    # relay builds. That set is shared with the host probe and the sandbox
    # runtime so one row reads the same on all three.
    return VendorCredential(
        headers={
            k.lower(): v for k, v in headers.items() if k.lower() not in RESERVED_HEADERS
        }
    )


def _builtin_server(name: str) -> MCPServerConfig | None:
    """The operator's config for built-in ``name``, if it still declares one."""
    from src.server import runtime

    config = runtime.agent_config
    if config is None:
        return None
    return next((s for s in config.mcp.servers if s.name == name and s.enabled), None)


async def platform_server(grant: Mapping[str, Any]) -> PlatformServer:
    """The built-in a platform grant names, as the operator's config declares
    it now, or the refusal.

    Read per request rather than trusted from the grant row, for the reason
    the other kinds re-read their row: a deploy that drops the server, its
    credential or its address, a user who switches it off for the account,
    and one its audience no longer admits, have to stop the relay spending
    the key before the next sync retires the grant.

    Of these, only the user's own switch is theirs to undo, so only it gets
    the reconnect answer a user's own server gets. The rest are the
    deployment's config, which the user never connected and cannot repair,
    so they get the operator's ``server_unconfigured``.
    """
    from src.server import runtime
    from src.server.database.shared_workspaces import is_holder
    from src.server.services.mcp_audience import admitted
    from src.server.services.mcp_config import account_disabled_builtins
    from src.server.services.shared_workspaces.holder import withheld_from_holder

    name = grant.get("server_name") or ""
    server = _builtin_server(name)
    if server is None or not server.relay_bound:
        raise builtin_parts.server_unconfigured(
            name, "the built-in is gone or is not reached through the relay"
        )
    # A grant written before the server became one a holder goes without
    # outlives the change until the next sync: refused as a grant that is
    # not there, which is what the sync leaves.
    if is_holder(grant["user_id"]) and withheld_from_holder(server):
        raise RelayRejection(404, RelayError.NOT_FOUND)
    kind = None
    if server.auth not in (None, DATA_TOKEN_AUTH):
        kind = builtin_parts.credential_kinds().get(server.auth)
        if kind is None:
            raise builtin_parts.server_unconfigured(
                name, "no running part declares its credential kind"
            )
    if server.url != grant.get("destination_url"):
        raise builtin_parts.server_unconfigured(name, "the built-in now points somewhere else")
    if name in await account_disabled_builtins(grant["user_id"]):
        raise _unconfigured(name, "the user has switched it off")
    # Last of the refusals that read nothing of the frame, since it may wait
    # on a source, and before any that do: a user the audience does not
    # admit, with a grant written while it did or a frame written by hand,
    # learns nothing of the server's tools from a refusal, and gets the
    # answer a grant that is not there gets. A refusal above may answer
    # otherwise, of the user's own grant and the deployment's config only.
    # Read now; only an unknown answer is kept, briefly (``mcp_audience``).
    if server.audience is not None and not await admitted(server, grant["user_id"]):
        logger.info(
            "[egress_relay] built-in %r refused for user %s: its audience does not admit them",
            name, grant["user_id"],
        )
        raise RelayRejection(404, RelayError.NOT_FOUND)
    # The operator's networks are for a server that opted into the relay; a
    # vendor's address on a credential kind alone stays public, whatever its
    # DNS answers.
    mcp = getattr(runtime.agent_config, "mcp", None)
    networks = mcp.allowed_networks if server.relay and isinstance(mcp, MCPConfig) else ()
    return PlatformServer(config=server, kind=kind, networks=networks)


async def _platform_credential(caller: Caller, platform: PlatformServer) -> VendorCredential:
    """The server's configured headers, expanded from the backend's
    environment, with what its credential kind gives for the caller over
    them (``builtin_parts.call_credential``)."""
    credential = await builtin_parts.call_credential(platform.config, platform.kind, caller)
    return VendorCredential(headers=dict(credential.headers), version=credential.version)
