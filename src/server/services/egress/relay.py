"""The egress relay's per-request pipeline: authenticate → authorize → attach
the vendor credential → stream the exchange through.

Stateless per request (``--workers N`` free): the sandbox proves itself with a
relay JWT, the grant row authorizes exactly one destination captured at grant
creation, and the vendor credential is resolved fresh from Postgres each call
(``credentials.py`` per kind), so rotation and revocation are instant by
construction, with zero sandbox convergence.

Header discipline is allowlist-both-ways: the sandbox's relay Authorization
never reaches the vendor; the vendor's Set-Cookie / WWW-Authenticate never
reach the sandbox.
"""

from __future__ import annotations

import http.cookiejar
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import httpx
from mcp.shared.inbound import (
    MCP_METHOD_HEADER,
    MCP_NAME_HEADER,
    NAME_BEARING_METHODS,
    encode_header_value,
)

from harness.config.core import MCPConfig
from src.config.env import EGRESS_RELAY_SECRET
from src.server.database.egress_grants import (
    GRANT_KIND_HEADER_MCP,
    GRANT_KIND_OAUTH_MCP,
    GRANT_KIND_ORG_MCP,
    GRANT_KIND_PLATFORM_MCP,
    fetch_grant_for_relay,
)
from src.server.services import connector_families
from src.server.services.activity import host_of
from src.server.services.egress.errors import Dispatch, RelayError, RelayRejection
from src.server.services.egress.naming import folded_contains
from src.server.services.egress.credentials import (
    VendorCredential,
    platform_server,
    resolve_vendor_credential,
)
from src.server.services.egress.policy_gate import PolicyGate
from src.server.services.egress.jsonrpc import (
    MAX_BODY_BYTES,
    CanonicalRequest,
    JsonRpcRejected,
    canonicalize_request,
    colliding_keys,
    with_client,
)
from src.server.services.egress.builtin_parts import Caller
from src.server.services.egress.caller_identity import client_info
from src.server.services.egress.host_arguments import fill_host_arguments
from src.server.services.egress.platform_accounts import PlatformServer
from src.server.services.egress.relay_jwt import (
    CALLER_HOST,
    RelayClaims,
    RelayJwtError,
    validate_relay_jwt,
)
from src.server.services.mcp_oauth import SERVABLE
from src.server.services.mcp_oauth.discovery import schedule_catalog_discovery
from src.server.services.mcp_oauth.lifecycle import (
    TokenUnavailable,
    mark_connection_needs_reauth,
    renew_rejected_token,
)
from src.utils.egress_guard import (
    EgressBlockedError,
    PinnedTarget,
    pin_public_url,
)
from src.utils.guarded_fetch import compressed_coding, gzip_only
from src.utils.host_pools import HostPoolTransport
from src.utils.refusals import refused

if TYPE_CHECKING:
    from src.server.services.connector_families import GovernedFrame

logger = logging.getLogger(__name__)

# Timeout ladder (spec §D): the router enforces the 55s wall clock around the
# whole exchange, and a built-in with its own ``timeout_seconds`` moves it to
# that limit for a tools/call (``call_limit``). The read timeout, which is per
# read and also covers the wait for the response headers, is never shorter
# than the call's wall clock: a vendor that sends nothing until it answers is
# then answered by the wall clock (504 ``wall_clock``), which started first,
# and never cut by the read as unreachable.
CONNECT_TIMEOUT_S = 5.0
WRITE_TIMEOUT_S = 10.0
WALL_CLOCK_S = 55.0
READ_IDLE_TIMEOUT_S = WALL_CLOCK_S

# Ceiling on one relayed response, mirroring the sandbox client's own
# ``_REPLY_MAX_BYTES``. The wall clock bounds how LONG a vendor may stream, not
# how MUCH: 55s of a fast connection is hundreds of megabytes. That was survivable
# while every terminal consumer sat in a disposable per-user interpreter that
# capped itself; the host-side direct client reads the whole body into the API
# worker, where the parsed objects are a multiple of the bytes again and the
# container's memory limit is shared by every worker. Cut here rather than in
# either client so both paths and both agents are covered by one bound.
MAX_RESPONSE_BYTES = 16 * 1024 * 1024

# Connection pool. httpx defaults keepalive_expiry to 5s, which is shorter than
# the model latency between two execute_code blocks — so every burst of MCP
# calls would re-pay a TCP+TLS handshake (~2 RTT) to the vendor. Holding idle
# connections across a turn is the whole point of pooling here. Holding them
# longer than a vendor does is safe only over HTTP/1.1; see get_relay_client.
# Over HTTP/1.1 every call in flight holds a connection of its own, and the
# pool closes a connection that goes idle while it holds more than the
# keep-alive cap, so a cap below the connection limit turned every call past
# it into a fresh handshake. An idle connection costs one descriptor, and the
# expiry and the close check clear dead ones. The limits hold per vendor
# hostname, each of which has a pool of its own (see get_relay_client).
KEEPALIVE_EXPIRY_S = 300.0
MAX_UPSTREAM_CONNECTIONS = 200
MAX_KEEPALIVE_CONNECTIONS = MAX_UPSTREAM_CONNECTIONS

# Sandbox → vendor: only what the generated MCP client legitimately sends.
# mcp-method / mcp-name carry the 2026-07-28 stateless negotiation (server/
# discover, per-call routing); without them a modern server can't negotiate
# through the relay and every OAuth connector silently pins to the legacy
# handshake.
REQUEST_HEADER_ALLOWLIST = frozenset(
    {
        "accept",
        "content-type",
        "mcp-protocol-version",
        "mcp-session-id",
        "mcp-method",
        "mcp-name",
    }
)
# Vendor → sandbox: transport essentials plus the vendor's backoff hint.
RESPONSE_HEADER_ALLOWLIST = frozenset(
    {"content-type", "mcp-session-id", "mcp-protocol-version", "retry-after"}
)


@dataclass
class PreparedRelay:
    claims: RelayClaims
    grant: dict
    canonical: CanonicalRequest
    credential: VendorCredential
    #: The destination as pinned before the credential was read; what
    #: ``open_upstream`` dials.
    target: PinnedTarget
    #: A call to a tool its connector family governs, as the family let it
    #: through: claimed right before it is sent, audited once answered.
    governed: GovernedFrame | None = None
    #: The built-in a platform grant names, resolved once for the request.
    platform: PlatformServer | None = None
    #: Who a platform grant's credential was asked for.
    caller: Caller | None = None


_client: httpx.AsyncClient | None = None


def get_relay_client() -> httpx.AsyncClient:
    """Lazy per-worker upstream client, with one connection pool per vendor
    hostname: a request is sent to the pinned IP, and a pool keyed by that IP
    alone would carry one vendor's request inside another's TLS session."""
    global _client
    if _client is None or _client.is_closed:
        _client = httpx.AsyncClient(
            transport=HostPoolTransport(
                # HTTP/1.1, because httpcore checks an idle HTTP/1.1
                # connection for a server-side close before reusing it and
                # checks an HTTP/2 one only against our own expiry. A vendor
                # edge that drops idle connections sooner than
                # KEEPALIVE_EXPIRY_S (IBKR's does at about two minutes) then
                # failed the first call after a quiet spell with
                # RemoteProtocolError in a millisecond, an order call included.
                http2=False,
                trust_env=False,
                limits=httpx.Limits(
                    max_connections=MAX_UPSTREAM_CONNECTIONS,
                    max_keepalive_connections=MAX_KEEPALIVE_CONNECTIONS,
                    keepalive_expiry=KEEPALIVE_EXPIRY_S,
                ),
            ),
            follow_redirects=False,
            trust_env=False,
            # Every user's calls share this client, so it has to be stateless:
            # a jar that accepts no domain keeps one vendor's Set-Cookie from
            # riding the next user's request to the same host.
            cookies=http.cookiejar.CookieJar(
                policy=http.cookiejar.DefaultCookiePolicy(allowed_domains=[])
            ),
            timeout=httpx.Timeout(
                connect=CONNECT_TIMEOUT_S,
                write=WRITE_TIMEOUT_S,
                read=READ_IDLE_TIMEOUT_S,
                pool=CONNECT_TIMEOUT_S,
            ),
        )
    return _client


async def close_relay_client() -> None:
    global _client
    if _client is not None and not _client.is_closed:
        await _client.aclose()
    _client = None


def call_limit(prepared: PreparedRelay) -> float | None:
    """The wall clock this request runs under in place of ``WALL_CLOCK_S``,
    or None: a tools/call to a built-in the operator gave a time limit, as
    its config declares it now. A handshake or a tool list keeps the fixed
    clock, since the computer gives those its own shorter budget."""
    if prepared.platform is None or prepared.canonical.method != "tools/call":
        return None
    return prepared.platform.config.timeout_seconds


def longest_wall_clock() -> float:
    """The longest a relayed request may run on this deployment: the fixed
    wall clock, or a built-in's own limit past it."""
    from src.server import runtime

    mcp = getattr(runtime.agent_config, "mcp", None)
    servers = mcp.servers if isinstance(mcp, MCPConfig) else ()
    return max(
        [WALL_CLOCK_S, *(s.timeout_seconds for s in servers if s.timeout_seconds is not None)]
    )


def authenticate_relay(authorization: str | None) -> RelayClaims:
    """Validate the sandbox's relay JWT — no body required.

    Callers authenticate BEFORE buffering the request body, so an
    unauthenticated client can never stream an arbitrary payload into worker
    memory (the grant lookup and body read both come after this returns).
    """
    if not EGRESS_RELAY_SECRET:
        raise RelayRejection(503, RelayError.RELAY_DISABLED)
    if not authorization or not authorization.lower().startswith("bearer "):
        raise RelayRejection(401, RelayError.RELAY_AUTH)
    try:
        return validate_relay_jwt(
            EGRESS_RELAY_SECRET, authorization.split(" ", 1)[1].strip()
        )
    except RelayJwtError:
        raise RelayRejection(401, RelayError.RELAY_AUTH)


# The grants that reach a server the user added themselves.
_OWN_SERVER_GRANTS = frozenset({GRANT_KIND_OAUTH_MCP, GRANT_KIND_HEADER_MCP})


def log_governed_frame(prepared: PreparedRelay, status: int) -> None:
    """A governed call's audit, written where the vendor's answer is known;
    its family writes it, since only the family knows what the call was."""
    if prepared.governed is not None:
        prepared.governed.audit(prepared.claims.identity or "-", status)


def log_org_frame(prepared: PreparedRelay, status: int) -> None:
    """Who used an organization connector, as the vendor answered.

    The organization is accountable for these calls, so each one is written
    down where it can be attributed; the line names the call and never its
    credential.
    """
    grant = prepared.grant
    if grant.get("kind") != GRANT_KIND_ORG_MCP:
        return
    logger.info(
        "[egress_relay] org_connector id=%s user=%s workspace=%s tool=%s status=%s",
        (grant.get("resolver_config") or {}).get("connector_id") or "-",
        grant["user_id"],
        prepared.claims.workspace_id or "-",
        prepared.canonical.tool_name or prepared.canonical.method or "-",
        status,
    )


def _grant_is_reachable(grant: Mapping[str, object], claims: RelayClaims) -> bool:
    """Whether the token's holder is on the machine the grant belongs to.

    One grant row serves every project on a computer, so the machine decides
    whenever both sides name one, and then it decides alone: falling back to
    the project after two machines disagree would be two rules at once. That
    is not a widening, since projects on one computer share the sandbox the
    credential file lives in and can already read each other's grant ids off
    disk. A side that names no machine (a row the backfill left unbound, a
    token minted before its session resolved one) is judged by exact project
    equality instead, which reaches nothing the old rule did not. The user is
    compared alongside this either way, so no shape here crosses an account.
    """
    grant_machine = grant.get("computer_id")
    if grant_machine and claims.computer_id:
        return grant_machine == claims.computer_id
    return grant["workspace_id"] == claims.workspace_id


async def prepare_relay(
    grant_id: str,
    *,
    claims: RelayClaims,
    raw_body: bytes,
    headers: Mapping[str, str] | None = None,
) -> PreparedRelay:
    """Authorize the grant + ready the vendor token (sandbox already authed)."""
    try:
        canonical = canonicalize_request(raw_body)
    except JsonRpcRejected as e:
        raise RelayRejection(400, RelayError.BAD_REQUEST, str(e))
    # An answer to a vendor's question passes every check keyed on a method,
    # and on a session-era vendor it is what lets a confirmed call run. The
    # host answers only what a gate let through; the sandbox has no question
    # of its own to answer, since its client never offers to be asked.
    if canonical.method is None and claims.caller != CALLER_HOST:
        raise RelayRejection(
            403, RelayError.METHOD_BLOCKED, "only the host answers a server's request"
        )

    grant = await fetch_grant_for_relay(grant_id)
    # Absent, revoked, and wrong-scope all answer the same 404 — the relay is
    # never an oracle for other users' grant ids.
    #
    # A grant is reachable from the machine it was written for (see
    # ``_grant_is_reachable``) and only by its owner. The user claim is what
    # fixes the account; the sandbox_id claim is still audit-only, since a
    # sandbox is one machine's current identity rather than an authority of its
    # own.
    if (
        grant is None
        or grant["grant_status"] != "active"
        or not _grant_is_reachable(grant, claims)
        or grant["user_id"] != claims.user_id
    ):
        raise RelayRejection(404, RelayError.NOT_FOUND)
    # A host whose pack does not run here would otherwise pass as an ordinary
    # server, with none of the checks that pack keeps for it below.
    if connector_families.unserved(grant.get("destination_url")) is not None:
        raise RelayRejection(
            403,
            RelayError.POLICY_WITHHELD,
            connector_families.UNSERVED_REASON,
        )

    # Read on every frame, so a sandbox left running from before a
    # suspension or a policy reaches nothing either now withholds.
    gate = PolicyGate(
        str(grant["user_id"]), via="relay", caller=claims.caller,
        workspace_id=grant.get("workspace_id"),
    )
    # A grant to a connection names no server, so the connection stands for it.
    server = grant.get("server_name") or _grant_label(grant)
    if await gate.suspended():
        raise RelayRejection(
            403, RelayError.ACCOUNT_SUSPENDED, "this account's access has ended"
        )
    if grant["kind"] in _OWN_SERVER_GRANTS and (
        withheld := await gate.own_server(
            grant["destination_url"], server=server, tool=canonical.tool_name,
            host=host_of(grant.get("destination_url")),
        )
    ):
        raise RelayRejection(403, RelayError.POLICY_WITHHELD, withheld)

    # Only an OAuth grant has a connection to be servable. For a header grant
    # what stands in for this check is the credential resolution below, which
    # finds nothing to send the moment the row is gone, and an organization
    # grant is judged there alone too: a connector switched to shared ignores
    # the connection a member grant still names, and one members sign in to
    # checks its own. A platform grant's built-in is resolved here, before any
    # check reads it.
    if grant["kind"] == GRANT_KIND_OAUTH_MCP and grant["connection_status"] not in SERVABLE:
        raise RelayRejection(401, RelayError.NEEDS_REAUTH)
    platform = (
        await platform_server(grant) if grant["kind"] == GRANT_KIND_PLATFORM_MCP else None
    )

    # HTTP-verb grant policy (defaults to ["POST"]). The route is POST-only
    # today, so this bites only when a grant is deliberately narrowed to [].
    if "POST" not in (grant.get("allowed_methods") or []):
        raise RelayRejection(403, RelayError.METHOD_BLOCKED, "POST not in grant policy")

    # The member of a running family the destination belongs to, judged on
    # the address the grant was issued for and never on the row's name: the
    # family whose rules are read below is the one about to be dialled.
    member = connector_families.member_for_url(grant["destination_url"])
    if member is not None and not _reads_a_page(canonical, claims):
        _check_frame(canonical, _GOVERNED_METHODS, "connection", grant=grant)
    if canonical.method == "tools/call":
        # Judged on the consent and today's groups, as the host's own path is
        # (``connection_standing``), not on anything the grant stored: a tool
        # joins a group between two syncs of the workspace holding it. No
        # consent on record, or no connection to hold one, grants no group.
        policy = connector_families.curated(member)
        denied = policy.denied_tools(grant.get("granted_capabilities") or ())
        if not policy.permits(canonical.tool_name or "", denied):
            refused(
                logger, "relay.tool_blocked",
                "refused tool %r on grant %s (%s): the connector policy or grant forbids it",
                canonical.tool_name, _grant_label(grant), member or "no family",
                key=(_grant_label(grant), canonical.tool_name),
            )
            raise RelayRejection(
                403,
                RelayError.TOOL_BLOCKED,
                "tool refused by this connection's policy",
            )
        # A tool bound directly to the model has no sandbox wrapper, and this
        # is what keeps it that way: the policy middleware gates the direct
        # call, and a sandbox that could reach the same tool by hand-writing
        # the frame would have a path around it. The host's own relay calls
        # carry the claim that lifts this refusal; a token without one is the
        # sandbox, whatever minted it.
        direct_only = grant.get("tool_direct_only")
        if (
            direct_only
            and claims.caller != CALLER_HOST
            and folded_contains(direct_only, canonical.tool_name)
        ):
            refused(
                logger, "relay.tool_blocked",
                "refused tool %r on grant %s (%s) from the sandbox: it is bound "
                "directly to the model",
                canonical.tool_name, _grant_label(grant), member or "no family",
                key=(_grant_label(grant), canonical.tool_name),
            )
            raise RelayRejection(
                403,
                RelayError.TOOL_BLOCKED,
                "tool is bound directly to the model and is not callable from the sandbox",
            )
        # A built-in's declared tools are enforced here as well as in the
        # generated wrappers: the sandbox can write a frame by hand, and every
        # tool on a platform account bills the deployment. Exact, not folded:
        # the meter prices exact names, so a respelling the vendor still runs
        # would otherwise be priced as an unknown tool.
        offered = platform.config.tools if platform is not None else None
        if offered is not None and canonical.tool_name not in offered:
            refused(
                logger, "relay.tool_blocked",
                "refused tool %r on built-in server %s: the server's config does not offer it",
                canonical.tool_name, platform.config.name,
                key=(platform.config.name, canonical.tool_name),
            )
            raise RelayRejection(
                403, RelayError.TOOL_BLOCKED, "tool is not offered on this server"
            )
    if platform is not None:
        _check_frame(canonical, _PLATFORM_METHODS, "server", grant=grant)
    if canonical.method == "tools/call":
        # Whatever bound the tool or approved the call, a frame that reaches
        # the vendor passes here.
        if withheld := await gate.family_rule(member, canonical.tool_name or "", server=server):
            raise RelayRejection(403, RelayError.POLICY_WITHHELD, withheld)

    caller: Caller | None = None
    if platform is not None:
        caller = Caller(
            user_id=grant["user_id"],
            computer_id=claims.computer_id,
            server_name=platform.config.name,
            tool_name=canonical.tool_name,
        )
        # After every check of the frame as the computer wrote it, and
        # before anything reads it to act on it: the family's approval, the
        # meter, the vendor. The deployment is the client a built-in's vendor
        # deals with, whatever the computer called itself.
        canonical = with_client(canonical, client_info)
        if len(canonical.body) > MAX_BODY_BYTES:
            raise RelayRejection(
                400, RelayError.BAD_REQUEST, f"JSON-RPC body exceeds {MAX_BODY_BYTES} bytes"
            )
        canonical = await fill_host_arguments(canonical, platform.config, caller)

    governed: GovernedFrame | None = None
    if canonical.method == "tools/call":
        tool = canonical.tool_name or ""
        # A governed tool's every call is the family's to authorise; it
        # refuses with the relay's own rejection.
        family = connector_families.governing_family(member, tool)
        if family is not None and member is not None:
            # What the family approved is read off these arguments. Two
            # spellings of one key are refused, so the value shown is the
            # value sent.
            if (pair := colliding_keys(canonical.arguments or {})) is not None:
                refused(
                    logger, "relay.colliding_arguments",
                    "refused %s %s tool %r on grant %s: arguments %r and %r name the same field",
                    getattr(family, "name", "?"), member, tool, _grant_label(grant),
                    pair[0], pair[1],
                    key=(_grant_label(grant), tool),
                )
                raise RelayRejection(
                    400,
                    RelayError.BAD_REQUEST,
                    f"arguments {pair[0]!r} and {pair[1]!r} name the same field",
                )
            try:
                governed = await family.authorize_frame(
                    member,
                    tool=tool,
                    arguments=canonical.arguments or {},
                    user_id=claims.user_id,
                    headers=headers,
                )
            except RelayRejection as e:
                # The family's own line before this one says which check failed.
                refused(
                    logger, "relay.governed_call",
                    "refused %s %s tool %r on grant %s for user %s: %s",
                    getattr(family, "name", "?"), member, tool, _grant_label(grant),
                    claims.user_id, e.code,
                    key=(_grant_label(grant), tool),
                )
                raise

    # Pinned before the credential is read, so a destination the relay will
    # not dial costs no credential request (an organization's shared one is
    # asked of the auth service on every call), and the address pinned here
    # is the one ``open_upstream`` dials.
    target = await _pin_destination(grant, platform)
    return PreparedRelay(
        claims=claims,
        grant=grant,
        canonical=canonical,
        credential=await resolve_vendor_credential(
            grant, canonical, platform=platform, caller=caller
        ),
        target=target,
        governed=governed,
        platform=platform,
        caller=caller,
    )


async def _pin_destination(
    grant: Mapping[str, Any], platform: PlatformServer | None
) -> PinnedTarget:
    # Only a built-in's address is the operator's own, so only there may the
    # networks the operator listed be dialled, and over http. A user's and an
    # organization's address are public over https whatever is listed.
    networks = platform.networks if platform is not None else ()
    try:
        if networks:
            return await pin_public_url(
                grant["destination_url"], require_https=True, allowed_networks=networks
            )
        return await pin_public_url(grant["destination_url"], require_https=True)
    except EgressBlockedError as e:
        # The destination was validated at grant creation; a failure here is
        # DNS trouble or a rebinding attempt, or an organization connector's
        # address, which no grant write checks: refuse, never resolve
        # privately. The reason (which names the vendor host and is a
        # DNS-resolution oracle) stays host-side; the sandbox gets only the
        # X-Relay-Error code.
        refused(
            logger, "relay.destination",
            "[egress_relay] destination pin failed for grant %s: %s",
            _grant_label(grant), e, key=_grant_label(grant),
        )
        raise RelayRejection(502, RelayError.DESTINATION_BLOCKED)


# What a platform grant forwards: the handshake, the tool list and tool
# calls. Any other method reaches the deployment's paid account with nothing
# that meters it. ``server/discover`` is the sandbox client's first probe.
_PLATFORM_METHODS: frozenset[str | None] = frozenset(
    {
        "initialize",
        "notifications/initialized",
        "server/discover",
        "ping",
        "tools/list",
        "tools/call",
    }
)


#: What a connection to a family's member forwards: the handshake, the tool
#: list, tool calls, a cancel, and a response (``None``), which runs nothing
#: and only the host sends one (``prepare_relay``). Every other method reaches
#: an account the family governs with nothing that governs it, so it is
#: refused rather than judged.
_GOVERNED_METHODS = _PLATFORM_METHODS | {"notifications/cancelled", None}


def _reads_a_page(canonical: CanonicalRequest, claims: RelayClaims) -> bool:
    """The host fetching the page a tool's result is shown in (an MCP App): a
    template the server publishes, with nothing of the account in it."""
    if canonical.method != "resources/read" or claims.caller != CALLER_HOST:
        return False
    params = (canonical.frame or {}).get("params")
    uri = params.get("uri") if isinstance(params, dict) else None
    return isinstance(uri, str) and uri.startswith("ui://")


def _check_frame(
    canonical: CanonicalRequest,
    allowed: frozenset[str | None],
    where: str,
    *,
    grant: Mapping[str, Any] | None = None,
) -> None:
    """Refuse a method off ``allowed``, and a ``tools/call`` sent as a
    notification: a governed call is settled from its answer, and a platform
    one is answered 202 with no result, which settles free while the vendor
    may still have run and billed the tool. ``grant`` names the log line."""
    label = _grant_label(grant) if grant is not None else "?"
    if canonical.method not in allowed:
        refused(
            logger, "relay.method_blocked",
            "refused JSON-RPC method %r on grant %s: not offered on this %s",
            canonical.method, label, where, key=(label, canonical.method),
        )
        raise RelayRejection(
            403, RelayError.METHOD_BLOCKED, f"JSON-RPC method not offered on this {where}"
        )
    if canonical.method == "tools/call" and canonical.is_notification:
        refused(
            logger, "relay.method_blocked",
            "refused tool %r on grant %s: tools/call sent as a notification, with no id",
            canonical.tool_name, label, key=(label, "tools/call notification"),
        )
        raise RelayRejection(400, RelayError.BAD_REQUEST, "tools/call needs an id")


def _grant_label(grant: Mapping[str, Any]) -> str:
    """What a log line calls the grant: the connection for one kind, the row
    for the other, since a header grant has no connection to name."""
    return str(grant.get("connection_id") or grant.get("server_name") or "?")


def _upstream_reason(e: httpx.HTTPError) -> str:
    """What the log may repeat about a failed dial.

    A ``LocalProtocolError`` quotes the header it choked on, and every header
    this path builds carries the vendor credential, so a protocol failure is
    named by type and nothing else.
    """
    return type(e).__name__ if isinstance(e, httpx.ProtocolError) else str(e)


def _vendor_headers(
    prepared: PreparedRelay,
    incoming: dict[str, str],
    admitted: Mapping[str, str] | None = None,
) -> dict[str, str]:
    # Keys normalized to lowercase: a case-preserving copy plus a title-case
    # setdefault would put the same header on the wire twice.
    headers = {
        k.lower(): v
        for k, v in incoming.items()
        if k.lower() in REQUEST_HEADER_ALLOWLIST
    }
    headers.setdefault("accept", "application/json, text/event-stream")
    headers.setdefault("content-type", "application/json")
    # The reply is passed on as it arrives, so it is asked for uncompressed: a
    # decoder expands each chunk whole before the size limit could count it.
    headers["accept-encoding"] = "identity"
    # Every check here reads the body, so the body has to be what the vendor
    # routes on too. Both headers are caller-writable, and a gateway that
    # dispatches on ``Mcp-Method`` or ``Mcp-Name`` would otherwise run a method
    # or a name no check saw. So the caller's are dropped on every frame and
    # the relay writes them from the canonical frame, the way an SDK client
    # does (``mcp.shared.inbound``), so a header-routing vendor keeps working.
    headers.pop("mcp-method", None)
    headers.pop("mcp-name", None)
    headers.update(_routing_headers(prepared.canonical))
    # What admission decided about this call for the vendor's server to
    # enforce (a paid call's ceiling, ``MeteredCall.ceiling_headers``). After
    # the filter, so a name the caller sent is overwritten, and none of these
    # names is in the allowlist, so a caller cannot send one on a call that
    # sets none.
    headers.update(admitted or {})
    # Last, and never merged with what came in: the credential is the one part
    # of this request the caller has no say in. A built-in's carries the
    # client and the caller's identity over everything else
    # (``builtin_parts.call_credential``), and none of their names is in the
    # allowlist above, so the computer can send no second copy.
    headers.update(prepared.credential.headers)
    return headers


def _routing_headers(canonical: CanonicalRequest) -> dict[str, str]:
    """``Mcp-Method`` and ``Mcp-Name`` as the frame itself gives them; none
    for a response, which names no method."""
    if canonical.method is None:
        return {}
    out = {MCP_METHOD_HEADER: encode_header_value(canonical.method)}
    params = (canonical.frame or {}).get("params")
    key = NAME_BEARING_METHODS.get(canonical.method)
    name = (
        canonical.tool_name
        if canonical.method == "tools/call"
        else params.get(key) if key is not None and isinstance(params, dict) else None
    )
    if isinstance(name, str):
        out[MCP_NAME_HEADER] = encode_header_value(name)
    return out


def _is_vendor_redirect(status: int) -> bool:
    # Every 3xx names elsewhere instead of answering, except 304, which is a
    # real response (caching passthrough). Relaying any other 3xx is useless to
    # the sandbox: Location is stripped by the response allowlist, so
    # raise_for_status there yields a bare "Redirect response" against the
    # relay's own URL. Deliberately the whole range rather than the
    # hop-following five — location-less, deprecated (305), reserved (306),
    # and future codes all land on that same bare error if passed through.
    return 300 <= status <= 399 and status != 304


def _redirect_host(location: str | None) -> str:
    # A vendor Location is untrusted and may embed signed query parameters or
    # userinfo; even the host-side log keeps only the hostname.
    if not location:
        return "<missing>"
    try:
        host = urlsplit(location).hostname
    except ValueError:
        return "<unparseable>"
    return host or "<relative>"


def _schedule_credential_recheck(grant: Mapping[str, Any]) -> None:
    """Re-probe the catalog row a vendor just turned down, at most once per
    self-heal interval.

    Header grants only. An OAuth connection has ``needs_reauth`` to carry the
    same news, and the self-heal the list route runs re-probes only rows that
    are already unreachable.
    """
    if grant.get("kind") != GRANT_KIND_HEADER_MCP:
        return
    schedule_catalog_discovery(
        grant["user_id"], grant["server_name"],
        reason="relay-rejected", throttle=True,
    )


#: Newer tokens one call is sent again with: one that rotated since it was
#: read, then one refreshed for it.
_TOKEN_RETRIES = 2


async def open_upstream(
    prepared: PreparedRelay,
    incoming_headers: dict[str, str],
    dispatch: Dispatch | None = None,
    admitted: Mapping[str, str] | None = None,
) -> httpx.Response:
    """Send the canonical body to the pinned destination, again with a newer
    token where the vendor answers 401. A vendor redirect is refused rather
    than followed or relayed on. The destination is the one ``prepare_relay``
    pinned. ``dispatch`` records how far the request got, which a paid call's
    charge depends on when this raises; ``admitted`` is the headers admission
    set for the vendor's server (``_vendor_headers``)."""
    client = get_relay_client()
    url, headers, extensions = prepared.target.pinned_kwargs(
        _vendor_headers(prepared, incoming_headers, admitted)
    )
    # A server allowed longer than the fixed clock may stay silent that long
    # (a slow query answers only at the end), so the read waits out its limit
    # and the route's wall clock, which started first, is what ends the call.
    limit = call_limit(prepared)
    timeout = (
        httpx.USE_CLIENT_DEFAULT
        if limit is None
        else httpx.Timeout(
            connect=client.timeout.connect,
            write=client.timeout.write,
            read=limit,
            pool=client.timeout.pool,
        )
    )
    if dispatch is not None:
        extensions = {**extensions, "trace": dispatch.trace}
    connection_id = prepared.grant["connection_id"]

    async def _send(hdrs: dict[str, str]) -> httpx.Response:
        try:
            request = client.build_request(
                "POST",
                url,
                headers=hdrs,
                content=prepared.canonical.body,
                extensions=extensions,
                timeout=timeout,
            )
            response = await client.send(request, stream=True)
        except httpx.HTTPError as e:
            logger.warning(
                "[egress_relay] upstream unreachable for grant %s: %s",
                _grant_label(prepared.grant), _upstream_reason(e),
            )
            raise RelayRejection(502, RelayError.UPSTREAM_UNREACHABLE)
        if dispatch is not None:
            dispatch.status = response.status_code
        if _is_vendor_redirect(response.status_code):
            # Following the hop would carry the vendor bearer to whatever host
            # the redirect names, but relaying the 3xx on is worse than useless:
            # Location is not in RESPONSE_HEADER_ALLOWLIST, so the sandbox would
            # raise a bare "redirect response" against the RELAY's own URL, with
            # nothing pointing at the vendor. Name it as its own outcome
            # instead. Only the target's host is kept even in the host-side
            # log — a vendor Location can carry signed query parameters or
            # userinfo, and the sandbox is never told any of it.
            await response.aclose()
            refused(
                logger, "relay.vendor_redirect",
                "[egress_relay] vendor redirected grant %s to host %s",
                _grant_label(prepared.grant),
                _redirect_host(response.headers.get("location")),
                key=_grant_label(prepared.grant),
            )
            raise RelayRejection(502, RelayError.VENDOR_REDIRECT)
        return response

    async def _readable(response: httpx.Response) -> httpx.Response:
        """``response``, the one whose body the route relays. Checked after
        the status is acted on, so a refused credential is still handled
        whatever coding its reply came in."""
        coding = compressed_coding(response)
        if coding is not None and not gzip_only(response):
            # Asked for an uncompressed reply, a vendor may still send gzip,
            # which the route inflates in bounded steps. Anything else would
            # be expanded whole in memory, so it is not read.
            await response.aclose()
            refused(
                logger, "relay.reply_coding",
                "[egress_relay] vendor answered grant %s in a coding the relay does not read (%s)",
                _grant_label(prepared.grant), coding, key=_grant_label(prepared.grant),
            )
            # The vendor answered, so the call is written down as the route
            # writes an answer it relays; the raise below keeps it from
            # writing it again.
            log_governed_frame(prepared, response.status_code)
            log_org_frame(prepared, response.status_code)
            raise RelayRejection(502, RelayError.REPLY_UNREADABLE)
        return response

    # Last before the send, so a second copy of a governed frame is refused
    # rather than sent.
    if prepared.governed is not None:
        try:
            await prepared.governed.claim()
        except RelayRejection as e:
            # The family's own line before this one says why.
            tool = prepared.canonical.tool_name
            refused(
                logger, "relay.governed_call",
                "refused %s tool %r on grant %s for user %s at dispatch: %s",
                connector_families.member_for_url(prepared.grant.get("destination_url")),
                tool, _grant_label(prepared.grant), prepared.claims.user_id, e.code,
                key=(_grant_label(prepared.grant), tool),
            )
            raise
    response = await _send(headers)
    if prepared.credential.token is None:
        # A static credential has no generation to race with, so the vendor's
        # refusal is its answer and the caller gets it: reporting it as a relay
        # refusal would hide which side said no. Nothing here can repair it,
        # but a row nothing re-probes stays healthy on the Plugins page and in
        # later turns while every call fails, so the relay schedules the probe
        # that records the refusal as ``credential_rejected`` and the sync that
        # follows retires the grant. A built-in's credential kind judges the
        # reply itself (``refusal_watch``): the status alone cannot say which
        # of the call's headers the vendor refused.
        if response.status_code in (401, 403):
            _schedule_credential_recheck(prepared.grant)
        return await _readable(response)
    if response.status_code != 401:
        return await _readable(response)

    # Vendor 401: a token that rotated under us, a sign-in that is gone, or a
    # call the vendor turns down in the same words. Each newer token is tried
    # once; a newer one from a sign-in at another address is not this vendor's
    # to see. A governed call, or the answer to a question asked during one,
    # renews the token and goes no further: it was let out once, under the
    # sign-in it was approved for, and a newer token may be from another.
    log_governed_frame(prepared, response.status_code)
    await response.aclose()
    sent_once = prepared.governed is not None or prepared.canonical.method is None
    rejected = prepared.credential.token
    for _ in range(_TOKEN_RETRIES):
        try:
            newer = await renew_rejected_token(connection_id, rejected)
        except TokenUnavailable as e:
            if e.reason == "refresh_in_progress":
                raise RelayRejection(503, RelayError.REFRESH_IN_PROGRESS) from e
            break
        if newer is None:
            raise _call_refused(prepared)
        if not newer.belongs_at(prepared.grant["destination_url"]):
            break
        if sent_once:
            raise _call_refused(prepared)
        headers["authorization"] = newer.header()
        retry = await _send(headers)
        if retry.status_code != 401:
            return await _readable(retry)
        await retry.aclose()
        rejected = newer
    else:
        raise _call_refused(prepared)
    # The connection owns its own status: this only reports which bundle the
    # vendor turned down, and a rotation since then makes that report moot.
    await mark_connection_needs_reauth(
        connection_id, seen_token_generation=rejected.generation
    )
    # A member's sign-in to an organization connector is repaired differently
    # from a connection of the user's own, so the sandbox is told which.
    code = (
        RelayError.ORG_SIGN_IN_REQUIRED
        if prepared.grant.get("kind") == GRANT_KIND_ORG_MCP
        else RelayError.NEEDS_REAUTH
    )
    raise RelayRejection(401, code, "vendor rejected the token")


def _call_refused(prepared: PreparedRelay) -> RelayRejection:
    """The vendor turned a working sign-in down for this call alone."""
    tool = prepared.canonical.tool_name
    refused(
        logger, "relay.call_refused",
        "[egress_relay] vendor answered 401 to %r on grant %s, whose sign-in still renews",
        tool, _grant_label(prepared.grant), key=(_grant_label(prepared.grant), tool),
    )
    return RelayRejection(
        403,
        RelayError.CALL_REFUSED,
        "the vendor refused this call though the user's sign-in works: check its "
        "arguments, an account id first (ids over 15 digits can arrive rounded, so "
        "use the field that holds the id as text); reconnect the server in Plugins "
        "only if its other calls fail too",
    )


def sandbox_response_headers(upstream: httpx.Response) -> dict[str, str]:
    headers = {
        k: v
        for k, v in upstream.headers.items()
        if k.lower() in RESPONSE_HEADER_ALLOWLIST
    }
    content_type = headers.get("Content-Type") or headers.get("content-type") or ""
    if content_type.startswith("text/event-stream"):
        # Match the app's SSE routes; GZip auto-exempts event-stream already.
        headers["Cache-Control"] = "no-cache, no-transform"
        headers["X-Accel-Buffering"] = "no"
    return headers
