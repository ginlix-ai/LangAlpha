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
from typing import Any
from urllib.parse import urlsplit

import httpx

from ptc_agent.agent.provenance.types import hash_args
from src.config.env import EGRESS_RELAY_SECRET
from src.server.database.egress_grants import (
    GRANT_KIND_HEADER_MCP,
    GRANT_KIND_OAUTH_MCP,
    GRANT_KIND_ORG_MCP,
    GRANT_KIND_PLATFORM_MCP,
    fetch_grant_for_relay,
)
from src.server.database.order_attempts import claim_dispatch, fetch_attempt_status
from src.server.services import connector_families
from src.server.services.activity import host_of
from src.server.services.brokerage_capabilities import order_tool
from src.server.services.brokerage_orders import AttemptStatus
from src.server.services.brokerages import brokerage_for_url
from src.server.services.egress import (
    Dispatch,
    RelayError,
    RelayRejection,
    folded_contains,
    header,
)
from src.server.services.egress.credentials import (
    VendorCredential,
    platform_server,
    resolve_vendor_credential,
)
from src.server.services.egress.policy_gate import PolicyGate
from src.server.services.egress.execution_token import (
    EXECUTION_HEADER,
    ExecutionTokenError,
    parse_execution_token,
    verify_execution_token,
)
from src.server.services.egress.jsonrpc import (
    CanonicalRequest,
    JsonRpcRejected,
    canonicalize_request,
)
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
    current_access_token,
    mark_connection_needs_reauth,
)
from src.server.utils.egress_guard import (
    EgressBlockedError,
    PinnedTarget,
    pin_public_url,
)

logger = logging.getLogger(__name__)

# Timeout ladder (spec §D): the read timeout is per-chunk idle, not total —
# the router enforces the 55s wall clock around the whole exchange.
CONNECT_TIMEOUT_S = 5.0
WRITE_TIMEOUT_S = 10.0
READ_IDLE_TIMEOUT_S = 45.0
WALL_CLOCK_S = 55.0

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
# expiry and the close check clear dead ones.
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


@dataclass(frozen=True)
class OrderFrame:
    """The attempt an order frame was authorized by, kept for the audit line."""

    attempt_id: str
    vendor: str
    tool: str
    user_id: str


@dataclass
class PreparedRelay:
    claims: RelayClaims
    grant: dict
    canonical: CanonicalRequest
    credential: VendorCredential
    #: The destination as pinned before the credential was read; what
    #: ``open_upstream`` dials.
    target: PinnedTarget
    order: OrderFrame | None = None
    #: The built-in a platform grant names, resolved once for the request.
    platform: PlatformServer | None = None


_client: httpx.AsyncClient | None = None


def get_relay_client() -> httpx.AsyncClient:
    """Lazy per-worker upstream client; httpx pools by origin internally."""
    global _client
    if _client is None or _client.is_closed:
        _client = httpx.AsyncClient(
            # HTTP/1.1, because httpcore checks an idle HTTP/1.1 connection
            # for a server-side close before reusing it and checks an HTTP/2
            # one only against our own expiry. A vendor edge that drops idle
            # connections sooner than KEEPALIVE_EXPIRY_S (IBKR's does at about
            # two minutes) then failed the first call after a quiet spell with
            # RemoteProtocolError in a millisecond, an order call included.
            http2=False,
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
            limits=httpx.Limits(
                max_connections=MAX_UPSTREAM_CONNECTIONS,
                max_keepalive_connections=MAX_KEEPALIVE_CONNECTIONS,
                keepalive_expiry=KEEPALIVE_EXPIRY_S,
            ),
        )
    return _client


async def close_relay_client() -> None:
    global _client
    if _client is not None and not _client.is_closed:
        await _client.aclose()
    _client = None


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


async def _authorize_order(
    canonical: CanonicalRequest,
    *,
    claims: RelayClaims,
    vendor: str,
    headers: Mapping[str, str] | None,
) -> OrderFrame:
    """Let one order frame through, for one attempt, once.

    Everything checked here is derived from the frame or from the row, never
    taken from the caller's word for it: the arguments are hashed from the body
    about to be forwarded, the call id comes from the ledger, and the row must
    already have handed out its single execution. A replayed frame therefore
    fails on the status, and a re-aimed token fails on the MAC.

    One refusal code for every failure. The caller is either the host, which
    knows exactly what it sent, or something that should not be here at all.
    Which check failed is therefore only ever in the log, so every arm logs
    before it raises; the two that did not sent an operator to the access line
    for a 403 with no reason beside it.
    """
    tool = canonical.tool_name or ""
    token = header(headers, EXECUTION_HEADER) or ""
    if not token:
        logger.warning(
            "[egress_relay] order frame refused: tool=%r vendor=%r user=%s "
            "(no execution header, so nothing authorized this call)",
            tool, vendor, claims.user_id,
        )
        raise RelayRejection(403, RelayError.EXECUTION_REQUIRED, "order not authorized")
    args_sha256 = (hash_args(canonical.arguments or {}) or {}).get("sha256") or ""
    try:
        attempt_id = parse_execution_token(token).attempt_id
    except ExecutionTokenError as e:
        logger.warning(
            "[egress_relay] order frame refused: tool=%r vendor=%r user=%s "
            "(execution header did not parse: %s)",
            tool, vendor, claims.user_id, e,
        )
        raise RelayRejection(
            403, RelayError.EXECUTION_REQUIRED, "order not authorized"
        ) from None
    row = await fetch_attempt_status(attempt_id)
    if (
        row is None
        or row.get("user_id") != claims.user_id
        or (row.get("vendor") or "") != vendor
        or (row.get("args_sha256") or "") != args_sha256
    ):
        logger.warning(
            "[egress_relay] order frame refused: attempt=%s tool=%r vendor=%r "
            "user=%s (no matching attempt for these arguments)",
            attempt_id, tool, vendor, claims.user_id,
        )
        raise RelayRejection(403, RelayError.EXECUTION_REQUIRED, "order not authorized")
    try:
        verify_execution_token(
            EGRESS_RELAY_SECRET or "",
            token,
            tool_call_id=str(row.get("tool_call_id") or ""),
            tool=tool,
            args_sha256=args_sha256,
        )
    except ExecutionTokenError as e:
        logger.warning(
            "[egress_relay] order frame refused: attempt=%s tool=%r vendor=%r "
            "user=%s (%s)",
            attempt_id, tool, vendor, claims.user_id, e,
        )
        raise RelayRejection(
            403, RelayError.EXECUTION_REQUIRED, "order not authorized"
        ) from None
    if row.get("status") != AttemptStatus.SUBMITTING.value:
        # The row is the idempotency key: an approved attempt is ``submitting``
        # for exactly the one call it authorized, so anything else here is a
        # retry, a replay, or a call that never took its grant.
        logger.warning(
            "[egress_relay] order frame refused: attempt=%s tool=%r vendor=%r "
            "user=%s (attempt is %s, not submitting)",
            attempt_id, tool, vendor, claims.user_id, row.get("status"),
        )
        raise RelayRejection(403, RelayError.EXECUTION_REQUIRED, "order not authorized")
    return OrderFrame(
        attempt_id=attempt_id, vendor=vendor, tool=tool, user_id=claims.user_id
    )


# The grants that reach a server the user added themselves.
_OWN_SERVER_GRANTS = frozenset({GRANT_KIND_OAUTH_MCP, GRANT_KIND_HEADER_MCP})


def log_order_frame(prepared: PreparedRelay, status: int) -> None:
    """The relay's one audit line, written where the vendor's answer is known.

    The relay has never logged a success. An order is the one call where the
    absence of that line is the difference between an account we can explain
    and one we cannot.
    """
    order = prepared.order
    if order is None:
        return
    logger.info(
        "[egress_relay] order attempt=%s vendor=%s tool=%s user=%s machine=%s status=%s",
        order.attempt_id, order.vendor, order.tool, order.user_id,
        prepared.claims.identity or "-", status,
    )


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
            "this connector is not available on this server",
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

    if canonical.method == "tools/call":
        denylist = grant.get("tool_denylist")
        # NULL means the denial was never computed, and for a brokerage that is
        # a bug rather than a state: every shipped broker derives a policy, an
        # uncurated one deriving the empty list. Under an allowlist NULL served
        # nothing and was loud; under a denylist it serves everything and looks
        # healthy, so it has to be refused here rather than trusted. This is the
        # one place that can see it -- the grant row is written by a sync that
        # may have failed, been rolled back, or been blanked by a migration,
        # while the destination is pinned from the address consent was given
        # for and cannot drift.
        if denylist is None and brokerage_for_url(grant["destination_url"]):
            raise RelayRejection(
                403,
                RelayError.POLICY_MISSING,
                "this connection's capability policy has not been computed",
            )
        # Membership, not absence from a permitted set. The policy names the
        # curated tools whose capability group the user declined, so a tool it
        # does not mention passes: one we never classified is not one they said
        # no to. Compared case- and width-folded because the denial is exact
        # strings while the vendor decides what it considers the same name, and
        # under an allowlist a variant spelling failed shut where here it would
        # sail through.
        if denylist and folded_contains(denylist, canonical.tool_name):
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
            raise RelayRejection(
                403, RelayError.TOOL_BLOCKED, "tool is not offered on this server"
            )
    if platform is not None:
        _check_platform_frame(canonical)

    order: OrderFrame | None = None
    if canonical.method == "tools/call":
        # The pin is the destination the grant was issued for, never the row's
        # name, so the vendor whose order map is read here is the one whose
        # address is about to be dialled.
        brokerage = brokerage_for_url(grant["destination_url"])
        vendor = brokerage.name if brokerage else None
        # Whatever bound the tool or approved the order, a frame that reaches
        # the vendor passes here.
        if withheld := await gate.live_order(
            vendor, canonical.tool_name or "", server=server
        ):
            raise RelayRejection(403, RelayError.POLICY_WITHHELD, withheld)
        if order_tool(vendor, canonical.tool_name or "") is not None:
            order = await _authorize_order(
                canonical, claims=claims, vendor=vendor or "", headers=headers
            )

    # Pinned before the credential is read, so a destination the relay will
    # not dial costs no credential request (an organization's shared one is
    # asked of the auth service on every call), and the address pinned here
    # is the one ``open_upstream`` dials.
    target = await _pin_destination(grant)
    return PreparedRelay(
        claims=claims,
        grant=grant,
        canonical=canonical,
        credential=await resolve_vendor_credential(
            grant, canonical, platform=platform
        ),
        target=target,
        order=order,
        platform=platform,
    )


async def _pin_destination(grant: Mapping[str, Any]) -> PinnedTarget:
    try:
        return await pin_public_url(grant["destination_url"], require_https=True)
    except EgressBlockedError as e:
        # The destination was validated at grant creation; a failure here is
        # DNS trouble or a rebinding attempt, or an organization connector's
        # address, which no grant write checks: refuse, never resolve
        # privately. The reason (which names the vendor host and is a
        # DNS-resolution oracle) stays host-side; the sandbox gets only the
        # X-Relay-Error code.
        logger.warning(
            "[egress_relay] destination pin failed for grant %s: %s",
            _grant_label(grant), e,
        )
        raise RelayRejection(502, RelayError.DESTINATION_BLOCKED)


# What a platform grant forwards: the handshake, the tool list and tool
# calls. Any other method reaches the deployment's paid account with nothing
# that meters it. ``server/discover`` is the sandbox client's first probe.
_PLATFORM_METHODS = frozenset(
    {
        "initialize",
        "notifications/initialized",
        "server/discover",
        "ping",
        "tools/list",
        "tools/call",
    }
)


def _check_platform_frame(canonical: CanonicalRequest) -> None:
    if canonical.method not in _PLATFORM_METHODS:
        raise RelayRejection(
            403, RelayError.METHOD_BLOCKED, "JSON-RPC method not offered on this server"
        )
    # A notification is answered 202 with no result, which settles free,
    # while the vendor may still have run and billed the tool.
    if canonical.method == "tools/call" and canonical.is_notification:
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
    prepared: PreparedRelay, incoming: dict[str, str]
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
    # The gate reads the body, so on a gated call the body has to be what the
    # vendor routes on too. Both headers are agent-writable, and a vendor whose
    # gateway dispatches on ``Mcp-Name`` would otherwise run a name the policy
    # never saw. Re-emitted from the canonical frame rather than dropped, so a
    # header-routing vendor keeps working; only tools/call, because that is the
    # only method whose name this parser authoritatively knows.
    if prepared.canonical.method == "tools/call":
        headers["mcp-method"] = prepared.canonical.method
        headers["mcp-name"] = prepared.canonical.tool_name or ""
    # Last, and never merged with what came in: the credential is the one part
    # of this request the caller has no say in.
    headers.update(prepared.credential.headers)
    return headers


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


async def _claim_order_dispatch(order: OrderFrame) -> None:
    """Take the one dispatch an order frame gets, right before it is sent.

    The token check reads the row; this writes it. A second copy of the same
    signed frame, a duplicate on the wire or a retry inside the token's
    lifetime, finds the claim taken and is refused here rather than executed
    twice. The 401 retry below re-sends under the claim already taken: a
    vendor that refused the bearer did not run the order.
    """
    if await claim_dispatch(order.attempt_id) is None:
        logger.warning(
            "[egress_relay] attempt %s: dispatch already claimed; a second "
            "frame for tool %r at %s was refused",
            order.attempt_id, order.tool, order.vendor,
        )
        raise RelayRejection(403, RelayError.EXECUTION_REQUIRED)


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


async def open_upstream(
    prepared: PreparedRelay,
    incoming_headers: dict[str, str],
    dispatch: Dispatch | None = None,
) -> httpx.Response:
    """Send the canonical body to the pinned destination; one 401 retry when
    the stored bundle has visibly rotated since we read it. A vendor redirect
    is refused rather than followed or relayed on. The destination is the one
    ``prepare_relay`` pinned. ``dispatch`` records how far the request got,
    which a paid call's charge depends on when this raises."""
    client = get_relay_client()
    url, headers, extensions = prepared.target.pinned_kwargs(
        _vendor_headers(prepared, incoming_headers)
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
            logger.warning(
                "[egress_relay] vendor redirected grant %s to host %s",
                _grant_label(prepared.grant),
                _redirect_host(response.headers.get("location")),
            )
            raise RelayRejection(502, RelayError.VENDOR_REDIRECT)
        return response

    if prepared.order is not None:
        await _claim_order_dispatch(prepared.order)
    response = await _send(headers)
    if prepared.credential.token is None:
        # A static credential has no generation to race with, so the vendor's
        # refusal is its answer and the caller gets it: reporting it as a relay
        # refusal would hide which side said no. Nothing here can repair it,
        # but a row nothing re-probes stays healthy on the Plugins page and in
        # later turns while every call fails, so the relay schedules the probe
        # that records the refusal as ``credential_rejected`` and the sync that
        # follows retires the grant.
        if response.status_code in (401, 403):
            _schedule_credential_recheck(prepared.grant)
        return response
    if response.status_code != 401:
        return response

    # Vendor 401: disambiguate a stale-token race from a dead grant. If the
    # stored bundle rotated since our read, retry once with the new token;
    # otherwise the vendor is rejecting a current token → needs_reauth.
    await response.aclose()
    rejected = prepared.credential.token
    current = await current_access_token(connection_id)
    if current is not None and current.generation > rejected.generation:
        headers["authorization"] = current.header()
        retry = await _send(headers)
        if retry.status_code != 401:
            return retry
        await retry.aclose()
        rejected = current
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
