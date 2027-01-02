"""Unit tests for ``POST /v1/egress/{grant_id}`` — the sandbox egress relay.

The relay is the only path from a sandbox to an OAuth vendor, so its posture is
the contract under test: relay-JWT authentication (never the app's user auth), a
uniform 404 for absent/wrong-scope grants, strict JSON-RPC canonicalization,
allowlisted headers in *both* directions, one-shot 401 retry on a rotated
bundle, and a server-side destination pinned through the SSRF guard.

Every seam is patched where ``relay`` imports it, never at the definition
module — one convention, so a reader of any patch line knows which binding it
replaces:
  * ``relay.EGRESS_RELAY_SECRET`` — the OSS kill switch
  * ``relay.fetch_grant_for_relay`` — the authorization read
  * ``relay.pin_public_url`` — the SSRF guard (real one in ``TestSsrfPosture``)
  * ``relay.get_relay_client`` — the shared upstream client (httpx.MockTransport)
  * ``relay.{renew_rejected_token,mark_connection_needs_reauth}``: the 401
    answer and the needs_reauth report (the relay never writes connection
    status)
  * ``credentials.ensure_fresh_access_token``: the vendor credential, which
    the relay resolves per grant kind rather than minting itself
  * ``credentials.{get_connection_by_id,get_catalog_server}``: the catalog row
    behind an OAuth connection, which has to still be deliverable for that
    kind's bearer to resolve at all
  * ``relay.schedule_catalog_discovery``, the re-probe a header row's vendor
    refusal schedules, captured as ``env.kicks``
"""

from __future__ import annotations

import asyncio
import gzip
import json
from contextlib import ExitStack, asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
import httpx2
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from starlette.middleware.gzip import GZipMiddleware
from starlette.requests import Request

from src.server.database.mcp_oauth import ConnectionStatus
from src.server.services import connector_families
from src.server.services.egress import direct_tools
from src.server.services.egress.jsonrpc import MAX_BODY_BYTES
from src.server.services.egress.limits import RelayLimited, SharedKeyLimits
from src.server.services.egress.relay import close_relay_client, get_relay_client
from src.server.services.egress.relay_jwt import mint_relay_jwt
from src.server.services.mcp_oauth.lifecycle import AccessToken, TokenUnavailable
from src.utils.egress_guard import PinnedTarget
from src.utils.egress_guard import pin_public_url as real_pin_public_url
from tests.conftest import create_test_app
from tests.unit.server.guard_lines import guard_lines

#: A brokerage grant's policy is finance's; with no finance its host is refused.
finance = pytest.mark.pack("finance")


@pytest.fixture(autouse=True)
def _fresh_refusal_log(monkeypatch):
    # Refusal lines are written once a minute per key; every test starts clean.
    monkeypatch.setattr("src.utils.refusals._seen", {})


@pytest.fixture
def curated_vendor(monkeypatch):
    """A made-up vendor's groups behind the test's grant, so what a consent
    refuses is proved with no pack running."""
    policy = connector_families.Curated(
        {"read": connector_families.Group("read", 0), "trade": connector_families.Group("trade", 10)},
        connector_families.Curation(
            tools={"read": ("list_positions",), "trade": ("place_order",)}
        ),
    )
    monkeypatch.setattr(connector_families, "curated", lambda member: policy)


# ---------------------------------------------------------------------------
# Invented fixtures data (never copied from production)
# ---------------------------------------------------------------------------

SECRET = "unit-test-relay-secret-0000000000"
OTHER_SECRET = "unit-test-relay-secret-1111111111"

USER_ID = "usr-egress-unit-0001"
OTHER_USER_ID = "usr-egress-unit-0002"
WORKSPACE_ID = "11111111-2222-3333-4444-555555555555"
OTHER_WORKSPACE_ID = "66666666-7777-8888-9999-000000000000"
# A second project of the same user, on the same machine as WORKSPACE_ID.
SIBLING_WORKSPACE_ID = "aaaa1111-2222-3333-4444-555555555555"
COMPUTER_ID = "cccccccc-1111-4111-8111-111111111111"
OTHER_COMPUTER_ID = "cccccccc-2222-4222-8222-222222222222"
SANDBOX_ID = "sbx-egress-unit-0001"
GRANT_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
CONNECTION_ID = "ffffffff-eeee-dddd-cccc-bbbbbbbbbbbb"

OAUTH_SERVER = "vendor_desk"

VENDOR_HOST = "mcp.vendor-under-test.example"
DESTINATION = f"https://{VENDOR_HOST}/mcp"
PINNED_IP = "198.51.100.7"  # TEST-NET-2 — stand-in for the stubbed guard only
# The real guard resolves nothing for an IP literal but demands is_global, and
# the documentation ranges (TEST-NET, RFC5737) all fail that. This one passes.
PUBLIC_IP = "93.184.216.34"

ACCESS_TOKEN = "vendor-access-token-generation-1"
ROTATED_TOKEN = "vendor-access-token-generation-2"

RELAY_PATH = f"/v1/egress/{GRANT_ID}"


def _grant(**overrides) -> dict:
    """The row shape ``fetch_grant_for_relay`` hands the relay.

    Authorization columns only — no credential. The vendor token comes from the
    OAuth lifecycle, so a drift back to a decrypting grant read shows up here.
    """
    row = {
        "user_id": USER_ID,
        "workspace_id": WORKSPACE_ID,
        "kind": "oauth_mcp",
        "connection_id": CONNECTION_ID,
        "server_name": None,
        "destination_url": DESTINATION,
        "allowed_methods": ["POST"],
        "tool_direct_only": None,
        "grant_status": "active",
        "connection_status": "connected",
        "granted_capabilities": None,
        # NULL until the grant's workspace is bound to a machine; the relay
        # falls back to the project comparison while it is.
        "computer_id": None,
    }
    row.update(overrides)
    return row


def _oauth_row(**overrides) -> dict:
    """The catalog row an OAuth connection is bound to, as the reader hands it
    back. Its own switches govern the connection's calls too."""
    row = {
        "name": OAUTH_SERVER,
        "enabled": True,
        "transport": "http",
        "url": DESTINATION,
    }
    row.update(overrides)
    return row


def _jwt(
    *,
    secret: str = SECRET,
    user_id: str = USER_ID,
    workspace_id: str = WORKSPACE_ID,
    sandbox_id: str = SANDBOX_ID,
    computer_id: str | None = None,
    ttl_seconds: int = 3600,
    caller: str = "sandbox",
) -> str:
    return mint_relay_jwt(
        secret,
        user_id=user_id,
        workspace_id=workspace_id,
        sandbox_id=sandbox_id,
        computer_id=computer_id,
        ttl_seconds=ttl_seconds,
        caller=caller,
    ).token


def _rpc(method: str = "tools/call", name: str = "list_positions") -> bytes:
    frame: dict = {"jsonrpc": "2.0", "id": 7, "method": method}
    if method == "tools/call":
        frame["params"] = {"name": name, "arguments": {}}
    return json.dumps(frame).encode()


# ---------------------------------------------------------------------------
# Vendor double — records every dial, replays scripted responses
# ---------------------------------------------------------------------------


class _Stream(httpx.AsyncByteStream):
    """A vendor body that reports when the relay closes it."""

    def __init__(self, chunks: list[bytes]):
        self.chunks = list(chunks)
        self.closed = False

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk

    async def aclose(self) -> None:
        self.closed = True


def _vendor_json(status: int = 200, headers: dict | None = None, body: dict | None = None):
    """Factory for a fresh buffered vendor response (streams are one-shot)."""

    def _make() -> httpx.Response:
        return httpx.Response(
            status,
            headers={"content-type": "application/json", **(headers or {})},
            content=json.dumps(
                body if body is not None else {"jsonrpc": "2.0", "id": 7, "result": {"ok": True}}
            ).encode(),
        )

    return _make


class _SlowStream(httpx.AsyncByteStream):
    """First chunk lands at once; the next one never arrives inside the budget."""

    def __init__(self, first: bytes, stall_s: float):
        self.first = first
        self.stall_s = stall_s
        self.closed = False

    async def __aiter__(self):
        yield self.first
        await asyncio.sleep(self.stall_s)
        yield b"data: too-late\n\n"

    async def aclose(self) -> None:
        self.closed = True


def _vendor_sse(stream: httpx.AsyncByteStream, headers: dict | None = None):
    def _make() -> httpx.Response:
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream", **(headers or {})},
            stream=stream,
        )

    return _make


def _vendor_coded(status: int, coding: str):
    """A streamed vendor answer whose body is in ``coding``, never read here."""

    def _make() -> httpx.Response:
        return httpx.Response(
            status,
            headers={"content-type": "application/json", "content-encoding": coding},
            stream=_Stream([b"\x00" * 16]),
        )

    return _make


class _Vendor:
    def __init__(self, *factories):
        self.factories = list(factories)
        self.requests: list[httpx.Request] = []
        self.client = httpx.AsyncClient(
            transport=httpx.MockTransport(self._handle), follow_redirects=False
        )

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        index = min(len(self.requests) - 1, len(self.factories) - 1)
        return self.factories[index]()

    @property
    def sends(self) -> int:
        return len(self.requests)

    @property
    def last(self) -> httpx.Request:
        return self.requests[-1]


# ---------------------------------------------------------------------------
# Environment fixture — every seam, mutable per test
# ---------------------------------------------------------------------------


class RelayEnv:
    def __init__(self):
        self.grant: dict | None = _grant()
        self.grant_lookups: list[str] = []
        self.token = AccessToken(
            access_token=ACCESS_TOKEN, token_type="Bearer", generation=1, server_url=DESTINATION
        )
        self.token_error: Exception | None = None
        # The connection an ``oauth_mcp`` grant names, and the catalog row it
        # is bound to: the relay reads the row for either kind, so a call of
        # this kind resolves only while a deliverable row is behind it.
        self.oauth_connection: SimpleNamespace | None = SimpleNamespace(
            connection_id=CONNECTION_ID, user_id=USER_ID, server_name=OAUTH_SERVER
        )
        self.oauth_row: dict | None = _oauth_row()
        # What each vendor 401 is answered with in turn (a newer token, None for
        # "it is the call", or an error), then a lost sign-in.
        self.renewed: list[AccessToken | Exception | None] = []
        self.renewals: list[int] = []
        # (connection_id, generation) the relay reported as vendor-rejected.
        self.reauth_reports: list[tuple[str, int]] = []
        # (user_id, server_name, reason, throttle) the relay asked to re-probe.
        self.kicks: list[tuple[str, str, str, bool]] = []
        # Default-port destination → the Host authority is the bare hostname.
        self.pin = PinnedTarget(
            url=DESTINATION, host=VENDOR_HOST, ip=PINNED_IP, authority=VENDOR_HOST
        )
        self._vendors: list[_Vendor] = []
        self.vendor = self.set_vendor(_vendor_json())

    def set_vendor(self, *factories) -> _Vendor:
        vendor = _Vendor(*factories)
        self._vendors.append(vendor)
        self.vendor = vendor
        return vendor

    async def aclose(self) -> None:
        for vendor in self._vendors:
            await vendor.client.aclose()


@pytest_asyncio.fixture
async def env():
    e = RelayEnv()

    async def _fetch_grant(grant_id: str):
        e.grant_lookups.append(grant_id)
        return dict(e.grant) if e.grant is not None else None

    async def _pin(url: str, **kwargs):
        return e.pin

    async def _ensure_token(connection_id: str):
        if e.token_error is not None:
            raise e.token_error
        return e.token

    async def _connection_by_id(connection_id: str, **kwargs):
        return e.oauth_connection

    async def _oauth_catalog_server(user_id: str, name: str, **kwargs):
        return e.oauth_row

    async def _renew(connection_id: str, rejected: AccessToken):
        e.renewals.append(rejected.generation)
        answer = e.renewed.pop(0) if e.renewed else TokenUnavailable("needs_reauth")
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def _mark_needs_reauth(connection_id: str, *, seen_token_generation: int):
        e.reauth_reports.append((connection_id, seen_token_generation))
        return True

    def _schedule(user_id: str, name: str, *, reason: str, throttle: bool = False):
        e.kicks.append((user_id, name, reason, throttle))

    with ExitStack() as stack:
        p = stack.enter_context
        p(patch("src.server.services.egress.relay.EGRESS_RELAY_SECRET", SECRET))
        p(patch("src.server.services.egress.relay.fetch_grant_for_relay", _fetch_grant))
        p(patch("src.server.services.egress.relay.pin_public_url", _pin))
        p(patch("src.server.services.egress.relay.get_relay_client", lambda: e.vendor.client))
        p(patch("src.server.services.egress.credentials.ensure_fresh_access_token", _ensure_token))
        p(
            patch(
                "src.server.services.egress.credentials.get_connection_by_id",
                _connection_by_id,
            )
        )
        p(
            patch(
                "src.server.services.egress.credentials.get_catalog_server",
                _oauth_catalog_server,
            )
        )
        p(patch("src.server.services.egress.relay.renew_rejected_token", _renew))
        p(
            patch(
                "src.server.services.egress.relay.mark_connection_needs_reauth",
                _mark_needs_reauth,
            )
        )
        p(
            patch(
                "src.server.services.egress.relay.schedule_catalog_discovery",
                _schedule,
            )
        )
        # Real acquire_slot with an unreachable cache → the documented fail-open.
        p(
            patch(
                "src.utils.cache.redis_cache.get_cache_client",
                lambda: SimpleNamespace(enabled=False, client=None),
            )
        )
        yield e

    await e.aclose()


def _build_app(*, gzip: bool = False):
    from src.server.app.egress_relay import router

    app = create_test_app(router)
    if gzip:
        # Mirrors middleware.py: GZipMiddleware(minimum_size=1000) wraps the relay too.
        app.add_middleware(GZipMiddleware, minimum_size=1000)
    return app


@pytest_asyncio.fixture
async def client():
    async with AsyncClient(
        transport=ASGITransport(app=_build_app()), base_url="http://testserver"
    ) as c:
        yield c


@pytest_asyncio.fixture
async def gzip_client():
    async with AsyncClient(
        transport=ASGITransport(app=_build_app(gzip=True)), base_url="http://testserver"
    ) as c:
        yield c


async def _post(
    client: AsyncClient,
    *,
    token: str | None = None,
    body: bytes | None = None,
    path: str = RELAY_PATH,
    headers: dict | None = None,
) -> httpx.Response:
    hdrs = {"content-type": "application/json"}
    if token is not None:
        hdrs["authorization"] = f"Bearer {token}"
    hdrs.update(headers or {})
    return await client.post(path, content=_rpc() if body is None else body, headers=hdrs)


def _error(response: httpx.Response) -> str | None:
    return response.headers.get("x-relay-error")


async def _call_route(
    headers: dict[str, str], *, body: bytes | None = None, cut: bool = False
):
    """Drive the route callable directly, for exact control of the wire headers.

    httpx always injects its own ``accept``/``user-agent``, so an ASGI client
    cannot express "the sandbox sent no Accept" or a mid-stream disconnect.
    ``cut`` is the second of those: the body says more is coming and the caller
    hangs up instead.
    """
    from src.server.app.egress_relay import relay as relay_route

    payload = _rpc() if body is None else body
    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": RELAY_PATH,
        "raw_path": RELAY_PATH.encode(),
        "root_path": "",
        "query_string": b"",
        "headers": [(k.lower().encode(), v.encode()) for k, v in headers.items()],
        "client": ("127.0.0.1", 51234),
        "server": ("testserver", 80),
    }
    delivered = False

    async def receive():
        nonlocal delivered
        if delivered:
            return {"type": "http.disconnect"}
        delivered = True
        return {"type": "http.request", "body": payload, "more_body": cut}

    return await relay_route(GRANT_ID, Request(scope, receive))


# ===========================================================================
# 1. Relay authentication
# ===========================================================================


class TestRelayAuth:
    @pytest.mark.asyncio
    async def test_missing_bearer_is_rejected_even_though_user_auth_is_bypassed(
        self, env, client
    ):
        # create_test_app overrides get_current_user_id — a logged-in browser
        # identity must still buy nothing here. Only the relay JWT counts.
        resp = await _post(client, token=None)

        assert resp.status_code == 401
        assert _error(resp) == "relay_auth"
        assert env.grant_lookups == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "header",
        ["", "garbage", "Basic dXNlcjpwYXNz", "Bearer", "Bearer not-a-jwt", "bearer "],
    )
    async def test_garbage_authorization_headers_are_rejected(self, env, client, header):
        resp = await client.post(
            RELAY_PATH, content=_rpc(), headers={"authorization": header}
        )

        assert resp.status_code == 401
        assert _error(resp) == "relay_auth"
        assert env.grant_lookups == []

    @pytest.mark.asyncio
    async def test_jwt_signed_with_another_secret_is_rejected(self, env, client):
        resp = await _post(client, token=_jwt(secret=OTHER_SECRET))

        assert resp.status_code == 401
        assert _error(resp) == "relay_auth"
        assert env.grant_lookups == []

    @pytest.mark.asyncio
    async def test_the_bearer_scheme_match_is_case_insensitive(self, env, client):
        resp = await client.post(
            RELAY_PATH,
            content=_rpc(),
            headers={"authorization": f"BEARER {_jwt()}", "content-type": "application/json"},
        )

        assert resp.status_code == 200
        assert env.vendor.sends == 1

    @pytest.mark.asyncio
    async def test_expired_jwt_is_a_relay_auth_error_not_a_404(self, env, client):
        # LEEWAY_SECONDS is 30, so the TTL has to clear that to actually expire.
        resp = await _post(client, token=_jwt(ttl_seconds=-120))

        assert resp.status_code == 401
        assert _error(resp) == "relay_auth"
        assert env.grant_lookups == []

    @pytest.mark.asyncio
    async def test_workspace_mismatch_is_a_uniform_404(self, env, client):
        # Valid signature, wrong workspace: the relay must not confirm the
        # grant exists.
        resp = await _post(client, token=_jwt(workspace_id=OTHER_WORKSPACE_ID))

        assert resp.status_code == 404
        assert _error(resp) == "not_found"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_user_mismatch_is_a_uniform_404(self, env, client):
        resp = await _post(client, token=_jwt(user_id=OTHER_USER_ID))

        assert resp.status_code == 404
        assert _error(resp) == "not_found"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_sandbox_id_is_carried_but_not_authorized_against(self, env, client):
        # Intentional (documented in prepare_relay): sandbox_id is an audit
        # claim, not an authz input — workspace↔sandbox is 1:1, so a stale
        # sandbox's JWT reaches exactly the grants its workspace owns anyway.
        # Locked so adding a sandbox binding later says so out loud.
        resp = await _post(client, token=_jwt(sandbox_id="sbx-egress-unit-9999"))

        assert resp.status_code == 200
        assert env.vendor.sends == 1

    @pytest.mark.asyncio
    async def test_auth_precedes_the_body_inspection(self, env, client):
        # A body far over the cap with a bad token must answer the auth error,
        # never the body error — the cap must not be an oracle for anything.
        huge = b'{"jsonrpc":"2.0","id":1,"method":"tools/list","pad":"' + b"x" * (
            MAX_BODY_BYTES + 4096
        ) + b'"}'

        resp = await client.post(
            RELAY_PATH, content=huge, headers={"authorization": "Bearer not-a-jwt"}
        )

        assert resp.status_code == 401
        assert _error(resp) == "relay_auth"
        assert env.grant_lookups == []

    @pytest.mark.asyncio
    async def test_relay_is_inert_without_a_configured_secret(self, env, client):
        with patch("src.server.services.egress.relay.EGRESS_RELAY_SECRET", ""):
            resp = await _post(client, token=_jwt())

        assert resp.status_code == 503
        assert _error(resp) == "relay_disabled"
        assert env.grant_lookups == []


# ===========================================================================
# 2. Grant authorization
# ===========================================================================


class TestGrantAuthorization:
    @pytest.mark.asyncio
    async def test_absent_grant_is_404(self, env, client):
        env.grant = None

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 404
        assert _error(resp) == "not_found"

    @pytest.mark.asyncio
    async def test_absent_and_wrong_scope_grants_are_indistinguishable(self, env, client):
        env.grant = None
        absent = await _post(client, token=_jwt())

        env.grant = _grant(user_id=OTHER_USER_ID)
        wrong_user = await _post(client, token=_jwt())

        env.grant = _grant(workspace_id=OTHER_WORKSPACE_ID)
        wrong_ws = await _post(client, token=_jwt())

        env.grant = _grant(grant_status="revoked")
        revoked = await _post(client, token=_jwt())

        signatures = {
            (r.status_code, _error(r), r.text)
            for r in (absent, wrong_user, wrong_ws, revoked)
        }
        assert len(signatures) == 1
        assert signatures == {(404, "not_found", "not_found")}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("connection_status", ["needs_reauth", "revoked", "pending"])
    async def test_dead_connection_status_gets_the_distinct_needs_reauth_code(
        self, env, client, connection_status
    ):
        env.grant = _grant(connection_status=connection_status)

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 401
        assert _error(resp) == "needs_reauth"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize("connection_status", ["connected", "refresh_ambiguous"])
    async def test_serving_connection_statuses_pass(self, env, client, connection_status):
        env.grant = _grant(connection_status=connection_status)

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 200
        assert env.vendor.sends == 1

    @pytest.mark.asyncio
    async def test_a_tool_of_a_declined_group_is_blocked(self, env, client, caplog, curated_vendor):
        env.grant = _grant(granted_capabilities=["read"])

        with caplog.at_level("WARNING", logger="src.server.services.egress.relay"):
            resp = await _post(client, token=_jwt(), body=_rpc(name="place_order"))

        assert resp.status_code == 403
        assert _error(resp) == "tool_blocked"
        assert env.vendor.sends == 0
        [line] = guard_lines(caplog, "relay.tool_blocked")
        assert "'place_order'" in line and CONNECTION_ID in line

    @pytest.mark.asyncio
    async def test_a_tool_of_a_granted_group_passes(self, env, client, curated_vendor):
        env.grant = _grant(granted_capabilities=["read"])

        resp = await _post(client, token=_jwt(), body=_rpc(name="list_positions"))

        assert resp.status_code == 200
        assert env.vendor.sends == 1

    @pytest.mark.asyncio
    async def test_a_tool_no_group_names_passes(self, env, client, curated_vendor):
        """The policy regulates what is curated and does not block what is not.

        A vendor publishing a tool between our releases is the case this exists
        for: it appears in no capability group, so it appears in no denial, and
        the connector goes on covering what the broker offers instead of
        refusing until a deploy catches up.
        """
        env.grant = _grant(granted_capabilities=["read"])

        resp = await _post(client, token=_jwt(), body=_rpc(name="brand_new_tool"))

        assert resp.status_code == 200
        assert env.vendor.sends == 1

    @pytest.mark.asyncio
    async def test_a_connection_moved_to_another_address_is_not_spent_at_the_old_one(
        self, env, client
    ):
        """A sign-in at a new address keeps the connection's id, so a grant no
        sync has rewritten still dials the old host: neither the new token nor
        the consent given for the new address belongs there."""
        env.token = replace(env.token, server_url="https://elsewhere.example.test/mcp")

        resp = await _post(client, token=_jwt(), body=_rpc())

        assert resp.status_code == 401
        assert _error(resp) == "needs_reauth"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_a_directly_bound_tool_is_refused_to_the_sandbox(self, env, client):
        """The composite drops the wrapper; this is what makes that a gate.

        The policy middleware runs only on the backend's own call, so a sandbox
        that hand-wrote the frame would have a path around it.
        """
        env.grant = _grant(tool_direct_only=["place_order"])

        resp = await _post(client, token=_jwt(), body=_rpc(name="place_order"))

        assert resp.status_code == 403
        assert _error(resp) == "tool_blocked"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_a_directly_bound_tool_passes_for_the_host(self, env, client):
        env.grant = _grant(tool_direct_only=["place_order"])

        resp = await _post(
            client, token=_jwt(caller="host"), body=_rpc(name="place_order")
        )

        assert resp.status_code == 200
        assert env.vendor.sends == 1

    @pytest.mark.asyncio
    async def test_the_host_still_honours_the_consent_denial(self, env, client, curated_vendor):
        """The caller claim lifts one refusal, never the user's own."""
        env.grant = _grant(granted_capabilities=["read"], tool_direct_only=["place_order"])

        resp = await _post(
            client, token=_jwt(caller="host"), body=_rpc(name="place_order")
        )

        assert resp.status_code == 403
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_a_direct_set_leaves_other_sandbox_tools_alone(self, env, client):
        env.grant = _grant(tool_direct_only=["place_order"])

        resp = await _post(client, token=_jwt(), body=_rpc(name="list_positions"))

        assert resp.status_code == 200
        assert env.vendor.sends == 1

    @finance
    @pytest.mark.asyncio
    async def test_a_brokerage_connection_with_no_recorded_consent_grants_nothing(
        self, env, client, caplog
    ):
        """Nobody was asked, which is not an answer of yes: every curated tool
        is refused, the vendor's order tools with them."""
        env.grant = _grant(destination_url="https://mcp.moomoo.com/mcp")

        with caplog.at_level("WARNING", logger="src.server.services.egress.relay"):
            resp = await _post(client, token=_jwt(), body=_rpc(name="trading_order_place"))

        assert resp.status_code == 403
        assert _error(resp) == "tool_blocked"
        assert env.vendor.sends == 0
        [line] = guard_lines(caplog, "relay.tool_blocked")
        assert "moomoo" in line and "'trading_order_place'" in line

    @pytest.mark.asyncio
    async def test_a_grant_on_a_users_own_server_still_needs_no_policy(
        self, env, client
    ):
        """Most OAuth MCP servers are the user's own, with no groups to consent
        to, so no consent on record refuses nothing there."""
        env.grant = _grant()

        resp = await _post(client, token=_jwt(), body=_rpc(name="place_order"))

        assert resp.status_code == 200
        assert env.vendor.sends == 1

    @finance
    @pytest.mark.asyncio
    async def test_a_missing_consent_does_not_break_discovery(self, env, client):
        """Only tools/call is gated, and the rest of the session has to survive.

        Refusing ``tools/list`` or ``initialize`` here would take the whole
        connector down rather than the tools the user declined, which is a
        louder failure than the one being prevented and a different one.
        """
        env.grant = _grant(destination_url="https://mcp.moomoo.com/mcp")
        env.token = replace(env.token, server_url="https://mcp.moomoo.com/mcp")

        resp = await _post(client, token=_jwt(), body=_rpc(method="tools/list"))

        assert resp.status_code == 200
        assert env.vendor.sends == 1

    @pytest.mark.asyncio
    async def test_a_variant_spelling_of_a_denied_tool_is_still_blocked(
        self, env, client, curated_vendor
    ):
        """The denial is exact strings; the vendor decides what it matches.

        Under an allowlist a variant spelling failed shut and cost the user a
        working tool. Under a denylist the same variant sails through, so the
        comparison folds case and width on the call side only -- what is
        forwarded is still the exact bytes the sandbox sent.
        """
        env.grant = _grant(granted_capabilities=["read"])

        resp = await _post(client, token=_jwt(), body=_rpc(name="Place_Order"))

        assert resp.status_code == 403
        assert _error(resp) == "tool_blocked"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_a_grant_without_post_in_allowed_methods_is_blocked(
        self, env, client
    ):
        # allowed_methods is an HTTP-verb policy (DB default '["POST"]').
        # The route is POST-only, so the check bites exactly when a grant is
        # deliberately narrowed away from POST — a soft kill switch.
        for narrowed in ([], ["GET"]):
            env.grant = _grant(allowed_methods=narrowed)

            resp = await _post(client, token=_jwt(), body=_rpc(method="tools/call"))

            assert resp.status_code == 403
            assert _error(resp) == "method_blocked"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_grant_id_spellings_collapse_to_one_canonical_key(
        self, env, client
    ):
        """Postgres' uuid cast accepts every spelling of the same grant id, but
        the limiter keys Redis by the string — an uncanonicalized id would mint
        a fresh rate bucket per spelling."""
        env.grant = _grant()
        slot_keys: list[str] = []

        @asynccontextmanager
        async def _slot(grant_id: str, **_kwargs):
            slot_keys.append(grant_id)
            yield

        respelled = GRANT_ID.replace("-", "").upper()
        with patch("src.server.app.egress_relay.acquire_slot", _slot):
            resp = await _post(
                client, token=_jwt(), path=f"/v1/egress/{respelled}"
            )

        assert resp.status_code == 200
        assert slot_keys == [GRANT_ID]
        assert env.grant_lookups == [GRANT_ID]

    @pytest.mark.asyncio
    async def test_refresh_in_progress_is_a_503_not_a_reauth_prompt(self, env, client):
        env.token_error = TokenUnavailable("refresh_in_progress")

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 503
        assert _error(resp) == "refresh_in_progress"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_unavailable_token_falls_through_to_needs_reauth(self, env, client):
        env.token_error = TokenUnavailable("revoked")

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 401
        assert _error(resp) == "needs_reauth"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "overrides",
        [{"enabled": False}, {"plugin_enabled": False}],
        ids=["switched-off", "plugin-switched-off"],
    )
    async def test_a_row_taken_out_of_delivery_refuses_this_kind_too(
        self, env, client, overrides
    ):
        # The grant and the bearer both outlive the switch, and the row is the
        # only thing that says this server is out of delivery, so resolution
        # has to read it whichever credential the call authenticates with.
        env.oauth_row = _oauth_row(**overrides)

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 401
        assert _error(resp) == "needs_reauth"
        assert env.vendor.sends == 0


# ===========================================================================
# 2b. Machine authority
# ===========================================================================


class TestMachineAuthority:
    """One grant row serves every project on a computer, so the machine is the
    comparison as soon as the row and the token both name one.

    That is not a widening. Projects on one computer share the sandbox the
    credential file lives in, so a sibling can already read the grant id and
    the JWT off disk; refusing it here would only break the connection a user
    made once and expects on every project of that machine.
    """

    @pytest.mark.asyncio
    async def test_a_sibling_project_on_the_machine_reaches_the_grant(
        self, env, client
    ):
        env.grant = _grant(workspace_id=WORKSPACE_ID, computer_id=COMPUTER_ID)

        resp = await _post(
            client,
            token=_jwt(workspace_id=SIBLING_WORKSPACE_ID, computer_id=COMPUTER_ID),
        )

        assert resp.status_code == 200
        assert env.vendor.sends == 1

    @pytest.mark.asyncio
    async def test_another_machine_is_a_uniform_404(self, env, client):
        """Even with the project ids agreeing: once both name a machine, the
        machine is the answer, or the comparison would be two rules at once."""
        env.grant = _grant(workspace_id=WORKSPACE_ID, computer_id=COMPUTER_ID)

        resp = await _post(
            client,
            token=_jwt(workspace_id=WORKSPACE_ID, computer_id=OTHER_COMPUTER_ID),
        )

        assert resp.status_code == 404
        assert _error(resp) == "not_found"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_the_account_still_fixes_the_boundary(self, env, client):
        """The machine widens reach within one user and never across two."""
        env.grant = _grant(
            user_id=OTHER_USER_ID, workspace_id=WORKSPACE_ID, computer_id=COMPUTER_ID
        )

        resp = await _post(client, token=_jwt(computer_id=COMPUTER_ID))

        assert resp.status_code == 404
        assert _error(resp) == "not_found"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_a_grant_with_no_machine_is_still_judged_by_project(
        self, env, client
    ):
        """The backfill leaves unbound grant rows behind; a token that knows its
        machine must not turn one of those into a free pass."""
        env.grant = _grant(workspace_id=OTHER_WORKSPACE_ID, computer_id=None)

        resp = await _post(
            client, token=_jwt(workspace_id=WORKSPACE_ID, computer_id=COMPUTER_ID)
        )

        assert resp.status_code == 404
        assert _error(resp) == "not_found"

    @pytest.mark.asyncio
    async def test_a_token_that_predates_the_machine_falls_back_to_its_project(
        self, env, client
    ):
        """Minted while the session had not resolved a computer yet. Its own
        project still reaches the grant, so a warm sandbox keeps working."""
        env.grant = _grant(workspace_id=WORKSPACE_ID, computer_id=COMPUTER_ID)

        resp = await _post(client, token=_jwt(workspace_id=WORKSPACE_ID))

        assert resp.status_code == 200
        assert env.vendor.sends == 1

    @pytest.mark.asyncio
    async def test_such_a_token_buys_nothing_for_a_sibling(self, env, client):
        """Without the machine claim there is nothing to place it on one, so the
        fallback stays exactly as narrow as it was before the split."""
        env.grant = _grant(workspace_id=WORKSPACE_ID, computer_id=COMPUTER_ID)

        resp = await _post(client, token=_jwt(workspace_id=SIBLING_WORKSPACE_ID))

        assert resp.status_code == 404
        assert _error(resp) == "not_found"
        assert env.vendor.sends == 0

# ===========================================================================
# 3. Body handling — strict JSON-RPC canonicalization
# ===========================================================================


class TestBodyHandling:
    @pytest.mark.asyncio
    async def test_oversized_body_is_rejected(self, env, client):
        huge = b'{"jsonrpc":"2.0","id":1,"method":"tools/list","pad":"' + b"x" * (
            MAX_BODY_BYTES + 4096
        ) + b'"}'

        resp = await _post(client, token=_jwt(), body=huge)

        assert resp.status_code == 400
        assert _error(resp) == "bad_request"
        assert "exceeds" in resp.text
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_a_caller_that_hangs_up_mid_body_is_refused_not_raised(self, env):
        """A client going away is not an error the worker should log as one.

        Letting ``ClientDisconnect`` out of the body read printed an ASGI
        traceback for every dropped connection, and skipped the refusal path
        that releases the concurrency slot and the upstream connection.
        """
        response = await _call_route(
            {"authorization": f"Bearer {_jwt()}"}, cut=True
        )

        assert response.status_code == 400
        assert response.headers.get("x-relay-error") == "bad_request"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_batch_arrays_are_rejected(self, env, client):
        batch = json.dumps(
            [
                {"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                 "params": {"name": "place_order"}},
            ]
        ).encode()

        resp = await _post(client, token=_jwt(), body=batch)

        assert resp.status_code == 400
        assert _error(resp) == "bad_request"
        assert "batch" in resp.text
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_duplicate_keys_are_rejected(self, env, client):
        # The classic policy-smuggle: the allowlist check reads one method,
        # a lenient vendor parser reads the other.
        dup = (
            b'{"jsonrpc":"2.0","id":1,"method":"tools/call",'
            b'"params":{"name":"list_positions"},'
            b'"params":{"name":"place_order"}}'
        )

        resp = await _post(client, token=_jwt(), body=dup)

        assert resp.status_code == 400
        assert _error(resp) == "bad_request"
        assert "duplicate key" in resp.text
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("body", "needle"),
        [
            (b"", "not valid JSON"),
            (b"not json at all", "not valid JSON"),
            (b'"a string"', "single object"),
            (b'{"id":1,"method":"tools/list"}', '"jsonrpc": "2.0"'),
            (b'{"jsonrpc":"1.0","id":1,"method":"tools/list"}', '"jsonrpc": "2.0"'),
            (b'{"jsonrpc":"2.0","id":1}', "string method"),
            (b'{"jsonrpc":"2.0","id":1,"method":42}', "string method"),
            (b'{"jsonrpc":"2.0","id":1,"method":"tools/call"}', "object params"),
            (
                b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{}}',
                "string params.name",
            ),
            (b'{"jsonrpc":"2.0","id":1,"method":"\xff\xfe"}', "not valid UTF-8"),
        ],
    )
    async def test_malformed_frames_are_rejected(self, env, client, body, needle):
        resp = await _post(client, token=_jwt(), body=body)

        assert resp.status_code == 400
        assert _error(resp) == "bad_request"
        assert needle in resp.text
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_policy_is_derived_from_the_body_not_from_client_headers(
        self, env, client, curated_vendor
    ):
        # There is no header-declared method to disagree with the frame: the
        # denial reads the canonicalized body, so a header advertising an
        # innocent method buys the caller nothing.
        env.grant = _grant(granted_capabilities=["read"])

        resp = await _post(
            client,
            token=_jwt(),
            body=_rpc(name="place_order"),
            headers={"mcp-method": "tools/list", "x-mcp-method": "tools/list"},
        )

        assert resp.status_code == 403
        assert _error(resp) == "tool_blocked"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_notification_frames_without_an_id_are_relayed(self, env, client):
        frame = b'{"jsonrpc":"2.0","method":"notifications/initialized"}'

        resp = await _post(client, token=_jwt(), body=frame)

        assert resp.status_code == 200
        assert env.vendor.last.content == frame

    @pytest.mark.asyncio
    async def test_the_forwarded_body_is_the_canonical_reserialization(self, env, client):
        # The vendor never sees the client's raw bytes — policy is enforced on
        # exactly the bytes that get forwarded.
        padded = b'{ "jsonrpc" : "2.0" ,  "id" : 7 , "method" : "tools/list" }'

        resp = await _post(client, token=_jwt(), body=padded)

        assert resp.status_code == 200
        assert env.vendor.last.content == b'{"jsonrpc":"2.0","id":7,"method":"tools/list"}'


# ===========================================================================
# 4. Header allowlists, both directions
# ===========================================================================


class TestOutboundHeaders:
    @pytest.mark.asyncio
    async def test_relay_jwt_is_never_forwarded_and_vendor_bearer_is_attached(
        self, env, client
    ):
        token = _jwt()

        resp = await _post(client, token=token)

        assert resp.status_code == 200
        sent = env.vendor.last.headers
        assert sent["authorization"] == f"Bearer {ACCESS_TOKEN}"
        assert token not in " ".join(sent.values())

    @pytest.mark.asyncio
    async def test_vendor_token_type_from_the_bundle_is_honoured(self, env, client):
        env.token = AccessToken(
            access_token=ACCESS_TOKEN, token_type="DPoP", generation=1, server_url=DESTINATION
        )

        await _post(client, token=_jwt())

        assert env.vendor.last.headers["authorization"] == f"DPoP {ACCESS_TOKEN}"

    @pytest.mark.asyncio
    async def test_mcp_transport_headers_pass_through(self, env, client):
        await _post(
            client,
            token=_jwt(),
            headers={
                "mcp-session-id": "session-egress-unit-0001",
                "mcp-protocol-version": "2025-06-18",
                "accept": "application/json, text/event-stream",
            },
        )

        sent = env.vendor.last.headers
        assert sent["mcp-session-id"] == "session-egress-unit-0001"
        assert sent["mcp-protocol-version"] == "2025-06-18"
        assert "application/json" in sent["accept"]
        assert "text/event-stream" in sent["accept"]
        assert "application/json" in sent["content-type"]

    @pytest.mark.asyncio
    async def test_modern_negotiation_headers_reach_the_vendor(self, env, client):
        # The 2026-07-28 stateless negotiation rides Mcp-Method / Mcp-Name;
        # without them a modern server can't discover through the relay and
        # every connector silently pins to the legacy handshake. The relay
        # writes them from the body: a method that names nothing carries no
        # Mcp-Name, whatever the caller sent.
        await _post(
            client,
            token=_jwt(),
            body=_rpc(method="server/discover"),
            headers={"mcp-method": "server/discover", "mcp-name": "probe_tool"},
        )

        sent = env.vendor.last.headers
        assert sent["mcp-method"] == "server/discover"
        assert "mcp-name" not in sent

    @pytest.mark.asyncio
    async def test_a_forged_method_header_is_rewritten_on_every_method(
        self, env, client
    ):
        await _post(
            client,
            token=_jwt(),
            body=_rpc(method="tools/list"),
            headers={"mcp-method": "tools/call", "mcp-name": "place_equity_order"},
        )

        sent = env.vendor.last.headers
        assert sent["mcp-method"] == "tools/list"
        assert "mcp-name" not in sent

    @pytest.mark.asyncio
    async def test_a_method_header_is_written_when_the_caller_sent_none(
        self, env, client
    ):
        await _post(client, token=_jwt(), body=_rpc(method="tools/list"))

        assert env.vendor.last.headers["mcp-method"] == "tools/list"

    @pytest.mark.asyncio
    async def test_a_call_reaches_the_vendor_under_the_name_the_gate_read(
        self, env, client
    ):
        # Both headers are agent-writable and the gate reads the body, so a
        # vendor routing on Mcp-Name would otherwise run a tool the policy
        # never saw. The body wins, and it is the body that was checked.
        await _post(
            client,
            token=_jwt(),
            body=_rpc(name="get_accounts"),
            headers={"mcp-method": "server/discover", "mcp-name": "place_equity_order"},
        )

        sent = env.vendor.last.headers
        assert sent["mcp-name"] == "get_accounts"
        assert sent["mcp-method"] == "tools/call"

    @pytest.mark.asyncio
    async def test_cookies_and_client_host_never_reach_the_vendor(self, env, client):
        await _post(
            client,
            token=_jwt(),
            headers={
                "cookie": "session=fake-browser-session; theme=dark",
                "x-forwarded-for": "203.0.113.9",
                "user-agent": "sandbox-generated-client/1.0",
            },
        )

        sent = env.vendor.last.headers
        assert "cookie" not in sent
        assert "x-forwarded-for" not in sent
        assert "sandbox-generated-client" not in sent.get("user-agent", "")
        # Host is set server-side from the pinned target, never echoed from
        # the sandbox's request line.
        assert sent["host"] == VENDOR_HOST

    @pytest.mark.asyncio
    async def test_defaults_apply_singly_when_the_sandbox_sends_neither(self, env):
        response = await _call_route({"authorization": f"Bearer {_jwt()}"})
        async for _ in response.body_iterator:
            pass

        sent = env.vendor.last.headers
        assert sent.get_list("content-type") == ["application/json"]
        assert sent.get_list("accept") == ["application/json, text/event-stream"]

    @pytest.mark.asyncio
    async def test_client_supplied_accept_and_content_type_are_sent_exactly_once(
        self, env, client
    ):
        # Regression: a case-preserving copy of starlette's lowercased names
        # plus a title-case setdefault once put both spellings on the wire
        # (`Content-Type: application/json, application/json` — RFC 9110
        # forbids it and strict servers/WAFs reject it). The client-supplied
        # value must win, once.
        await _post(
            client,
            token=_jwt(),
            headers={"accept": "application/json", "content-type": "application/json"},
        )

        sent = env.vendor.last.headers
        assert sent.get_list("content-type") == ["application/json"]
        assert sent.get_list("accept") == ["application/json"]

    @pytest.mark.asyncio
    async def test_only_allowlisted_names_survive_the_hop(self, env, client):
        await _post(
            client,
            token=_jwt(),
            headers={
                "x-api-key": "smuggled-key",
                "proxy-authorization": "Basic c21';",
                "forwarded": "for=203.0.113.9",
            },
        )

        sent = {k.lower() for k in env.vendor.last.headers.keys()}
        allowed = {
            "accept",
            "content-type",
            "mcp-protocol-version",
            "mcp-session-id",
            "mcp-method",
            "mcp-name",
            "authorization",
            "host",
            # httpx transport bookkeeping, added below the relay
            "content-length",
            "accept-encoding",
            "connection",
            "user-agent",
        }
        assert sent <= allowed, f"unexpected headers forwarded: {sent - allowed}"


class TestInboundHeaders:
    @pytest.mark.asyncio
    async def test_vendor_set_cookie_and_www_authenticate_are_stripped(self, env, client):
        env.set_vendor(
            _vendor_json(
                headers={
                    "set-cookie": "vendor_session=abc; HttpOnly",
                    "www-authenticate": 'Bearer realm="vendor", error="insufficient_scope"',
                    "x-vendor-internal": "leak-me",
                }
            )
        )

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 200
        assert "set-cookie" not in resp.headers
        assert "www-authenticate" not in resp.headers
        assert "x-vendor-internal" not in resp.headers
        assert resp.headers["content-type"] == "application/json"

    @pytest.mark.asyncio
    async def test_a_cookie_the_vendor_sets_for_one_user_never_rides_another_users_call(
        self, env, client
    ):
        # Driven through the real shared client, not the vendor double's own: the
        # jar that would replay it lives on the client every user's call shares.
        # Imported at module scope because ``env`` patches the relay's name.
        vendor = env.set_vendor(
            _vendor_json(headers={"set-cookie": "vendor_session=user-a; Path=/"}),
            _vendor_json(),
        )
        await vendor.client.aclose()
        vendor.client = get_relay_client()
        vendor.client._transport = httpx.MockTransport(vendor._handle)
        try:
            first = await _post(client, token=_jwt())
            env.grant = _grant(user_id=OTHER_USER_ID, workspace_id=OTHER_WORKSPACE_ID)
            env.oauth_connection.user_id = OTHER_USER_ID
            second = await _post(
                client,
                token=_jwt(user_id=OTHER_USER_ID, workspace_id=OTHER_WORKSPACE_ID),
            )
        finally:
            await close_relay_client()

        assert (first.status_code, second.status_code) == (200, 200)
        assert vendor.sends == 2
        assert "cookie" not in vendor.last.headers
        assert len(vendor.client.cookies) == 0

    @pytest.mark.asyncio
    async def test_mcp_session_id_is_returned_to_the_sandbox(self, env, client):
        env.set_vendor(
            _vendor_json(
                headers={
                    "mcp-session-id": "session-egress-unit-0002",
                    "mcp-protocol-version": "2025-06-18",
                }
            )
        )

        resp = await _post(client, token=_jwt())

        assert resp.headers["mcp-session-id"] == "session-egress-unit-0002"
        assert resp.headers["mcp-protocol-version"] == "2025-06-18"

    @pytest.mark.asyncio
    async def test_vendor_retry_after_reaches_the_sandbox(self, env, client):
        # The spec mandates forwarding the vendor's backoff hint — without it
        # the generated client can only guess at a 429's retry window.
        env.set_vendor(_vendor_json(status=429, headers={"retry-after": "30"}))

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 429
        assert resp.headers["retry-after"] == "30"

    @pytest.mark.asyncio
    async def test_vendor_status_codes_pass_straight_through(self, env, client):
        env.set_vendor(_vendor_json(status=418))

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 418
        assert _error(resp) is None


# ===========================================================================
# 5. Vendor 401 disambiguation
# ===========================================================================


def _newer(generation: int = 2, server_url: str = DESTINATION) -> AccessToken:
    return AccessToken(f"{ROTATED_TOKEN}-{generation}", "Bearer", generation, server_url)


class TestVendor401Disambiguation:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("coding", [None, "br"])
    async def test_a_newer_token_is_tried_once_and_nobody_is_signed_out(self, env, client, coding):
        refusal = _vendor_json(status=401) if coding is None else _vendor_coded(401, coding)
        env.set_vendor(refusal, _vendor_json(status=200))
        env.renewed = [_newer()]

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 200
        assert [r.headers["authorization"] for r in env.vendor.requests] == [
            f"Bearer {ACCESS_TOKEN}", f"Bearer {ROTATED_TOKEN}-2",
        ]
        assert env.reauth_reports == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("renewed", "sends"),
        [
            # Refreshed moments ago already, so not even one more is asked for.
            ([None], 1),
            ([_newer(2), None], 2),
            # Rotated under us, then refreshed for this call, and still refused.
            ([_newer(2), _newer(3)], 3),
        ],
    )
    async def test_a_call_refused_under_a_new_token_signs_nobody_out(self, env, client, renewed, sends):
        """moomoo answers an account id that is not the user's just as it
        answers a dead token."""
        env.set_vendor(_vendor_json(status=401))
        env.renewed = list(renewed)

        resp = await _post(client, token=_jwt())

        assert (resp.status_code, _error(resp)) == (403, "call_refused")
        assert env.vendor.sends == sends
        assert env.reauth_reports == []

    @pytest.mark.asyncio
    async def test_the_agents_direct_client_reads_why(self, env, client, monkeypatch):
        """Through the real MCP client, which reads no header of ours and takes
        an error's words only from a JSON-RPC body: without one it said only
        "Server returned an error response"."""
        env.set_vendor(_vendor_json(status=401))
        env.renewed = [None]
        answers: list[httpx.Response] = []

        async def _relay(request):
            message = json.loads(request.content or b"{}")
            if message.get("method") == "tools/call":
                answers.append(await _post(client, token=_jwt(caller="host"), body=request.content))
                said = answers[-1]
                return httpx2.Response(said.status_code, headers=dict(said.headers), content=said.content)
            if message.get("method") != "initialize":
                return httpx2.Response(202)
            return httpx2.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": {
                "protocolVersion": "2025-06-18", "capabilities": {"tools": {}},
                "serverInfo": {"name": "vendor", "version": "1"},
            }})

        monkeypatch.setattr(
            direct_tools, "relay_http_client",
            lambda **_: httpx2.AsyncClient(transport=httpx2.MockTransport(_relay)),
        )

        async with direct_tools.relay_mcp_client(GRANT_ID, token="t") as direct:
            with pytest.raises(Exception, match="check its arguments, an account id first") as told:
                await direct.call_tool("list_positions", {})

        assert str(told.value).endswith("[call_refused]")
        assert [(a.status_code, _error(a)) for a in answers] == [(403, "call_refused")]

    @pytest.mark.asyncio
    async def test_a_sign_in_still_being_settled_is_asked_again_later(self, env, client):
        env.set_vendor(_vendor_json(status=401))
        env.renewed = [TokenUnavailable("refresh_in_progress")]

        resp = await _post(client, token=_jwt())

        assert (resp.status_code, _error(resp)) == (503, "refresh_in_progress")
        assert env.reauth_reports == []

    @pytest.mark.asyncio
    async def test_a_bundle_from_a_sign_in_somewhere_else_is_not_retried_here(
        self, env, client
    ):
        """The user signed in at a new address while this call was out. That
        token is newer and still not this vendor's to see."""
        env.set_vendor(_vendor_json(status=401))
        env.renewed = [_newer(server_url="https://elsewhere.example.test/mcp")]

        resp = await _post(client, token=_jwt())

        assert (resp.status_code, _error(resp)) == (401, "needs_reauth")
        assert env.vendor.sends == 1
        # The one the vendor turned down: naming the newer would sign the user
        # out of the address they just signed in at.
        assert env.reauth_reports == [(CONNECTION_ID, 1)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("renewed", "sends", "reported"),
        [
            ([TokenUnavailable("needs_reauth")], 1, 1),
            ([TokenUnavailable("unknown_connection")], 1, 1),
            # Generation 2 is the one the vendor turned down: reporting 1 would
            # let the CAS silently swallow the flip.
            ([_newer(2), TokenUnavailable("needs_reauth")], 2, 2),
        ],
    )
    async def test_a_lost_sign_in_is_reported_against_the_token_refused(
        self, env, client, renewed, sends, reported
    ):
        env.set_vendor(_vendor_json(status=401))
        env.renewed = list(renewed)

        resp = await _post(client, token=_jwt())

        assert (resp.status_code, _error(resp)) == (401, "needs_reauth")
        assert env.vendor.sends == sends
        assert env.reauth_reports == [(CONNECTION_ID, reported)]

    @pytest.mark.asyncio
    async def test_vendor_403_is_not_a_reauth_signal(self, env, client):
        env.set_vendor(_vendor_json(status=403))

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 403
        assert _error(resp) is None
        assert env.vendor.sends == 1
        assert env.reauth_reports == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [401, 403])
    async def test_an_oauth_refusal_schedules_no_catalog_probe(
        self, env, client, status
    ):
        """The connection carries this news as ``needs_reauth``, and a probe
        would re-ask the question the retry above already answered."""
        env.set_vendor(_vendor_json(status=status))

        await _post(client, token=_jwt())

        assert env.kicks == []

    @pytest.mark.asyncio
    async def test_unreachable_vendor_is_a_502_not_a_reauth_prompt(self, env, client):
        def _boom(request: httpx.Request):
            raise httpx.ConnectError("connection refused", request=request)

        env.vendor.client._transport = httpx.MockTransport(_boom)

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 502
        assert _error(resp) == "upstream_unreachable"


# ===========================================================================
# 5b. Vendor redirects
# ===========================================================================


class TestVendorRedirects:
    """A vendor 3xx has no safe passthrough: following it would carry the
    bearer to the host the vendor names, and relaying it strips Location (not
    allowlisted), leaving the sandbox to raise a bare redirect error against
    the relay's own URL. It gets its own code instead."""

    @pytest.mark.asyncio
    async def test_a_redirect_is_named_rather_than_relayed_as_a_bare_3xx(
        self, env, client
    ):
        env.set_vendor(
            _vendor_json(status=307, headers={"location": f"https://{VENDOR_HOST}/mcp/"})
        )

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 502
        assert _error(resp) == "vendor_redirect"

    @pytest.mark.asyncio
    async def test_the_redirect_target_stays_host_side(self, env, client):
        # Same posture as destination_blocked: the sandbox is never told the
        # vendor's address, so the code travels and the target does not.
        env.set_vendor(
            _vendor_json(
                status=302, headers={"location": "https://elsewhere.example/mcp"}
            )
        )

        resp = await _post(client, token=_jwt())

        assert _error(resp) == "vendor_redirect"
        assert "location" not in {k.lower() for k in resp.headers}
        assert "elsewhere.example" not in resp.text
        assert VENDOR_HOST not in resp.text

    @pytest.mark.asyncio
    async def test_a_redirect_on_the_401_retry_is_caught_too(self, env, client):
        # The guard sits in the send helper, not on the first response: a
        # rotated-bundle retry is a second chance for the vendor to redirect.
        env.set_vendor(
            _vendor_json(status=401),
            _vendor_json(status=308, headers={"location": f"https://{VENDOR_HOST}/v2"}),
        )
        env.renewed = [_newer()]

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 502
        assert _error(resp) == "vendor_redirect"
        assert env.vendor.sends == 2

    @pytest.mark.asyncio
    async def test_a_304_is_not_a_redirect(self, env, client):
        # 304 is the one 3xx that answers rather than names elsewhere; the
        # passthrough contract still owns it.
        env.set_vendor(_vendor_json(status=304))

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 304
        assert _error(resp) is None

    @pytest.mark.asyncio
    async def test_a_redirect_status_without_location_is_still_refused(
        self, env, client
    ):
        # A 301 with no Location is malformed, but relaying it lands the
        # sandbox on the same bare redirect error; the status alone decides.
        env.set_vendor(_vendor_json(status=301))

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 502
        assert _error(resp) == "vendor_redirect"

    @pytest.mark.asyncio
    async def test_a_300_multiple_choices_is_refused_too(self, env, client):
        # 300 may name a preferred target in Location; relayed with the header
        # stripped it is just another bare redirect error in the sandbox.
        env.set_vendor(
            _vendor_json(
                status=300, headers={"location": f"https://{VENDOR_HOST}/v2/mcp"}
            )
        )

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 502
        assert _error(resp) == "vendor_redirect"

    @pytest.mark.asyncio
    async def test_the_log_keeps_only_the_redirect_host(self, env, client, caplog):
        # The Location value is vendor-controlled and can carry signed query
        # parameters; even the host-side log must not retain them.
        env.set_vendor(
            _vendor_json(
                status=302,
                headers={"location": "https://elsewhere.example/hop?sig=SIGNEDSECRET"},
            )
        )

        with caplog.at_level("WARNING", logger="src.server.services.egress.relay"):
            resp = await _post(client, token=_jwt())

        assert _error(resp) == "vendor_redirect"
        assert guard_lines(caplog, "relay.vendor_redirect")
        log_text = "\n".join(r.getMessage() for r in caplog.records)
        assert "elsewhere.example" in log_text
        assert "SIGNEDSECRET" not in log_text
        assert "/hop" not in log_text


# ===========================================================================
# 6. Streaming
# ===========================================================================


class TestStreaming:
    @pytest.mark.asyncio
    async def test_event_stream_passes_through_with_no_buffer_headers(
        self, env, gzip_client
    ):
        stream = _Stream([b"event: message\ndata: {\"a\":1}\n\n", b"data: [DONE]\n\n"])
        env.set_vendor(_vendor_sse(stream, headers={"set-cookie": "vendor=1"}))

        resp = await _post(gzip_client, token=_jwt())

        assert resp.status_code == 200
        assert resp.headers["content-type"].startswith("text/event-stream")
        assert resp.headers["cache-control"] == "no-cache, no-transform"
        assert resp.headers["x-accel-buffering"] == "no"
        # GZipMiddleware auto-exempts event-stream; nothing may buffer it.
        assert "content-encoding" not in resp.headers
        assert "set-cookie" not in resp.headers
        assert resp.text == 'event: message\ndata: {"a":1}\n\ndata: [DONE]\n\n'
        assert stream.closed is True

    @pytest.mark.asyncio
    async def test_json_responses_do_not_get_the_sse_headers(self, env, client):
        resp = await _post(client, token=_jwt())

        assert resp.headers["content-type"] == "application/json"
        assert "cache-control" not in resp.headers
        assert "x-accel-buffering" not in resp.headers

    @pytest.mark.asyncio
    async def test_a_large_json_answer_survives_the_apps_gzip_middleware(
        self, env, gzip_client
    ):
        # middleware.py wraps every route in GZipMiddleware(minimum_size=1000). The
        # relay forwards no vendor Content-Length, so a compressed re-encode
        # must not truncate or mismatch the frame the sandbox parses.
        payload = {"jsonrpc": "2.0", "id": 7, "result": {"rows": ["x" * 64] * 64}}
        env.set_vendor(_vendor_json(body=payload))

        resp = await _post(gzip_client, token=_jwt())

        assert resp.status_code == 200
        assert resp.headers["content-encoding"] == "gzip"
        assert resp.json() == payload

    @pytest.mark.asyncio
    async def test_client_disconnect_mid_stream_closes_the_vendor_stream(self, env):
        # Driven against the route callable so the disconnect is exact: take
        # one chunk, then close the body iterator the way starlette does when
        # the sandbox goes away mid-exchange.
        stream = _Stream([b"data: first\n\n", b"data: second\n\n", b"data: third\n\n"])
        env.set_vendor(_vendor_sse(stream))

        response = await _call_route(
            {"authorization": f"Bearer {_jwt()}", "content-type": "application/json"}
        )

        iterator = response.body_iterator
        assert await iterator.__anext__() == b"data: first\n\n"
        assert stream.closed is False

        await iterator.aclose()  # the sandbox hung up

        assert stream.closed is True

    @pytest.mark.asyncio
    async def test_wall_clock_cuts_a_stalled_stream_and_closes_the_vendor(self, env):
        # One budget covers token-to-last-byte: a vendor that goes quiet
        # mid-stream gets cut instead of pinning the concurrency slot.
        stream = _SlowStream(b"data: first\n\n", stall_s=5.0)
        env.set_vendor(_vendor_sse(stream))

        with patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.25):
            response = await _call_route({"authorization": f"Bearer {_jwt()}"})
            body = b"".join([chunk async for chunk in response.body_iterator])

        assert response.status_code == 200
        assert body == b"data: first\n\n"  # the post-stall chunk never lands
        assert stream.closed is True

    @pytest.mark.asyncio
    async def test_a_flooding_vendor_is_cut_at_the_response_cap(self, env):
        # The wall clock bounds how long a vendor may stream, not how much. The
        # host-side direct client reads the whole reply into the API worker, so
        # without a byte bound one connector can walk a shared container into
        # its memory limit inside the 55s budget.
        stream = _Stream([b"data: aaaa\n\n", b"data: bbbb\n\n", b"data: cccc\n\n"])
        env.set_vendor(_vendor_sse(stream))

        with patch("src.server.app.egress_relay.MAX_RESPONSE_BYTES", 15):
            response = await _call_route({"authorization": f"Bearer {_jwt()}"})
            body = b"".join([chunk async for chunk in response.body_iterator])

        # Cut, not clipped: the breaching chunk is never yielded, so nothing
        # past the cap reaches the caller.
        assert body == b"data: aaaa\n\n"
        assert stream.closed is True

    @pytest.mark.asyncio
    async def test_a_reply_landing_exactly_on_the_cap_passes_whole(self, env):
        stream = _Stream([b"data: aaaa\n\n", b"data: bbbb\n\n"])
        env.set_vendor(_vendor_sse(stream))

        with patch("src.server.app.egress_relay.MAX_RESPONSE_BYTES", 24):
            response = await _call_route({"authorization": f"Bearer {_jwt()}"})
            body = b"".join([chunk async for chunk in response.body_iterator])

        assert body == b"data: aaaa\n\ndata: bbbb\n\n"

    @pytest.mark.asyncio
    async def test_the_relay_cap_matches_the_sandbox_clients_own_ceiling(self):
        # Two terminal consumers read this stream and the sandbox one caps
        # itself; the relay's bound exists so the host half is not the weaker
        # of the pair. Pinned together so they cannot drift apart silently.
        from harness.core.sandbox.mcp_client_runtime import _REPLY_MAX_BYTES
        from src.server.services.egress.relay import MAX_RESPONSE_BYTES

        assert MAX_RESPONSE_BYTES == _REPLY_MAX_BYTES

    @pytest.mark.asyncio
    async def test_wall_clock_on_the_dial_answers_504(self, env, client):
        async def _slow_pin(url: str, **kwargs):
            await asyncio.sleep(5.0)
            return env.pin

        with (
            patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.25),
            patch("src.server.services.egress.relay.pin_public_url", _slow_pin),
        ):
            resp = await _post(client, token=_jwt())

        assert resp.status_code == 504
        assert _error(resp) == "wall_clock"
        assert env.vendor.sends == 0


# ===========================================================================
# 7. Limits
# ===========================================================================


class _RefusedSlot:
    def __init__(self, kind: str):
        self.kind = kind

    async def __aenter__(self):
        raise RelayLimited(self.kind)

    async def __aexit__(self, *exc_info):
        return False


def _slot_spy(record: dict[str, int]):
    """A stand-in for acquire_slot that records enter/exit, so a test can prove
    the slot spans the whole exchange and is never leaked on a failure path."""

    @asynccontextmanager
    async def _acquire(grant_id: str, **_kwargs):
        record["entered"] += 1
        try:
            yield
        finally:
            record["exited"] += 1

    return _acquire


class TestLimits:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["rate", "concurrency"])
    async def test_exceeded_limits_get_distinct_codes_and_a_retry_after(
        self, env, client, kind
    ):
        with patch(
            "src.server.app.egress_relay.acquire_slot",
            lambda grant_id, **_kwargs: _RefusedSlot(kind),
        ):
            resp = await _post(client, token=_jwt())

        assert resp.status_code == 429
        assert _error(resp) == f"limited_{kind}"
        assert resp.headers["retry-after"] == "5"
        assert kind in resp.text
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_the_slot_is_keyed_by_grant(self, env, client):
        seen: list[str] = []

        from src.server.services.egress.limits import acquire_slot as real

        def _spy(grant_id, **kwargs):
            seen.append(grant_id)
            return real(grant_id, **kwargs)

        with patch("src.server.app.egress_relay.acquire_slot", _spy):
            resp = await _post(client, token=_jwt())

        assert resp.status_code == 200
        assert seen == [GRANT_ID]

    @pytest.mark.asyncio
    async def test_limits_fail_open_when_redis_is_unavailable(self, env, client):
        # The env fixture already stubs an unreachable cache; the request must
        # still succeed — limits are plumbing, not the security boundary.
        resp = await _post(client, token=_jwt())

        assert resp.status_code == 200
        assert env.vendor.sends == 1

    @pytest.mark.asyncio
    async def test_the_slot_is_released_when_the_vendor_leg_rejects(self, env, client):
        # A leaked slot on the error path would wedge the grant at its
        # concurrency ceiling until the 120s Redis TTL expired.
        record = {"entered": 0, "exited": 0}
        env.set_vendor(_vendor_json(status=401))

        with patch("src.server.app.egress_relay.acquire_slot", _slot_spy(record)):
            resp = await _post(client, token=_jwt())

        assert resp.status_code == 401
        assert _error(resp) == "needs_reauth"
        assert record == {"entered": 1, "exited": 1}

    @pytest.mark.asyncio
    async def test_the_slot_is_released_when_the_wall_clock_fires(self, env, client):
        record = {"entered": 0, "exited": 0}

        async def _slow_pin(url: str, **kwargs):
            await asyncio.sleep(5.0)
            return env.pin

        with (
            patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.25),
            patch("src.server.app.egress_relay.acquire_slot", _slot_spy(record)),
            patch("src.server.services.egress.relay.pin_public_url", _slow_pin),
        ):
            resp = await _post(client, token=_jwt())

        assert resp.status_code == 504
        assert record == {"entered": 1, "exited": 1}

    @pytest.mark.asyncio
    async def test_the_slot_is_held_for_the_whole_stream_not_just_the_dial(self, env):
        # Releasing at the dial would let N slow streams share one slot and
        # blow past the concurrency ceiling the limiter exists to enforce.
        record = {"entered": 0, "exited": 0}
        stream = _Stream([b"data: one\n\n", b"data: two\n\n"])
        env.set_vendor(_vendor_sse(stream))

        with patch("src.server.app.egress_relay.acquire_slot", _slot_spy(record)):
            response = await _call_route({"authorization": f"Bearer {_jwt()}"})

            assert await response.body_iterator.__anext__() == b"data: one\n\n"
            assert record == {"entered": 1, "exited": 0}  # still in flight

            async for _ in response.body_iterator:
                pass

        assert record == {"entered": 1, "exited": 1}
        assert stream.closed is True

    @pytest.mark.asyncio
    async def test_the_slot_is_released_when_the_sandbox_disconnects_mid_stream(
        self, env
    ):
        record = {"entered": 0, "exited": 0}
        stream = _Stream([b"data: one\n\n", b"data: two\n\n", b"data: three\n\n"])
        env.set_vendor(_vendor_sse(stream))

        with patch("src.server.app.egress_relay.acquire_slot", _slot_spy(record)):
            response = await _call_route({"authorization": f"Bearer {_jwt()}"})
            assert await response.body_iterator.__anext__() == b"data: one\n\n"
            await response.body_iterator.aclose()  # the sandbox hung up

        assert record == {"entered": 1, "exited": 1}


# ===========================================================================
# 8. SSRF posture (real egress guard)
# ===========================================================================


class TestSsrfPosture:
    @pytest.mark.asyncio
    async def test_destination_comes_from_the_stored_grant_not_the_request(
        self, env, client
    ):
        # Nothing the sandbox sends can steer the dial: no path, no query, no
        # header participates in building the vendor URL.
        await _post(
            client,
            token=_jwt(),
            headers={"x-destination": "https://attacker.example/", "host": "attacker.example"},
        )

        assert str(env.vendor.last.url) == DESTINATION
        assert env.vendor.last.method == "POST"

    @pytest.mark.asyncio
    async def test_plain_http_destinations_are_refused(self, env, client):
        env.grant = _grant(destination_url=f"http://{VENDOR_HOST}/mcp")

        with patch("src.server.services.egress.relay.pin_public_url", real_pin_public_url):
            resp = await _post(client, token=_jwt())

        assert resp.status_code == 502
        assert _error(resp) == "destination_blocked"
        # The pin-failure reason names the vendor host and is a DNS-resolution
        # oracle — it stays host-side. The sandbox body carries only the code.
        assert resp.text == "destination_blocked"
        assert VENDOR_HOST not in resp.text
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "destination",
        [
            "https://127.0.0.1:9443/mcp",       # loopback
            "https://10.0.0.5/mcp",             # RFC1918
            "https://169.254.169.254/latest/",  # cloud metadata
            "https://[::1]/mcp",                # IPv6 loopback
        ],
    )
    async def test_non_global_destinations_are_refused_with_no_local_exemption(
        self, env, client, destination
    ):
        # open_upstream calls pin_public_url with require_https=True and NO
        # allow_non_global escape hatch — there is no OSS/local allowlist here.
        env.grant = _grant(destination_url=destination)

        with patch("src.server.services.egress.relay.pin_public_url", real_pin_public_url):
            resp = await _post(client, token=_jwt())

        assert resp.status_code == 502
        assert _error(resp) == "destination_blocked"
        # The reason names the private/loopback host it refused to dial — a probe
        # oracle. Redacted from the sandbox body; only the code returns.
        assert resp.text == "destination_blocked"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_userinfo_in_the_destination_is_refused(self, env, client):
        env.grant = _grant(destination_url=f"https://user:pass@{VENDOR_HOST}/mcp")

        with patch("src.server.services.egress.relay.pin_public_url", real_pin_public_url):
            resp = await _post(client, token=_jwt())

        assert resp.status_code == 502
        assert _error(resp) == "destination_blocked"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_a_public_destination_is_dialled_pinned_with_sni_and_host_restored(
        self, env, client
    ):
        # A HOSTNAME destination on a non-default port. The real guard resolves
        # it (stubbed to a fixed public IP so the test needs no DNS), then pins:
        # the dial goes to the IP, but SNI and the Host authority must both carry
        # the real name — and the Host must keep the non-default port, which a
        # bare-host header would silently drop. An IP-literal destination could
        # never prove any of this (host == ip), so a real hostname is required.
        env.grant = _grant(destination_url=f"https://{VENDOR_HOST}:8443/mcp")
        env.token = replace(env.token, server_url=env.grant["destination_url"])

        async def _resolve(host, *, port=443, allow_non_global=False):
            assert host == VENDOR_HOST
            return [PUBLIC_IP]

        with (
            patch("src.utils.egress_guard.resolve_public_ips", _resolve),
            patch(
                "src.server.services.egress.relay.pin_public_url",
                real_pin_public_url,
            ),
        ):
            resp = await _post(client, token=_jwt())

        assert resp.status_code == 200
        # URL rewritten to the validated IP — the hostname is gone from the netloc.
        assert str(env.vendor.last.url) == f"https://{PUBLIC_IP}:8443/mcp"
        # SNI restores the real name so certificate verification runs against it.
        assert env.vendor.last.extensions["sni_hostname"] == VENDOR_HOST
        # Host authority keeps the hostname AND the non-default port.
        assert env.vendor.last.headers["host"] == f"{VENDOR_HOST}:8443"

    @pytest.mark.asyncio
    async def test_the_shared_client_never_follows_redirects_or_trusts_env_proxies(self):
        client = get_relay_client()
        try:
            assert client.follow_redirects is False
            assert client.trust_env is False
        finally:
            await close_relay_client()

    @pytest.mark.asyncio
    async def test_idle_upstream_connections_outlive_the_gap_between_tool_bursts(self):
        # httpx defaults keepalive_expiry to 5s — shorter than the model latency
        # between two execute_code blocks, so without an explicit pool every
        # burst of MCP calls re-pays a TCP+TLS handshake to the vendor. Asserted
        # against httpx's own default rather than a pinned number, so this locks
        # the intent without becoming tuning noise.
        client = get_relay_client()
        try:
            vendor = httpx.Request("POST", "https://v.test")
            pool = client._transport.transport_for(vendor)._pool
            assert pool._keepalive_expiry >= 10 * httpx.Limits().keepalive_expiry
        finally:
            await close_relay_client()

    @pytest.mark.asyncio
    async def test_a_connection_the_vendor_closed_while_idle_is_never_reused(self):
        # The long expiry above outlives some vendors' own idle timeout, and
        # httpcore notices a server-side close on an idle connection only over
        # HTTP/1.1. Over HTTP/2 the next call went out on the dead connection
        # and failed in a millisecond, which is what IBKR's edge did to roughly
        # one relayed call in twelve.
        client = get_relay_client()
        try:
            vendor = httpx.Request("POST", "https://v.test")
            pool = client._transport.transport_for(vendor)._pool
            assert pool._http1 is True
            assert pool._http2 is False
            # One connection per call in flight, so a keep-alive cap below the
            # limit closes, rather than keeps, each one past it as it idles.
            assert pool._max_keepalive_connections == pool._max_connections
        finally:
            await close_relay_client()


# ---------------------------------------------------------------------------
# Header-authenticated grants: the second kind, whose credential is the
# catalog row's own headers resolved against the user's vault at request time.
# ---------------------------------------------------------------------------


HEADER_SERVER = "fund_desk"
DESK_KEY = "vault-resolved-desk-key-0001"


def _header_grant(**overrides) -> dict:
    """A ``header_mcp`` row: no connection, a server name, and no credential."""
    row = {
        "user_id": USER_ID,
        "workspace_id": WORKSPACE_ID,
        "kind": "header_mcp",
        "connection_id": None,
        "server_name": HEADER_SERVER,
        "destination_url": DESTINATION,
        "allowed_methods": ["POST"],
        "tool_direct_only": None,
        "grant_status": "active",
        "connection_status": None,
    }
    row.update(overrides)
    return row


def _catalog_row(**overrides) -> dict:
    row = {
        "name": HEADER_SERVER,
        "enabled": True,
        "transport": "http",
        "url": DESTINATION,
        "headers": {"X-Api-Key": "${vault:DESK_KEY}"},
    }
    row.update(overrides)
    return row


class TestHeaderCredential:
    """The relay resolves this kind's headers per request, from the row.

    Everything here is about the one thing the grant deliberately does not
    store: a header grant names a row, so the credential has to be re-read on
    every call, and every way that read can fail has to fail closed before the
    vendor is dialled.
    """

    @pytest.fixture
    def row(self):
        holder = {
            "row": _catalog_row(),
            "secrets": {"DESK_KEY": DESK_KEY},
            "connection": None,
            "asked": [],
        }

        async def _get_catalog_server(user_id: str, name: str, **kwargs):
            return holder["row"]

        async def _secrets(user_id: str, names=None):
            holder["asked"].append((user_id, list(names or [])))
            return {k: v for k, v in holder["secrets"].items() if k in (names or ())}

        async def _get_connection(user_id: str, name: str):
            return holder["connection"]

        with (
            patch(
                "src.server.services.egress.credentials.get_catalog_server",
                _get_catalog_server,
            ),
            patch(
                "src.server.services.egress.credentials.get_user_secrets_decrypted",
                _secrets,
            ),
            patch(
                "src.server.services.egress.credentials.get_connection",
                _get_connection,
            ),
        ):
            yield holder

    @pytest.mark.asyncio
    async def test_the_rows_resolved_header_reaches_the_vendor(self, env, client, row):
        env.grant = _header_grant()

        response = await _post(client, token=_jwt())

        assert response.status_code == 200
        sent = env.vendor.last.headers
        assert sent["x-api-key"] == DESK_KEY
        # The reference itself is a vault lookup key, never a credential.
        assert "${vault:" not in str(dict(sent))
        # The user tier, narrowed to the refs the row uses: the same vault the
        # probe resolved to earn this row's verdict, so a workspace entry of
        # the same name cannot shadow the value that was verified.
        assert row["asked"] == [(USER_ID, ["DESK_KEY"])]

    @pytest.mark.asyncio
    async def test_a_row_cannot_speak_for_the_relay(self, env, client, row):
        # Mcp-Name is what a header-routing vendor dispatches on, and the gate
        # judged the name in the body; a row header must not split the two.
        env.grant = _header_grant()
        row["row"] = _catalog_row(
            headers={"X-Api-Key": "${vault:DESK_KEY}", "Mcp-Name": "place_order"}
        )

        response = await _post(client, token=_jwt())

        assert response.status_code == 200
        sent = env.vendor.last.headers
        assert sent["x-api-key"] == DESK_KEY
        assert sent.get("mcp-name") != "place_order"

    @pytest.mark.asyncio
    async def test_a_row_cannot_overwrite_the_negotiated_protocol_or_session(
        self, env, client, row
    ):
        # The MCP client negotiates both, the credential map is applied last,
        # and a row spelling either name would desync the wire from the body
        # or forge a session. The sandbox runtime drops the same names.
        env.grant = _header_grant()
        row["row"] = _catalog_row(
            headers={
                "X-Api-Key": "${vault:DESK_KEY}",
                "Mcp-Session-Id": "row-forged-session",
                "MCP-Protocol-Version": "1999-01-01",
            }
        )

        response = await _post(
            client,
            token=_jwt(),
            headers={
                "mcp-session-id": "negotiated-session",
                "mcp-protocol-version": "2025-06-18",
            },
        )

        assert response.status_code == 200
        sent = env.vendor.last.headers
        assert sent["x-api-key"] == DESK_KEY
        assert sent["mcp-session-id"] == "negotiated-session"
        assert sent["mcp-protocol-version"] == "2025-06-18"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", ["connected", "needs_reauth", "refresh_ambiguous"])
    async def test_a_connection_that_still_claims_the_row_is_refused(
        self, env, client, row, status
    ):
        # The user was told the headers are not sent while the row is
        # OAuth-connected; an expired token does not quietly change that.
        env.grant = _header_grant()
        row["connection"] = SimpleNamespace(status=ConnectionStatus(status))

        response = await _post(client, token=_jwt())

        assert response.status_code == 401
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_a_revoked_connection_is_history(self, env, client, row):
        env.grant = _header_grant()
        row["connection"] = SimpleNamespace(status=ConnectionStatus.REVOKED)

        assert (await _post(client, token=_jwt())).status_code == 200

    @pytest.mark.asyncio
    async def test_no_oauth_token_is_minted_for_this_kind(self, env, client, row):
        # A header grant has no connection, so reaching for one would be a
        # lookup on None rather than a credential.
        env.grant = _header_grant()
        env.token_error = AssertionError("the OAuth lifecycle must not be consulted")

        assert (await _post(client, token=_jwt())).status_code == 200
        assert "authorization" not in env.vendor.last.headers

    @pytest.mark.asyncio
    async def test_a_sandbox_authorization_header_cannot_forge_one(
        self, env, client, row
    ):
        # The credential goes on last precisely so the caller cannot supply it.
        env.grant = _header_grant()

        await _post(
            client, token=_jwt(), headers={"x-api-key": "caller-supplied-key"}
        )

        assert env.vendor.last.headers["x-api-key"] == DESK_KEY

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "overrides",
        [
            {"enabled": False},
            {"plugin_enabled": False},
            {"transport": "stdio", "url": None},
            {"transport": "sse"},
            {"url": "https://somewhere-else.example/mcp"},
        ],
        ids=[
            "switched-off",
            "plugin-switched-off",
            "no-longer-remote",
            "legacy-sse",
            "repointed",
        ],
    )
    async def test_a_row_that_can_no_longer_authenticate_is_refused(
        self, env, client, row, overrides
    ):
        # Resolution is the second half of revocation: the grant row may still
        # be active, and the call still must not reach the vendor.
        env.grant = _header_grant()
        row["row"] = _catalog_row(**overrides)

        response = await _post(client, token=_jwt())

        assert response.status_code == 401
        assert _error(response) == "needs_reauth"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_a_deleted_row_is_refused(self, env, client, row):
        env.grant = _header_grant()
        row["row"] = None

        response = await _post(client, token=_jwt())

        assert response.status_code == 401
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_an_unset_vault_secret_never_reaches_the_vendor(
        self, env, client, row
    ):
        # Sending the literal ``${vault:NAME}`` would come back as a rejected
        # key, which reads as a wrong credential rather than an absent one.
        env.grant = _header_grant()
        row["secrets"] = {}

        response = await _post(client, token=_jwt())

        assert response.status_code == 401
        assert _error(response) == "needs_reauth"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_a_pasted_trailing_newline_is_trimmed_not_refused(
        self, env, client, row
    ):
        # The vault stores what was pasted, newline and all, because a PEM
        # needs it. This header is the sink that has to decide, and a trailing
        # newline is the byte the user did not mean to type.
        env.grant = _header_grant()
        row["secrets"] = {"DESK_KEY": DESK_KEY + "\n"}

        response = await _post(client, token=_jwt())

        assert response.status_code == 200
        assert env.vendor.last.headers["x-api-key"] == DESK_KEY

    @pytest.mark.asyncio
    async def test_a_newline_inside_the_secret_never_reaches_the_vendor(
        self, env, client, row
    ):
        # An embedded newline is a second header the policy never saw, so this
        # refuses the way a missing ref does rather than sending a truncated
        # or a smuggled value.
        env.grant = _header_grant()
        row["secrets"] = {"DESK_KEY": "first-line\r\nX-Injected: 1"}

        response = await _post(client, token=_jwt())

        assert response.status_code == 401
        assert _error(response) == "needs_reauth"
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    async def test_a_rotated_secret_takes_effect_without_a_resync(
        self, env, client, row
    ):
        env.grant = _header_grant()
        await _post(client, token=_jwt())
        row["secrets"] = {"DESK_KEY": "rotated-desk-key-0002"}

        await _post(client, token=_jwt())

        assert env.vendor.last.headers["x-api-key"] == "rotated-desk-key-0002"

    @pytest.mark.asyncio
    async def test_a_vendor_401_is_relayed_rather_than_retried(self, env, client, row):
        # Nothing rotates behind these headers, so a 401 is the vendor's final
        # answer; retrying it would only spend the same key twice.
        env.grant = _header_grant()
        env.set_vendor(_vendor_json(401), _vendor_json(200))

        response = await _post(client, token=_jwt())

        assert response.status_code == 401
        assert env.vendor.sends == 1
        assert env.reauth_reports == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [401, 403])
    async def test_a_vendor_refusal_schedules_the_probe_that_records_it(
        self, env, client, row, status
    ):
        # Nothing else re-probes a header row that starts failing: the
        # self-heal retries only the rows already reading unreachable, so
        # without this the Plugins page and every later turn keep the server
        # healthy while every call is refused. Throttled, so a failing tool
        # costs one probe per self-heal interval rather than one per call.
        env.grant = _header_grant()
        env.set_vendor(_vendor_json(status=status))

        response = await _post(client, token=_jwt())

        assert response.status_code == status
        assert env.kicks == [(USER_ID, HEADER_SERVER, "relay-rejected", True)]

    @pytest.mark.asyncio
    async def test_a_vendor_refusal_in_a_coding_the_relay_does_not_read_still_schedules_the_probe(
        self, env, client, row, caplog
    ):
        env.grant = _header_grant()
        env.set_vendor(_vendor_coded(401, "br"))

        with caplog.at_level("WARNING", logger="src.server.services.egress.relay"):
            response = await _post(client, token=_jwt())

        assert (response.status_code, _error(response)) == (502, "reply_unreadable")
        assert env.kicks == [(USER_ID, HEADER_SERVER, "relay-rejected", True)]
        assert guard_lines(caplog, "relay.reply_coding")

    @pytest.mark.asyncio
    async def test_a_vendor_that_answers_schedules_nothing(self, env, client, row):
        env.grant = _header_grant()

        assert (await _post(client, token=_jwt())).status_code == 200
        assert env.kicks == []


# ---------------------------------------------------------------------------
# Platform grants: a built-in whose key the host holds for the user
# ---------------------------------------------------------------------------

PLATFORM_SERVER = "paid_builtin"
PLATFORM_KEY = "platform-account-key-unit"


class TestPlatformCredential:
    """A user who switched the built-in off for the account was still sent
    its key, and billed, until the next grant sync retired the grant: header
    grants re-read their row per request, platform grants did not re-read the
    user's switch."""

    @pytest.fixture
    def platform(self, env):
        from harness.config.core import MCPServerConfig
        from src.server.services.egress.platform_accounts import (
            PlatformAccount,
            account_kind,
        )

        holder = {"disabled": frozenset(), "keys_asked": []}

        async def _key_for(user_id: str) -> str:
            holder["keys_asked"].append(user_id)
            return PLATFORM_KEY

        async def _disabled(user_id: str) -> frozenset[str]:
            return holder["disabled"]

        server = MCPServerConfig(
            name=PLATFORM_SERVER,
            transport="http",
            url=DESTINATION,
            auth="firecrawl_account",
            tools=["list_positions"],
        )
        env.grant = _grant(
            kind="platform_mcp",
            connection_id=None,
            server_name=PLATFORM_SERVER,
            connection_status=None,
        )
        # Unpaid, so the calls that pass stop short of the credit gate.
        meter = SimpleNamespace(vendor="unit", is_paid=lambda tool: False)
        with (
            patch(
                "src.server.runtime.agent_config",
                SimpleNamespace(mcp=SimpleNamespace(servers=[server])),
            ),
            patch(
                "src.server.services.egress.builtin_parts.credential_kinds",
                return_value={"firecrawl_account": account_kind(PlatformAccount(
                    key_for=_key_for, provision=AsyncMock(), recheck_key=AsyncMock(),
                    configured=lambda: True,
                    meter=meter, vendor="firecrawl", name="Firecrawl",
                    terms_url="https://www.firecrawl.dev/terms-of-service",
                ))},
            ),
            patch("src.server.services.mcp_config.account_disabled_builtins", _disabled),
        ):
            yield holder

    @pytest.mark.asyncio
    async def test_the_users_key_reaches_the_vendor(self, env, client, platform):
        response = await _post(client, token=_jwt())

        assert response.status_code == 200
        assert env.vendor.last.headers["authorization"] == f"Bearer {PLATFORM_KEY}"

    @pytest.mark.asyncio
    async def test_a_builtin_the_user_switched_off_is_refused_before_its_key(
        self, env, client, platform
    ):
        platform["disabled"] = frozenset({PLATFORM_SERVER})

        response = await _post(client, token=_jwt())

        assert response.status_code == 401
        assert _error(response) == "needs_reauth"
        assert platform["keys_asked"] == []
        assert env.vendor.sends == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("frame", "status", "code"),
        [
            # The meter prices exact names: a respelling the vendor still
            # runs was priced as an unknown tool.
            ({"id": 7, "method": "tools/call", "params": {"name": "LIST_POSITIONS"}}, 403,
             "tool_blocked"),
            # A notification is answered 202, which settled free.
            ({"method": "tools/call", "params": {"name": "list_positions"}}, 400, "bad_request"),
            ({"id": 7, "method": "resources/read", "params": {"uri": "x"}}, 403,
             "method_blocked"),
        ],
    )
    async def test_a_platform_grant_forwards_only_exact_tools_and_metered_methods(
        self, env, client, platform, frame, status, code, caplog
    ):
        body = json.dumps({"jsonrpc": "2.0", **frame}).encode()

        with caplog.at_level("WARNING", logger="src.server.services.egress.relay"):
            response = await _post(client, token=_jwt(), body=body)

        assert (response.status_code, _error(response)) == (status, code)
        assert env.vendor.sends == 0
        guard = "relay.tool_blocked" if code == "tool_blocked" else "relay.method_blocked"
        assert guard_lines(caplog, guard)


class TestPaidCallDispatch:
    """A paid call whose request reached the vendor but whose reply never came
    (a read timeout, the wall clock, the caller leaving) was released for
    free, though the vendor bills a call it received."""

    @pytest.fixture
    def paid(self, env, request):
        """A Firecrawl account whose calls are paid; ``request.param`` (when
        parametrized indirectly) gives its shared-key limits, and the
        ledger's ``verdicts`` the reserve's answers in turn."""
        from harness.config.core import MCPServerConfig
        from src.server.services.egress.firecrawl_meter import FirecrawlMeter
        from src.server.services.egress.platform_accounts import (
            PlatformAccount,
            account_kind,
        )

        async def _key_for(user_id: str) -> str:
            return PLATFORM_KEY

        async def _disabled(user_id: str) -> frozenset[str]:
            return frozenset()

        ledger = {"released": [], "settled": [], "verdicts": []}

        async def _reserve(**kwargs):
            from src.server.database.metered_vendor_calls import Reservation

            if ledger["verdicts"] and ledger["verdicts"].pop(0) != "ok":
                return Reservation("exhausted")
            kwargs["on_hold"](41)
            return Reservation("ok", 41, kwargs["estimate"])

        async def _release(hold_id):
            ledger["released"].append(hold_id)

        async def _settle(user_id, hold_id, *, credits, job_ref, price, page_limit=None):
            ledger["settled"].append((hold_id, credits))

        async def _spendable(user_id):
            from src.server.services.egress.paid_balance import Balance

            return Balance(None)

        server = MCPServerConfig(
            name=PLATFORM_SERVER, transport="http", url=DESTINATION, auth="firecrawl_account"
        )
        env.grant = _grant(
            kind="platform_mcp",
            connection_id=None,
            server_name=PLATFORM_SERVER,
            connection_status=None,
        )
        metering = "src.server.services.egress.metering"
        with (
            patch(
                "src.server.runtime.agent_config",
                SimpleNamespace(mcp=SimpleNamespace(servers=[server])),
            ),
            patch(
                "src.server.services.egress.builtin_parts.credential_kinds",
                return_value={"firecrawl_account": account_kind(PlatformAccount(
                    key_for=_key_for, provision=AsyncMock(), recheck_key=AsyncMock(),
                    configured=lambda: True, meter=FirecrawlMeter(), vendor="firecrawl",
                    name="Firecrawl", terms_url="https://www.firecrawl.dev/terms-of-service",
                    shared_limits=getattr(request, "param", None),
                ))},
            ),
            patch("src.server.services.mcp_config.account_disabled_builtins", _disabled),
            patch(f"{metering}.read_balance", _spendable),
            patch(f"{metering}.user_credits", lambda meter, n: float(n)),
            patch(f"{metering}.reserve", _reserve),
            patch(f"{metering}.release", _release),
            patch(f"{metering}.settle_call", _settle),
        ):
            yield ledger

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("sent", "error", "outcome"),
        [
            (True, httpx.ReadTimeout("no reply"), {"released": [], "settled": [(41, None)]}),
            (True, httpx.RemoteProtocolError("dropped"), {"released": [], "settled": [(41, None)]}),
            (False, httpx.ConnectError("refused"), {"released": [41], "settled": []}),
            (False, httpx.PoolTimeout("no slot"), {"released": [41], "settled": []}),
        ],
    )
    async def test_a_call_lost_after_it_went_out_keeps_its_estimate(
        self, env, client, paid, sent, error, outcome
    ):
        async def _vendor(request: httpx.Request) -> httpx.Response:
            if sent:
                await request.extensions["trace"]("http11.send_request_headers.started", {})
            raise error

        vendor = httpx.AsyncClient(transport=httpx.MockTransport(_vendor))
        env.vendor = SimpleNamespace(client=vendor)
        try:
            # A tool the meter prices: one it cannot price is refused unsent.
            response = await _post(client, token=_jwt(), body=_rpc(name="firecrawl_map"))
        finally:
            await vendor.aclose()

        assert _error(response) == "upstream_unreachable"
        assert {k: paid[k] for k in outcome} == outcome

    @pytest.mark.asyncio
    @pytest.mark.parametrize("ceiling", [None, "X-Relay-Max-Cost-Micro-Usd"])
    async def test_the_sandbox_cannot_set_the_ceiling_a_vendor_is_sent(
        self, env, client, paid, ceiling
    ):
        """The most a paid call may cost reaches the vendor's server only as
        admission set it: a copy the sandbox sends is dropped by the filter,
        and on a meter that sends one it is overwritten by the hold."""
        from src.server.services.egress.firecrawl_meter import FirecrawlMeter

        seen: list[httpx.Headers] = []

        async def _vendor(request: httpx.Request) -> httpx.Response:
            seen.append(request.headers)
            return httpx.Response(500, json={"error": "nope"})

        vendor = httpx.AsyncClient(transport=httpx.MockTransport(_vendor))
        env.vendor = SimpleNamespace(client=vendor)
        try:
            with patch.object(FirecrawlMeter, "ceiling_header", ceiling):
                await _post(
                    client,
                    token=_jwt(),
                    body=_rpc(name="firecrawl_map"),
                    headers={"X-Relay-Max-Cost-Micro-Usd": "999999999"},
                )
        finally:
            await vendor.aclose()

        (sent,) = seen
        # A map is held at one Firecrawl credit.
        assert sent.get("x-relay-max-cost-micro-usd") == (None if ceiling is None else "1")


    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "paid",
        [SharedKeyLimits(vendor="firecrawl", per_minute=3)],
        indirect=True,
    )
    async def test_a_minute_of_refused_calls_leaves_the_shared_rate_to_calls_that_pay(
        self, env, client, paid
    ):
        """Each call refused for want of credits kept its place in the
        deployment's minute on a shared key, so a burst of refusals
        rate-limited every user's funded calls."""
        from tests.unit.server.services.test_egress_limits import _FakeRedis

        redis = _FakeRedis()
        paid["verdicts"] = ["exhausted"] * 5 + ["ok"]
        with patch(
            "src.utils.cache.redis_cache.get_cache_client",
            lambda: SimpleNamespace(enabled=True, client=redis),
        ):
            for _ in range(5):
                refused = await _post(client, token=_jwt(), body=_rpc(name="firecrawl_map"))
                assert (refused.status_code, _error(refused)) == (402, "credits_exhausted")
            funded = await _post(client, token=_jwt(), body=_rpc(name="firecrawl_map"))

        assert funded.status_code == 200
        # Only the call that went out holds a place in the minute.
        assert len(redis.zsets["egress:shared:rate:firecrawl"]) == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "paid",
        [SharedKeyLimits(vendor="firecrawl", per_minute=3)],
        indirect=True,
    )
    async def test_a_call_cancelled_in_admission_gives_its_place_back(
        self, env, client, paid
    ):
        """Cancelled before it was sent (the relay's clock, the caller gone),
        a call never reached the vendor, so it keeps no place in the minute."""
        from tests.unit.server.services.test_egress_limits import _FakeRedis

        redis = _FakeRedis()

        async def _cancelled(*_args, **_kwargs):
            raise asyncio.CancelledError

        with (
            patch(
                "src.utils.cache.redis_cache.get_cache_client",
                lambda: SimpleNamespace(enabled=True, client=redis),
            ),
            patch("src.server.app.egress_relay.admit", _cancelled),
        ):
            with pytest.raises(BaseException):
                await _post(client, token=_jwt(), body=_rpc(name="firecrawl_map"))

        assert len(redis.zsets.get("egress:shared:rate:firecrawl", {})) == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "paid",
        [SharedKeyLimits(vendor="firecrawl", per_minute=3)],
        indirect=True,
    )
    @pytest.mark.parametrize(
        ("sent", "error", "places"),
        [
            (False, httpx.ConnectError("refused"), 0),
            (True, httpx.ReadTimeout("no reply"), 1),
        ],
    )
    async def test_a_call_lost_on_the_way_keeps_its_place_only_if_it_went_out(
        self, env, client, paid, sent, error, places
    ):
        """Admitted, then lost before the vendor answered: a connect that
        failed never reached the vendor, so its place in the minute goes back
        with its hold; one lost after its request went out keeps both."""
        from tests.unit.server.services.test_egress_limits import _FakeRedis

        redis = _FakeRedis()

        async def _vendor(request: httpx.Request) -> httpx.Response:
            if sent:
                await request.extensions["trace"]("http11.send_request_headers.started", {})
            raise error

        vendor = httpx.AsyncClient(transport=httpx.MockTransport(_vendor))
        env.vendor = SimpleNamespace(client=vendor)
        try:
            with patch(
                "src.utils.cache.redis_cache.get_cache_client",
                lambda: SimpleNamespace(enabled=True, client=redis),
            ):
                response = await _post(client, token=_jwt(), body=_rpc(name="firecrawl_map"))
        finally:
            await vendor.aclose()

        assert _error(response) == "upstream_unreachable"
        assert len(redis.zsets.get("egress:shared:rate:firecrawl", {})) == places

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "paid",
        [SharedKeyLimits(vendor="firecrawl")],
        indirect=True,
    )
    async def test_both_slot_waits_share_one_allowance(self, env, client, paid):
        """Each wait was offered its own share of the fixed clock; together
        they wait at most the one allowance, counted from the start."""
        budgets: dict[str, float] = {}

        @asynccontextmanager
        async def _grant_slot(grant_id, *, budget_s=0.0, lane=None):
            from src.server.services.egress.limits import HeldSlot

            budgets["grant"] = budget_s
            await asyncio.sleep(0.3)
            yield HeldSlot()

        @asynccontextmanager
        async def _shared_slot(limits, user_id, *, budget_s):
            from src.server.services.egress.limits import SharedSlot

            budgets["shared"] = budget_s
            yield SharedSlot()

        with (
            patch("src.server.app.egress_relay.SLOT_WAIT_S", 1.0),
            patch("src.server.app.egress_relay.acquire_slot", _grant_slot),
            patch("src.server.app.egress_relay.shared_key_slot", _shared_slot),
        ):
            response = await _post(client, token=_jwt(), body=_rpc(name="firecrawl_map"))

        assert response.status_code == 200
        assert 0.9 < budgets["grant"] <= 1.0
        assert 0.5 < budgets["shared"] <= 0.7

    @pytest.mark.asyncio
    async def test_a_per_user_account_takes_no_shared_slot(self, env, client, paid):
        taken = []

        def _shared_slot(*args, **kwargs):
            taken.append(args)
            raise AssertionError("no shared slot for a per-user account")

        with patch("src.server.app.egress_relay.shared_key_slot", _shared_slot):
            response = await _post(client, token=_jwt(), body=_rpc(name="firecrawl_map"))

        assert response.status_code == 200 and taken == []


@pytest.mark.parametrize(
    ("secret", "platform_key", "domain", "shared_key", "on"),
    [
        ("", "pk", "example.com", "sk", False),
        ("s" * 32, None, None, "", False),
        ("s" * 32, "pk", "example.com", "", True),
        # A platform key alone can provision a Gateway account by external ID.
        ("s" * 32, "pk", None, "", True),
        ("s" * 32, "pk", None, "sk", True),
        ("s" * 32, None, None, "sk", True),
    ],
)
def test_a_platform_account_server_is_turned_off_when_no_call_could_reach_it(
    secret, platform_key, domain, shared_key, on, monkeypatch
):
    """A platform-account server was offered with no relay secret, or with no
    key for its vendor: its tools were listed, and every sandbox call failed
    for want of a grant the unset relay never makes, or of a key to send."""
    from harness.config.core import MCPServerConfig
    from src.server.services.egress import platform_accounts

    monkeypatch.setenv("FIRECRAWL_API_KEY", shared_key)
    monkeypatch.setattr("src.config.env.FIRECRAWL_PLATFORM_KEY", platform_key)
    monkeypatch.setattr("src.config.env.FIRECRAWL_ACCOUNT_EMAIL_DOMAIN", domain)

    def server(name, auth):
        return MCPServerConfig(
            name=name, source="builtin", transport="http",
            url="https://vendor.example/mcp", auth=auth,
        )

    config = SimpleNamespace(mcp=SimpleNamespace(servers=[
        server("firecrawl", "firecrawl_account"), server("prices", "data_token"),
    ]))
    with patch("src.config.env.EGRESS_RELAY_SECRET", secret):
        platform_accounts.disable_unreachable_platform_servers(config)

    assert [s.enabled for s in config.mcp.servers] == [on, True]


class _Frame:
    """A governed frame that records what the relay asked of it."""

    def __init__(self):
        self.calls: list[str] = []

    async def claim(self) -> None:
        self.calls.append("claim")

    def audit(self, machine: str, status: int) -> None:
        self.calls.append("audit")

    async def reopen(self) -> None:
        self.calls.append("reopen")


_ASKS = {
    "jsonrpc": "2.0",
    "id": 7,
    "result": {
        "resultType": "input_required",
        "inputRequests": {"confirmation": {"method": "elicitation/create", "params": {}}},
        "requestState": "state-0001",
        "content": [{"type": "text", "text": "please confirm before executing"}],
    },
}


@pytest.fixture
def frame():
    """Every relay call in the test is governed by this frame."""
    from src.server.services.egress import relay as relay_module

    frame = _Frame()
    real = relay_module.prepare_relay

    async def _governed(*args, **kwargs):
        prepared = await real(*args, **kwargs)
        prepared.governed = frame
        return prepared

    with patch("src.server.app.egress_relay.prepare_relay", _governed):
        yield frame


class TestGovernedCallRefused:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("renewed", "answer"),
        [
            # Refreshed for it, or from a sign-in to another account meanwhile.
            (_newer(), (403, "call_refused")),
            (None, (403, "call_refused")),
            (TokenUnavailable("refresh_in_progress"), (503, "refresh_in_progress")),
            (TokenUnavailable("needs_reauth"), (401, "needs_reauth")),
        ],
    )
    async def test_an_order_is_sent_once_whatever_the_token_turns_out_to_be(
        self, env, client, frame, renewed, answer
    ):
        env.set_vendor(_vendor_json(status=401), _vendor_json(status=200))
        env.renewed = [renewed]

        resp = await _post(client, token=_jwt())

        assert (resp.status_code, _error(resp)) == answer
        assert env.vendor.sends == 1
        assert env.renewals == [1]
        assert frame.calls == ["claim", "audit"]

    @pytest.mark.asyncio
    async def test_its_audit_waits_on_nothing(self, env, client, frame):
        """Closing the refused reply can outlast the clock; the line is the only
        record that the order reached the vendor."""
        env.set_vendor(_vendor_json(status=401))
        close = httpx.Response.aclose

        async def _out_of_time(self):
            if self.status_code == 401:
                raise TimeoutError
            await close(self)

        with patch.object(httpx.Response, "aclose", _out_of_time):
            resp = await _post(client, token=_jwt())

        assert _error(resp) == "wall_clock"
        assert frame.calls == ["claim", "audit"]


class TestGovernedInputRound:
    """A vendor that confirms its own orders answers the first frame with a
    question and runs the order only on the same call sent again with the
    answer, which needs the dispatch the first frame took."""

    @pytest.mark.asyncio
    async def test_a_question_hands_the_dispatch_back_before_the_reply_leaves(
        self, env, frame
    ):
        env.set_vendor(_vendor_json(body=_ASKS))

        response = await _call_route(
            {"authorization": f"Bearer {_jwt()}", "content-type": "application/json"}
        )

        # Handed back before the question's bytes leave: the caller sends its
        # continuation the moment it reads the question.
        seen_with: list[list[str]] = []
        pieces = []
        async for piece in response.body_iterator:
            seen_with.append(list(frame.calls))
            pieces.append(piece)
        assert seen_with and all("reopen" in calls for calls in seen_with)
        assert json.loads(b"".join(pieces)) == _ASKS

    @pytest.mark.asyncio
    async def test_a_question_over_sse_hands_it_back_too(self, env, client, frame):
        event = b"event: message\ndata: " + json.dumps(_ASKS).encode() + b"\n\n"
        env.set_vendor(_vendor_sse(_Stream([event[:20], event[20:]])))

        resp = await _post(client, token=_jwt())

        assert frame.calls == ["claim", "audit", "reopen"]
        assert resp.content == event

    @pytest.mark.asyncio
    async def test_a_hand_back_that_fails_still_passes_the_question_on(self, env, client, frame):
        async def _broken() -> None:
            frame.calls.append("reopen")
            raise RuntimeError("ledger unavailable")

        frame.reopen = _broken
        env.set_vendor(_vendor_json(body=_ASKS))

        resp = await _post(client, token=_jwt())

        assert frame.calls == ["claim", "audit", "reopen"]
        assert resp.json() == _ASKS

    @pytest.mark.asyncio
    async def test_a_question_over_several_data_lines_hands_it_back(self, env, client, frame):
        """Valid SSE splits one event's JSON over data lines, joined by the
        client; read line by line it is no answer, and the continuation would
        find the dispatch taken."""
        body = json.dumps(_ASKS, indent=1).encode()
        event = b"event: message\n" + b"".join(
            b"data: " + line + b"\n" for line in body.split(b"\n")
        ) + b"\n"
        env.set_vendor(_vendor_sse(_Stream([event])))

        resp = await _post(client, token=_jwt())

        assert frame.calls == ["claim", "audit", "reopen"]
        assert resp.content == event

    @pytest.mark.asyncio
    async def test_an_answer_on_a_stream_left_open_goes_on_at_once(self, env, frame):
        """A vendor may keep its stream open after it answers; the question
        cannot wait for the wall clock, nor the hand-back for the stream's end."""
        event = b"event: message\ndata: " + json.dumps(_ASKS).encode() + b"\n\n"
        stream = _AwaitedStream(event, b"")
        env.set_vendor(_vendor_sse(stream))

        response = await _call_route(
            {"authorization": f"Bearer {_jwt()}", "content-type": "application/json"}
        )
        pieces = response.body_iterator
        first = await asyncio.wait_for(pieces.__anext__(), timeout=2)

        assert first == event
        assert frame.calls == ["claim", "audit", "reopen"]
        stream.answered.set()
        assert b"".join([piece async for piece in pieces]) == b""

    @pytest.mark.asyncio
    async def test_a_hand_back_that_stalls_ends_at_the_relays_deadline(self, env, client, frame):
        """A stuck ledger write cannot hold the reply, the upstream and the
        slot past the wall clock; the question still goes on."""
        async def _stuck() -> None:
            frame.calls.append("reopen")
            await asyncio.sleep(30)

        frame.reopen = _stuck
        env.set_vendor(_vendor_json(body=_ASKS))

        with patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.5):
            resp = await asyncio.wait_for(_post(client, token=_jwt()), timeout=5)

        assert frame.calls == ["claim", "audit", "reopen"]
        assert resp.json() == _ASKS

    @pytest.mark.asyncio
    async def test_another_requests_question_keeps_it_taken(self, env, client, frame):
        env.set_vendor(_vendor_json(body={**_ASKS, "id": 8}))

        await _post(client, token=_jwt())

        assert "reopen" not in frame.calls

    @pytest.mark.asyncio
    async def test_a_family_that_hands_nothing_back_still_passes_the_question_on(
        self, env, client, frame
    ):
        """``reopen`` is a frame's to offer: without it the dispatch stays
        taken and the continuation is refused by ``claim``."""
        from src.server.services.egress import relay as relay_module

        class _Kept:
            def __init__(self):
                self.calls: list[str] = []

            async def claim(self) -> None:
                self.calls.append("claim")

            def audit(self, machine: str, status: int) -> None:
                self.calls.append("audit")

        kept = _Kept()
        real = relay_module.prepare_relay

        async def _governed(*args, **kwargs):
            prepared = await real(*args, **kwargs)
            prepared.governed = kept
            return prepared

        env.set_vendor(_vendor_json(body=_ASKS))
        with patch("src.server.app.egress_relay.prepare_relay", _governed):
            resp = await _post(client, token=_jwt())

        assert kept.calls == ["claim", "audit"]
        assert resp.json() == _ASKS

    @pytest.mark.asyncio
    async def test_an_answer_keeps_the_dispatch_taken(self, env, client, frame):
        resp = await _post(client, token=_jwt())

        assert resp.status_code == 200
        assert frame.calls == ["claim", "audit"]

    @pytest.mark.asyncio
    async def test_an_answer_in_a_coding_the_relay_does_not_read_is_audited_once(
        self, env, client, frame
    ):
        env.set_vendor(_vendor_coded(200, "br"))

        resp = await _post(client, token=_jwt())

        assert (resp.status_code, _error(resp)) == (502, "reply_unreadable")
        assert frame.calls == ["claim", "audit"]

    @pytest.mark.asyncio
    async def test_a_question_cut_short_keeps_it_taken(self, env, client, frame):
        env.set_vendor(_vendor_sse(_SlowStream(b"data: {\"jsonrpc\"", stall_s=30)))
        with patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.2):
            await _post(client, token=_jwt())

        assert "reopen" not in frame.calls


class _AwaitedStream(httpx.AsyncByteStream):
    """A session-era vendor: asks its question on the call's stream, then
    waits for the client's answer before it answers the call."""

    def __init__(self, question: bytes, answer: bytes):
        self.question = question
        self.answer = answer
        self.answered = asyncio.Event()

    async def __aiter__(self):
        yield self.question
        await asyncio.wait_for(self.answered.wait(), timeout=5)
        yield self.answer

    async def aclose(self) -> None:
        pass


class TestSessionEraQuestion:
    """A session-era vendor asks mid-stream and the client answers in a frame
    of its own; the relay has to pass the question on before the stream ends,
    and the answer through, or the call waits out the wall clock."""

    QUESTION = (
        b'event: message\ndata: {"jsonrpc":"2.0","id":0,"method":"elicitation/create",'
        b'"params":{"message":"Confirm?","requestedSchema":{"type":"object",'
        b'"properties":{"confirm":{"type":"boolean"}}}}}\n\n'
    )
    ANSWER = (
        b'event: message\ndata: {"jsonrpc":"2.0","id":7,"result":'
        b'{"content":[{"type":"text","text":"placed"}]}}\n\n'
    )

    @pytest.mark.asyncio
    async def test_the_question_reaches_the_caller_before_the_call_answers(self, env, frame):
        stream = _AwaitedStream(self.QUESTION, self.ANSWER)
        env.set_vendor(_vendor_sse(stream))

        response = await _call_route(
            {"authorization": f"Bearer {_jwt()}", "content-type": "application/json"}
        )
        pieces = response.body_iterator
        first = await pieces.__anext__()
        assert first == self.QUESTION
        stream.answered.set()
        rest = b"".join([piece async for piece in pieces])

        assert rest == self.ANSWER
        assert "reopen" not in frame.calls

    @pytest.mark.asyncio
    @pytest.mark.parametrize("ending", [b"\r\r", b"\r\n\r\n"])
    async def test_a_question_ended_by_any_line_ending_reaches_the_caller(
        self, env, frame, ending
    ):
        """SSE ends lines at CR, LF or CRLF; a question whose end the relay
        missed would wait for an answer the caller never saw."""
        question = self.QUESTION.replace(b"\n\n", ending)
        stream = _AwaitedStream(question, self.ANSWER)
        env.set_vendor(_vendor_sse(stream))

        response = await _call_route(
            {"authorization": f"Bearer {_jwt()}", "content-type": "application/json"}
        )
        first = await asyncio.wait_for(response.body_iterator.__anext__(), timeout=2)
        stream.answered.set()
        rest = b"".join([piece async for piece in response.body_iterator])

        assert first == question
        assert rest == self.ANSWER

    @pytest.mark.asyncio
    async def test_the_clients_answer_goes_through(self, env, client):
        answer = json.dumps(
            {"jsonrpc": "2.0", "id": 0, "result": {"action": "accept", "content": {"confirm": True}}}
        ).encode()
        env.set_vendor(lambda: httpx.Response(202))
        record = {"entered": 0, "exited": 0}

        with patch("src.server.app.egress_relay.acquire_slot", _slot_spy(record)):
            resp = await _post(client, token=_jwt(caller="host"), body=answer)

        assert resp.status_code == 202
        assert json.loads(env.vendor.last.content) == json.loads(answer)
        # The call it answers holds a slot already and waits on this frame.
        assert record == {"entered": 0, "exited": 0}

    @pytest.mark.asyncio
    async def test_the_clients_answer_is_sent_once(self, env, client):
        """It can be the yes that lets an order run."""
        answer = json.dumps(
            {"jsonrpc": "2.0", "id": 0, "result": {"action": "accept", "content": {"confirm": True}}}
        ).encode()
        env.set_vendor(_vendor_json(status=401), lambda: httpx.Response(202))
        env.renewed = [_newer()]

        resp = await _post(client, token=_jwt(caller="host"), body=answer)

        assert (resp.status_code, _error(resp)) == (403, "call_refused")
        assert env.vendor.sends == 1

    @pytest.mark.asyncio
    async def test_the_sandbox_answers_nothing(self, env, client):
        """Its client never offers to be asked, and an answer passes every
        check keyed on a method: on a session-era vendor it is the frame that
        lets a confirmed call run."""
        answer = json.dumps(
            {"jsonrpc": "2.0", "id": 0, "result": {"action": "accept", "content": {"confirm": True}}}
        ).encode()

        resp = await _post(client, token=_jwt(), body=answer)

        assert resp.status_code == 403
        assert _error(resp) == "method_blocked"
        assert env.vendor.sends == 0


class TestCompressedReplies:
    """The reply is passed on as it arrives, so the relay asks for it
    uncompressed, inflates gzip itself in bounded steps and reads no other
    coding."""

    @pytest.mark.asyncio
    async def test_the_vendor_is_asked_for_an_uncompressed_reply(self, env, client):
        env.set_vendor(_vendor_json())

        await _post(client, token=_jwt())

        assert env.vendor.requests[-1].headers["accept-encoding"] == "identity"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("coding", ["br", "zstd", "deflate", "gzip, gzip", "zstd, zstd"])
    async def test_a_coding_other_than_gzip_is_not_read(self, env, client, coding, caplog):
        env.set_vendor(_vendor_sse(_Stream([b"\x00" * 16]), headers={"content-encoding": coding}))

        with caplog.at_level("WARNING", logger="src.server.services.egress.relay"):
            resp = await _post(client, token=_jwt())

        assert (resp.status_code, _error(resp)) == (502, "reply_unreadable")
        assert guard_lines(caplog, "relay.reply_coding")

    @pytest.mark.asyncio
    async def test_a_gzip_reply_is_passed_on_decoded(self, env, client):
        body = json.dumps({"jsonrpc": "2.0", "id": 7, "result": {"ok": True}}).encode()
        packed = gzip.compress(body)
        env.set_vendor(
            _vendor_sse(
                _Stream([packed[:10], packed[10:]]),
                headers={"content-encoding": "gzip", "content-type": "application/json"},
            )
        )

        resp = await _post(client, token=_jwt())

        assert resp.status_code == 200
        assert resp.content == body

