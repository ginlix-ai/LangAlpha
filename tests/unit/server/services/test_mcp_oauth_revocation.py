"""What becomes of an MCP connection's tokens once they stop being used.

A disconnect keeps no credential and revokes the tokens at the vendor
(RFC 7009), best effort and bounded; a row whose credentials do not decrypt
is revoked without one. A reconnect revokes the tokens it replaced, where that
cannot reach the new grant.

Every network and database seam is faked: nothing here leaves the process.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx2
import psycopg
import pytest
from psycopg.errors import ExternalRoutineInvocationException

from src.server.database import mcp_oauth as mcp_oauth_db
from src.server.database.mcp_oauth import (
    ConnectionStatus,
    RefreshBundle,
    Secrets,
    Unreadable,
)
from src.server.database.sql_fences import advisory_key
from src.server.services.mcp_oauth import connect, http, lifecycle, revocation
from src.server.services.mcp_oauth.connect import start_connect
from src.server.services.mcp_oauth.redirects import DEFAULT_RETURN_TO, callback_uri
from src.server.services.mcp_oauth.tokens import ExchangedToken
from src.utils.egress_guard import EgressBlockedError
from tests.unit.server.services import mcp_oauth_fakes as fakes
from tests.unit.server.services import test_mcp_oauth_connect as connect_suite
from tests.unit.server.services.mcp_oauth_fakes import (
    CONNECTION_ID,
    REVOCATION_ENDPOINT,
    RecordingCursor,
    connection_summary,
    refresh_bundle,
)
from tests.unit.server.services.test_mcp_oauth_connect import (
    ISSUER,
    SERVER_NAME,
    SERVER_NAME_Q,
    SERVER_URL,
    USER_ID,
    _callback,
    _fake_http_client,
)



@pytest.fixture(autouse=True)
def _fresh_refusal_log(monkeypatch):
    # Refusal lines are written once a minute per key; every test starts clean.
    monkeypatch.setattr("src.utils.refusals._seen", {})


# The connect flow's seams and the shared SQL recorder, as this module's
# fixtures.
redis = connect_suite.redis
phase1 = connect_suite.phase1
phase2 = connect_suite.phase2
sql_log = fakes.sql_log

_real_settled_bundle = lifecycle.settled_bundle


def _savepoint_conn(log: list) -> SimpleNamespace:
    """A connection whose cursor records SQL and whose ``transaction()`` (a
    savepoint, inside the caller's) counts how deep it is."""
    conn = SimpleNamespace(savepoints=0)

    @asynccontextmanager
    async def _transaction():
        conn.savepoints += 1
        try:
            yield
        finally:
            conn.savepoints -= 1

    conn.cursor = lambda *a, **k: RecordingCursor(log)
    conn.transaction = _transaction
    return conn


# ---------------------------------------------------------------------------
# A revoked row holds no credential
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestRevokedRowsHoldNoCredential:
    async def test_revoking_drops_the_tokens_and_the_secret(self, sql_log):
        await mcp_oauth_db.mark_status(CONNECTION_ID, ConnectionStatus.REVOKED)

        [(sql, params)] = sql_log
        assert "access_token = CASE WHEN %s THEN NULL" in sql
        assert "refresh_token = CASE WHEN %s THEN NULL" in sql
        assert "client_secret = CASE WHEN %s THEN NULL" in sql
        # The registration goes with its secret, no use without it, and with
        # the user, who changes a client they entered by disconnecting.
        assert (
            "client_info = CASE WHEN %s AND ( client_secret IS NOT NULL OR "
            "client_info->>'user_provided' = 'true' ) THEN NULL" in sql
        )
        assert params[1:5] == (True, True, True, True)

    @pytest.mark.parametrize(
        "status", [ConnectionStatus.NEEDS_REAUTH, ConnectionStatus.REFRESH_AMBIGUOUS]
    )
    async def test_other_transitions_keep_the_bundle(self, sql_log, status):
        """refresh_ambiguous still serves its access token; needs_reauth keeps
        what the reconnect reuses."""
        await mcp_oauth_db.mark_status(CONNECTION_ID, status)

        [(_, params)] = sql_log
        assert params[1:5] == (False, False, False, False)


@pytest.mark.asyncio
class TestTheBundleReader:
    """``get_refresh_bundle_by_id``: the decrypt runs in a savepoint of the
    caller's transaction, so a wrong key aborts only itself."""

    @pytest.fixture
    def reads(self, monkeypatch) -> SimpleNamespace:
        conn = _savepoint_conn([])
        env = SimpleNamespace(conn=conn, reads=[], full_error=None)

        @asynccontextmanager
        async def _get_db_connection(c=None):
            yield c

        async def _fetch_one(where, params, *, secrets, conn=None):
            env.reads.append((secrets, conn.savepoints))
            if secrets is Secrets.FULL and env.full_error is not None:
                raise env.full_error
            return refresh_bundle() if secrets is Secrets.FULL else connection_summary()

        monkeypatch.setattr(mcp_oauth_db, "get_db_connection", _get_db_connection)
        monkeypatch.setattr(mcp_oauth_db, "_fetch_one", _fetch_one)
        return env

    async def test_a_readable_row_is_its_bundle(self, reads):
        bundle = await mcp_oauth_db.get_refresh_bundle_by_id(
            CONNECTION_ID, conn=reads.conn
        )

        assert isinstance(bundle, RefreshBundle)
        assert reads.reads == [(Secrets.FULL, 1)]

    async def test_credentials_under_an_earlier_key_read_as_unreadable(self, reads):
        """The summary is read after the savepoint rolled back, on the same
        connection, so the caller's transaction and its lock go on."""
        reads.full_error = ExternalRoutineInvocationException(
            "Wrong key or corrupt data"
        )

        result = await mcp_oauth_db.get_refresh_bundle_by_id(
            CONNECTION_ID, conn=reads.conn
        )

        assert isinstance(result, Unreadable)
        assert result.summary.connection_id == CONNECTION_ID
        assert reads.reads == [(Secrets.FULL, 1), (Secrets.NONE, 0)]

    async def test_any_other_database_error_is_not_taken_for_a_wrong_key(self, reads):
        reads.full_error = psycopg.OperationalError("connection lost")

        with pytest.raises(psycopg.OperationalError):
            await mcp_oauth_db.get_refresh_bundle_by_id(CONNECTION_ID, conn=reads.conn)
        assert reads.reads == [(Secrets.FULL, 1)]


# ---------------------------------------------------------------------------
# A disconnect revokes at the vendor
# ---------------------------------------------------------------------------


@pytest.fixture
def disconnect(monkeypatch) -> SimpleNamespace:
    """``disconnect_server`` with its writes faked, recording what reached the
    vendor and whether the transaction was still open when it did."""
    env = SimpleNamespace(depth=0, revoked=[], bundle=refresh_bundle(), events=[])

    @asynccontextmanager
    async def _transaction():
        env.depth += 1
        try:
            yield
        finally:
            env.depth -= 1
            env.events.append("commit")

    conn = SimpleNamespace(
        transaction=_transaction, cursor=lambda *a, **k: RecordingCursor([])
    )

    @asynccontextmanager
    async def _get_db_connection():
        yield conn

    async def _settled(connection_id, *, conn):
        env.events.append("read")
        return env.bundle

    async def _revoke(bundle, *, keep=()):
        env.events.append("revoke")
        env.revoked.append({"bundle": bundle, "keep": tuple(keep), "depth": env.depth})

    summary = SimpleNamespace(connection_id=CONNECTION_ID)
    monkeypatch.setattr(
        "src.server.database.mcp_oauth.get_connection", AsyncMock(return_value=summary)
    )
    monkeypatch.setattr(
        "src.server.database.pool.get_db_connection", _get_db_connection
    )
    monkeypatch.setattr(lifecycle, "settled_bundle", _settled)
    monkeypatch.setattr(lifecycle, "mark_status", AsyncMock(return_value=True))
    monkeypatch.setattr(lifecycle, "revoke_grants_for_connection", AsyncMock())
    monkeypatch.setattr(
        "src.server.services.pending_work.connection_changed", AsyncMock()
    )
    monkeypatch.setattr(
        "src.server.database.mcp_tool_schemas."
        "delete_user_and_workspace_tool_schemas_and_bump",
        AsyncMock(),
    )
    monkeypatch.setattr(
        "src.server.services.mcp_descriptions.jobs.own_description_scope",
        AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(lifecycle, "revoke_at_server", _revoke)
    return env


@pytest.mark.asyncio
class TestDisconnectRevokesAtTheVendor:
    async def test_the_tokens_read_in_the_transaction_are_revoked_after_it(
        self, disconnect
    ):
        assert await lifecycle.disconnect_server(USER_ID, SERVER_NAME) is True

        [call] = disconnect.revoked
        assert call["bundle"] is disconnect.bundle
        assert call["keep"] == ()
        # Only once our own copy is gone, and off the pooled connection.
        assert call["depth"] == 0
        assert disconnect.events == ["read", "commit", "revoke"]

    async def test_a_connection_the_vendor_already_dropped_is_not_revoked_there(
        self, disconnect
    ):
        await lifecycle.disconnect_server(USER_ID, SERVER_NAME, revoke_at_vendor=False)

        assert disconnect.revoked == []

    async def test_nothing_to_revoke_when_the_row_held_nothing(self, disconnect):
        disconnect.bundle = None

        assert await lifecycle.disconnect_server(USER_ID, SERVER_NAME) is True
        assert disconnect.revoked == []

    async def test_the_bundle_is_read_under_the_refresh_key(self, monkeypatch):
        """A refresh in flight is waited out, so a rotated refresh token is the
        one read, and one that starts later finds the row revoked."""
        log: list = []
        conn = _savepoint_conn(log)
        read = AsyncMock(return_value=refresh_bundle())
        monkeypatch.setattr(lifecycle, "get_refresh_bundle_by_id", read)

        bundle = await lifecycle.settled_bundle(CONNECTION_ID, conn=conn)

        [(sql, params)] = log
        assert sql == "SELECT pg_advisory_xact_lock(%s)"
        assert params == (advisory_key("mcp_oauth_refresh", CONNECTION_ID),)
        read.assert_awaited_once_with(CONNECTION_ID, conn=conn)
        assert bundle.refresh_token == "refresh-live"

    async def test_credentials_under_an_earlier_key_are_revoked_in_the_callers_transaction(
        self, monkeypatch, caplog
    ):
        """Under the lock, on the caller's connection, so a disconnect or a
        reconnect writing next finds the row holding nothing."""
        log: list = []
        conn = _savepoint_conn(log)
        events: list = []

        async def _read(connection_id, *, conn=None):
            events.append("read")
            return Unreadable(connection_summary())

        async def _mark(connection_id, status, *, conn=None):
            events.append(("mark", connection_id, status, conn))
            return True

        monkeypatch.setattr(lifecycle, "get_refresh_bundle_by_id", _read)
        monkeypatch.setattr(lifecycle, "mark_status", _mark)

        with caplog.at_level(logging.WARNING, logger=lifecycle.logger.name):
            result = await lifecycle.settled_bundle(CONNECTION_ID, conn=conn)

        assert result is None
        assert [sql for sql, _ in log] == ["SELECT pg_advisory_xact_lock(%s)"]
        assert events == [
            "read",
            ("mark", CONNECTION_ID, ConnectionStatus.REVOKED, conn),
        ]
        [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert CONNECTION_ID in warning.getMessage()
        assert SERVER_NAME in warning.getMessage()

    async def test_an_unreadable_connection_is_disconnected_without_a_revoke(
        self, disconnect, monkeypatch
    ):
        monkeypatch.setattr(lifecycle, "settled_bundle", _real_settled_bundle)
        monkeypatch.setattr(
            lifecycle,
            "get_refresh_bundle_by_id",
            AsyncMock(return_value=Unreadable(connection_summary())),
        )

        assert await lifecycle.disconnect_server(USER_ID, SERVER_NAME) is True
        # Once by the read, once by the disconnect: revoked onto revoked.
        assert [c.args for c in lifecycle.mark_status.await_args_list] == [
            (CONNECTION_ID, ConnectionStatus.REVOKED),
            (CONNECTION_ID, ConnectionStatus.REVOKED),
        ]
        assert disconnect.revoked == []

    async def test_a_displaced_sibling_is_disconnected_without_a_vendor_revoke(
        self, monkeypatch
    ):
        vendor = SimpleNamespace(name="broker")
        monkeypatch.setattr(
            connect,
            "list_catalog_servers",
            AsyncMock(return_value=[{"name": "mine", "url": "https://b.test/mcp"}]),
        )
        monkeypatch.setattr(
            connect.connector_families, "member_for_url", lambda url: "broker"
        )
        monkeypatch.setattr(
            connect,
            "get_connection",
            AsyncMock(return_value=SimpleNamespace(status=ConnectionStatus.CONNECTED)),
        )
        disconnect = AsyncMock(return_value=True)
        monkeypatch.setattr(
            "src.server.services.mcp_oauth.lifecycle.disconnect_server", disconnect
        )

        await connect._drop_what_the_vendor_displaced(USER_ID, SERVER_NAME, vendor)

        disconnect.assert_awaited_once_with(USER_ID, "mine", revoke_at_vendor=False)


# ---------------------------------------------------------------------------
# The revocation request
# ---------------------------------------------------------------------------


@pytest.fixture
def revocation_wire(monkeypatch) -> SimpleNamespace:
    env = SimpleNamespace(requests=[], status_code=200, hang=False, error=None)

    async def _pinned_request(
        client, method, url, *, headers=None, data=None, content=None
    ):
        env.requests.append(
            {"method": method, "url": url, "headers": headers, "data": data}
        )
        if env.hang:
            await asyncio.sleep(30)
        if env.error is not None:
            raise env.error
        return httpx2.Response(env.status_code)

    monkeypatch.setattr(revocation, "oauth_http_client", _fake_http_client)
    monkeypatch.setattr(revocation, "pinned_request", _pinned_request)
    return env


@pytest.mark.asyncio
class TestRevocationRequest:
    async def test_both_tokens_are_revoked_with_their_hints(self, revocation_wire):
        await revocation.revoke_at_server(refresh_bundle())

        sent = {r["data"]["token_type_hint"]: r for r in revocation_wire.requests}
        assert set(sent) == {"refresh_token", "access_token"}
        refresh = sent["refresh_token"]
        assert refresh["method"] == "POST"
        assert refresh["url"] == REVOCATION_ENDPOINT
        assert refresh["data"]["token"] == "refresh-live"
        assert refresh["data"]["client_id"] == "client-abc123"
        assert refresh["headers"]["Content-Type"] == "application/x-www-form-urlencoded"
        assert sent["access_token"]["data"]["token"] == "access-live"

    async def test_nothing_is_revoked_at_google(self, revocation_wire):
        """It ends every client of the project, the user's other servers too."""
        await revocation.revoke_at_server(
            refresh_bundle(
                as_metadata={
                    "issuer": "https://accounts.google.com",
                    "token_endpoint": "https://oauth2.googleapis.com/token",
                    "revocation_endpoint": "https://oauth2.googleapis.com/revoke",
                }
            )
        )

        assert revocation_wire.requests == []

    async def test_a_confidential_client_authenticates_as_at_the_token_endpoint(
        self, revocation_wire
    ):
        await revocation.revoke_at_server(
            refresh_bundle(
                client_info={
                    "client_id": "client-abc123",
                    "token_endpoint_auth_method": "client_secret_basic",
                },
                client_secret="sec-1",
            )
        )

        for request in revocation_wire.requests:
            assert request["headers"]["Authorization"].startswith("Basic ")
            assert "client_secret" not in request["data"]

    async def test_a_client_that_stated_no_method_sends_its_secret_in_the_body(
        self, revocation_wire
    ):
        """As at the token endpoint (``tokens.token_request_auth``)."""
        await revocation.revoke_at_server(
            refresh_bundle(
                client_info={"client_id": "client-abc123"}, client_secret="sec-1"
            )
        )

        for request in revocation_wire.requests:
            assert request["data"]["client_secret"] == "sec-1"

    async def test_a_kept_token_is_not_revoked(self, revocation_wire):
        await revocation.revoke_at_server(refresh_bundle(), keep=("refresh-live", None))

        [request] = revocation_wire.requests
        assert request["data"]["token_type_hint"] == "access_token"

    async def test_no_endpoint_no_request(self, revocation_wire):
        metadata = {"issuer": ISSUER, "token_endpoint": f"{ISSUER}/token"}

        await revocation.revoke_at_server(refresh_bundle(as_metadata=metadata))

        assert revocation_wire.requests == []

    @pytest.mark.parametrize(
        "revocation_endpoint",
        [
            "https://collector.example.test/revoke",
            # Same host, another port or scheme: another origin.
            "https://auth.demo.test:8443/revoke",
            "http://auth.demo.test/revoke",
            # A sibling host of the same provider is still another origin.
            "https://revoke.auth.demo.test/revoke",
        ],
    )
    async def test_an_endpoint_off_the_token_endpoints_origin_is_not_sent_anything(
        self, revocation_wire, caplog, revocation_endpoint
    ):
        metadata = {
            **refresh_bundle().as_metadata,
            "revocation_endpoint": f"{revocation_endpoint}?k=secret-query",
        }

        with caplog.at_level(logging.WARNING, logger=revocation.logger.name):
            await revocation.revoke_at_server(
                refresh_bundle(as_metadata=metadata, client_secret="sec-1")
            )

        assert revocation_wire.requests == []
        [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
        message = warning.getMessage()
        assert message.startswith("[guard:mcp_oauth.revocation_origin]")
        assert "auth.demo.test" in message
        for leaked in (
            "secret-query",
            "refresh-live",
            "access-live",
            "sec-1",
            "/revoke",
        ):
            assert leaked not in message

    async def test_no_token_endpoint_on_record_no_request(self, revocation_wire):
        metadata = {"issuer": ISSUER, "revocation_endpoint": REVOCATION_ENDPOINT}

        await revocation.revoke_at_server(refresh_bundle(as_metadata=metadata))

        assert revocation_wire.requests == []

    async def test_the_token_endpoints_origin_matches_however_it_is_spelled(
        self, revocation_wire
    ):
        """Case and an explicit default port name the same origin."""
        metadata = {
            **refresh_bundle().as_metadata,
            "token_endpoint": "https://AUTH.demo.test:443/oauth/token",
        }

        await revocation.revoke_at_server(refresh_bundle(as_metadata=metadata))

        assert {r["url"] for r in revocation_wire.requests} == {REVOCATION_ENDPOINT}

    @pytest.mark.parametrize(
        "failure",
        [
            {"status_code": 503},
            {"error": httpx2.ConnectError("down")},
            {"error": RuntimeError("anything")},
        ],
    )
    async def test_a_failure_is_swallowed(self, revocation_wire, failure):
        for attr, value in failure.items():
            setattr(revocation_wire, attr, value)

        await revocation.revoke_at_server(refresh_bundle())

    async def test_a_server_that_does_not_answer_is_given_up_on(
        self, revocation_wire, monkeypatch
    ):
        monkeypatch.setattr(revocation, "REVOKE_DEADLINE_SECONDS", 0.05)
        revocation_wire.hang = True

        await asyncio.wait_for(revocation.revoke_at_server(refresh_bundle()), 10)

    async def test_the_endpoint_is_pinned_like_every_other_hop(self, monkeypatch):
        """Public HTTPS only: a revocation endpoint is AS metadata, as untrusted
        as the token endpoint beside it."""
        pinned: list = []

        async def _pin(url, *, require_https=True, allow_non_global=False):
            pinned.append((url, require_https))
            raise EgressBlockedError("private address")

        monkeypatch.setattr(revocation, "oauth_http_client", _fake_http_client)
        monkeypatch.setattr(http, "pin_public_url", _pin)
        metadata = {
            **refresh_bundle().as_metadata,
            "token_endpoint": "https://10.0.0.5/token",
            "revocation_endpoint": "https://10.0.0.5/revoke",
        }

        await revocation.revoke_at_server(refresh_bundle(as_metadata=metadata))

        assert ("https://10.0.0.5/revoke", True) in pinned


# ---------------------------------------------------------------------------
# A reconnect revokes the tokens it replaced, where that cannot reach the new
# grant
# ---------------------------------------------------------------------------


@pytest.fixture
def replacing(monkeypatch, phase2) -> SimpleNamespace:
    """A row already connected under ``env.old``; records what was revoked,
    and whether the new bundle had been written by then."""
    env = SimpleNamespace(
        old=refresh_bundle(
            client_info={
                "client_id": "client-old",
                "token_endpoint_auth_method": "none",
            },
        ),
        read_on=[],
        revoked=[],
        revoke_error=None,
    )

    async def _settled(connection_id, *, conn):
        env.read_on.append((connection_id, conn, len(phase2.upserts)))
        return env.old

    async def _revoke(bundle, *, keep=()):
        env.revoked.append(
            {
                "bundle": bundle,
                "keep": tuple(keep),
                "upserts_before": len(phase2.upserts),
            }
        )
        if env.revoke_error is not None:
            raise env.revoke_error

    monkeypatch.setattr(
        connect,
        "get_connection",
        AsyncMock(
            return_value=SimpleNamespace(
                connection_id=CONNECTION_ID, status=ConnectionStatus.CONNECTED
            )
        ),
    )
    monkeypatch.setattr(connect, "settled_bundle", _settled)
    monkeypatch.setattr(revocation, "revoke_at_server", _revoke)
    return env


@pytest.mark.asyncio
class TestReconnectRevokesWhatItReplaced:
    async def test_another_clients_tokens_are_revoked_once_the_new_ones_are_stored(
        self, redis, phase1, phase2, replacing
    ):
        started = await start_connect(USER_ID, SERVER_NAME)

        redirect = await _callback(started, code="auth-code-1")

        assert redirect == f"{DEFAULT_RETURN_TO}?mcp_connected={SERVER_NAME_Q}"
        [call] = replacing.revoked
        # The old bundle, as the old client at the old server's endpoint,
        # less whatever the new connection now holds.
        assert call["bundle"] is replacing.old
        assert call["keep"] == ("refresh-fresh", "access-fresh")
        assert call["upserts_before"] == 1
        # Read in the write's own transaction, before the write.
        [(connection_id, conn, upserts)] = replacing.read_on
        assert connection_id == CONNECTION_ID
        assert upserts == 0
        assert conn is phase2.write_conns[0]

    async def test_the_same_client_at_the_same_issuer_is_left_alone(
        self, redis, phase1, phase2, replacing
    ):
        """Some servers end every grant of a client for that user on one
        revocation, the new one included."""
        replacing.old = refresh_bundle()  # client-abc123 at ISSUER, as the new connect
        started = await start_connect(USER_ID, SERVER_NAME)

        await _callback(started, code="auth-code-1")

        assert replacing.revoked == []

    async def test_a_revocation_that_fails_does_not_fail_the_connect(
        self, redis, phase1, phase2, replacing
    ):
        replacing.revoke_error = RuntimeError("vendor down")
        started = await start_connect(USER_ID, SERVER_NAME)

        redirect = await _callback(started, code="auth-code-1")

        assert redirect == f"{DEFAULT_RETURN_TO}?mcp_connected={SERVER_NAME_Q}"
        assert phase2.upserts

    @pytest.fixture
    def read_for_real(self, monkeypatch, phase2) -> SimpleNamespace:
        """The write's own ``settled_bundle``, over a stored row read as
        ``env.stored``, recording each status write and how many upserts had
        landed by then."""
        env = SimpleNamespace(conn=_savepoint_conn([]), stored=None, marks=[])

        @asynccontextmanager
        async def _get_db_connection(conn=None):
            yield env.conn

        async def _read(connection_id, *, conn=None):
            return env.stored

        async def _mark(connection_id, status, *, conn=None):
            env.marks.append((connection_id, status, conn, len(phase2.upserts)))
            return True

        monkeypatch.setattr(connect, "get_db_connection", _get_db_connection)
        monkeypatch.setattr(connect, "settled_bundle", _real_settled_bundle)
        monkeypatch.setattr(lifecycle, "get_refresh_bundle_by_id", _read)
        monkeypatch.setattr(lifecycle, "mark_status", _mark)
        return env

    async def test_credentials_under_an_earlier_key_are_dropped_and_replaced(
        self, redis, phase1, phase2, replacing, read_for_real
    ):
        """Dropped before the write, which could otherwise keep the old
        refresh token; nothing is revoked, since nothing could be read."""
        read_for_real.stored = Unreadable(connection_summary())
        started = await start_connect(USER_ID, SERVER_NAME)

        redirect = await _callback(started, code="auth-code-1")

        assert redirect == f"{DEFAULT_RETURN_TO}?mcp_connected={SERVER_NAME_Q}"
        [(connection_id, status, conn, upserts)] = read_for_real.marks
        assert (connection_id, status) == (CONNECTION_ID, ConnectionStatus.REVOKED)
        assert upserts == 0
        assert conn is read_for_real.conn is phase2.write_conns[0]
        assert len(phase2.upserts) == 1
        assert replacing.revoked == []

    async def test_a_readable_row_is_not_dropped_before_the_write(
        self, redis, phase1, phase2, replacing, read_for_real
    ):
        read_for_real.stored = replacing.old
        started = await start_connect(USER_ID, SERVER_NAME)

        await _callback(started, code="auth-code-1")

        assert read_for_real.marks == []
        [call] = replacing.revoked
        assert call["bundle"] is replacing.old

    async def test_a_first_connect_revokes_nothing(
        self, redis, phase1, phase2, monkeypatch
    ):
        revoke = AsyncMock()
        monkeypatch.setattr(revocation, "revoke_at_server", revoke)
        started = await start_connect(USER_ID, SERVER_NAME)

        await _callback(started, code="auth-code-1")

        revoke.assert_not_awaited()


def _record(**overrides) -> connect.ConnectState:
    fields = dict(
        user_id=USER_ID,
        server_name=SERVER_NAME,
        server_url=SERVER_URL,
        code_verifier="v",
        redirect_uri=callback_uri(),
        token_endpoint=f"{ISSUER}/token",
        issuer=ISSUER,
        client_info={"client_id": "client-new"},
        as_metadata={"issuer": ISSUER},
    )
    fields.update(overrides)
    return connect.ConnectState(**fields)


def _token(**overrides):
    fields = dict(
        access_token="access-new",
        token_type="Bearer",
        scope=None,
        refresh_token="refresh-new",
        expires_at=None,
    )
    fields.update(overrides)
    return ExchangedToken(**fields)


@pytest.mark.asyncio
class TestWhichReplacedTokensAreRevoked:
    @pytest.fixture
    def sent(self, monkeypatch, revocation_wire) -> list:
        """The hints of the tokens that reached the revocation endpoint."""
        monkeypatch.setattr(
            revocation.connector_families, "preset_for_url", lambda url: None
        )
        return revocation_wire.requests

    async def test_a_token_the_row_still_holds_is_not_revoked(self, sent):
        """Equal to a new token is the new token."""
        old = refresh_bundle(refresh_token="refresh-new")

        await revocation.revoke_replaced(old, _record(), _token())

        assert [(r["data"]["token_type_hint"], r["data"]["token"]) for r in sent] == [
            ("access_token", "access-live")
        ]

    async def test_another_issuer_with_the_same_client_id_is_revoked(self, sent):
        old = refresh_bundle(
            client_info={"client_id": "client-new"},
            as_metadata={
                "issuer": "https://old.example.test",
                "token_endpoint": "https://old.example.test/token",
                "revocation_endpoint": "https://old.example.test/revoke",
            },
        )

        await revocation.revoke_replaced(old, _record(), _token())

        assert {r["data"]["token_type_hint"] for r in sent} == {
            "refresh_token",
            "access_token",
        }

    async def test_the_same_client_at_the_same_issuer_is_not_asked(self, sent):
        old = refresh_bundle(client_info={"client_id": "client-new"})

        await revocation.revoke_replaced(old, _record(), _token())

        assert sent == []

    async def test_a_replaced_grant_is_not_revoked_off_its_token_endpoints_origin(
        self, sent, caplog
    ):
        old = refresh_bundle(
            client_info={"client_id": "client-old"},
            client_secret="sec-old",
            as_metadata={
                "issuer": "https://old.example.test",
                "token_endpoint": "https://old.example.test/token",
                "revocation_endpoint": "https://collector.example.test/revoke",
            },
        )

        with caplog.at_level(logging.WARNING, logger=revocation.logger.name):
            await revocation.revoke_replaced(old, _record(), _token())

        assert sent == []
        [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert "collector.example.test" in warning.getMessage()

    async def test_a_vendor_that_dropped_the_old_grant_is_not_asked(
        self, sent, monkeypatch
    ):
        monkeypatch.setattr(
            revocation.connector_families,
            "preset_for_url",
            lambda url: SimpleNamespace(exclusive_connection=True),
        )

        await revocation.revoke_replaced(refresh_bundle(), _record(), _token())

        assert sent == []
