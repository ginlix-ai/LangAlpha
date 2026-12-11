"""The connect's Redis record holds its PKCE verifier and client secret sealed.

They are sealed with pgcrypto under the at-rest key when the connect parks,
and opened when the callback claims the record; a record that will not open
is spent like an expired one.

Every network and database seam is faked: nothing here leaves the process.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from src.server.database import mcp_oauth as mcp_oauth_db
from src.server.services.mcp_oauth import connect
from src.server.services.mcp_oauth.connect import start_connect
from src.server.services.mcp_oauth.redirects import DEFAULT_RETURN_TO
from tests.unit.server.services import mcp_oauth_fakes as fakes
from tests.unit.server.services import test_mcp_oauth_connect as connect_suite
from tests.unit.server.services.test_mcp_oauth_connect import (
    SERVER_NAME,
    SERVER_NAME_Q,
    USER_ID,
    _callback,
    _client_info,
    _query,
    _s256,
)

# The connect flow's seams and the shared SQL recorder, as this module's
# fixtures.
redis = connect_suite.redis
phase1 = connect_suite.phase1
phase2 = connect_suite.phase2
sql_log = fakes.sql_log


def _sealing(monkeypatch) -> SimpleNamespace:
    """A stand-in for pgcrypto: reversible, and never the plain value."""
    env = SimpleNamespace(sealed=[], opened=[], fail_open=False)

    async def _seal(values):
        env.sealed.append(list(values))
        return [f"sealed:{v[::-1]}" for v in values]

    async def _open(values):
        env.opened.append(list(values))
        if env.fail_open:
            raise RuntimeError("wrong key")
        return [v.removeprefix("sealed:")[::-1] for v in values]

    monkeypatch.setattr(connect, "seal_texts", _seal)
    monkeypatch.setattr(connect, "open_texts", _open)
    return env


async def _passthrough(values):
    return list(values)


@pytest.mark.asyncio
class TestSealedConnectState:
    async def test_the_parked_record_holds_neither_secret_in_the_clear(
        self, monkeypatch, redis, phase1
    ):
        sealing = _sealing(monkeypatch)
        phase1.client_info = _client_info(
            client_secret="s3cr3t-value",
            token_endpoint_auth_method="client_secret_post",
        )

        started = await start_connect(USER_ID, SERVER_NAME)

        [[verifier, secret]] = sealing.sealed
        assert secret == "s3cr3t-value"
        raw = b"".join(redis.states().values()).decode()
        assert verifier not in raw
        assert "s3cr3t-value" not in raw
        record = redis.only_record()
        assert record["sealed"] is True
        # The challenge is still the verifier's, not the sealed value's.
        assert _query(started.authorize_url)["code_challenge"] == _s256(verifier)

    async def test_a_public_client_seals_only_its_verifier(
        self, monkeypatch, redis, phase1
    ):
        sealing = _sealing(monkeypatch)

        await start_connect(USER_ID, SERVER_NAME)

        [[_verifier]] = sealing.sealed
        assert redis.only_record()["client_secret"] == ""

    async def test_the_callback_spends_the_opened_values(
        self, monkeypatch, redis, phase1, phase2
    ):
        sealing = _sealing(monkeypatch)
        phase1.client_info = _client_info(
            client_secret="s3cr3t-value",
            token_endpoint_auth_method="client_secret_post",
        )
        started = await start_connect(USER_ID, SERVER_NAME)
        [[verifier, _]] = sealing.sealed

        redirect = await _callback(started, code="auth-code-1")

        assert redirect == f"{DEFAULT_RETURN_TO}?mcp_connected={SERVER_NAME_Q}"
        [exchange] = phase2.requests
        assert exchange["data"]["code_verifier"] == verifier
        assert exchange["data"]["client_secret"] == "s3cr3t-value"
        [upsert] = phase2.upserts
        assert upsert["client_secret"] == "s3cr3t-value"

    async def test_a_record_that_will_not_open_is_spent_like_an_expired_one(
        self, monkeypatch, redis, phase1, phase2
    ):
        sealing = _sealing(monkeypatch)
        started = await start_connect(USER_ID, SERVER_NAME)
        sealing.fail_open = True

        redirect = await _callback(started, code="auth-code-1")

        assert redirect == f"{DEFAULT_RETURN_TO}?mcp_error=invalid_state"
        assert phase2.requests == []
        assert redis.states() == {}

    async def test_a_plain_record_from_an_earlier_build_still_finishes(
        self, monkeypatch, redis, phase1, phase2
    ):
        """A connect started before a deploy is claimed after it."""
        sealing = _sealing(monkeypatch)
        monkeypatch.setattr(connect, "seal_texts", _passthrough)
        started = await start_connect(USER_ID, SERVER_NAME)
        state_key = next(iter(redis.states()))
        record = redis.only_record()
        del record["sealed"]
        redis.store[state_key] = json.dumps(record).encode()

        redirect = await _callback(started, code="auth-code-1")

        assert redirect == f"{DEFAULT_RETURN_TO}?mcp_connected={SERVER_NAME_Q}"
        assert sealing.opened == []
        [exchange] = phase2.requests
        assert exchange["data"]["code_verifier"] == record["code_verifier"]

    async def test_the_sealing_is_pgcrypto_under_the_at_rest_key(self, sql_log):
        await mcp_oauth_db.seal_texts(["verifier", "secret"])
        await mcp_oauth_db.open_texts(["armored"])

        (seal_sql, seal_params), (open_sql, open_params) = sql_log
        # The cipher options are the table's, whatever they are.
        assert seal_sql.count("armor(pgp_sym_encrypt(%s, %s") == 2
        assert seal_params == ("verifier", "at-rest-key", "secret", "at-rest-key")
        assert open_sql.startswith("SELECT pgp_sym_decrypt(dearmor(%s), %s")
        assert open_params == ("armored", "at-rest-key")
