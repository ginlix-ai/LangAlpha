"""A helper's signed failure report, the owner's diagnostics, and keep-awake.

The report's signature, by the tunnel's own key, is its only credential, so
every way a report can be forged or replayed is refused here. The owner's
asks are written to the tunnel's row, which kicks the gateway; these tests
stop at that write.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from httpx import ASGITransport, AsyncClient

from src.server.models.computer_ssh import ComputerLimits
from src.server.services import computer_limits
from tests.conftest import create_test_app

TUNNEL = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
COMPUTER_ID = "11111111-1111-4111-8111-111111111111"
USER = "test-user-123"
CONTRACT = Path(__file__).resolve().parents[4] / "helper" / "contract"
# The contract's example body, as the helper sends it.
BODY = (CONTRACT / "report").read_text().split("\n\n")[-1].strip().encode()


def _public_line(key) -> str:
    return key.public_key().public_bytes(
        serialization.Encoding.OpenSSH, serialization.PublicFormat.OpenSSH
    ).decode()


TUNNEL_KEY = Ed25519PrivateKey.generate()


def _signed(body: bytes, *, ts: int | None = None, key=TUNNEL_KEY, newline=False):
    ts = int(time.time()) if ts is None else ts
    text = f"{TUNNEL}\n{ts}\n{hashlib.sha256(body).hexdigest()}" + ("\n" if newline else "")
    return {
        "X-Helper-Timestamp": str(ts),
        "X-Helper-Signature": base64.b64encode(key.sign(text.encode())).decode(),
    }


@pytest_asyncio.fixture
async def client():
    from src.server.app.computers import router as computers_router
    from src.server.app.computers_ssh_health import router

    from src.server.app.finder import router as finder_router

    app = create_test_app(router, computers_router, finder_router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


@pytest.fixture
def db():
    """The tunnel's row as the routes read it, and their writes."""
    from src.server.app import computers_ssh_health as module

    row = {"tunnel_id": TUNNEL, "public_key": _public_line(TUNNEL_KEY), "state": "down"}

    async def public_key(tunnel_id):
        return row["public_key"] if row.get("tunnel_id") else None

    async def computer_tunnel(computer_id, tunnel_id):
        return not row.get("live"), (row if row.get("tunnel_id") else None)

    with (
        patch.object(module.health_db, "tunnel_public_key", public_key),
        patch.object(module.tunnels_db, "computer_tunnel", computer_tunnel),
        patch.object(
            module.health_db, "record_report", AsyncMock(return_value="user-1")
        ) as record,
        patch.object(module, "publish_user_event", AsyncMock()) as told,
        patch.object(module.health_db, "ask_diagnostics", AsyncMock(return_value=True)) as ask,
        patch.object(module.health_db, "get_diagnostics", AsyncMock(return_value=None)),
        patch.object(module.health_db, "set_keep_awake", AsyncMock(return_value=True)) as keep,
        patch.object(module, "throttle", AsyncMock(return_value=True)) as throttle,
    ):
        yield {
            "row": row,
            "record": record,
            "told": told,
            "ask": ask,
            "keep": keep,
            "throttle": throttle,
            "module": module,
        }


def _report(client, body=BODY, headers=None, tunnel=TUNNEL):
    return client.post(
        f"/api/v1/computers/ssh/tunnels/{tunnel}/report",
        content=body,
        headers=headers if headers is not None else _signed(body),
    )


class TestTheReport:
    @pytest.mark.asyncio
    async def test_a_report_signed_by_the_tunnels_key_is_kept(self, client, db):
        resp = await _report(client)

        assert resp.status_code == 204
        ((tunnel, report), _) = db["record"].await_args
        assert tunnel == TUNNEL
        assert report == json.loads(BODY)
        # A machine already stopped makes no status event: its owner's feed
        # is told, so an open view of it reads the report now.
        db["told"].assert_awaited_once_with("user-1", {"type": "computer_health"})

    @pytest.mark.asyncio
    async def test_a_signature_over_the_lines_with_a_final_newline_is_refused(
        self, client, db
    ):
        """The contract's form is exact, so both sides sign one text."""
        resp = await _report(client, headers=_signed(BODY, newline=True))

        assert resp.status_code == 401
        db["record"].assert_not_awaited()

    @pytest.mark.asyncio
    async def test_another_keys_signature_is_refused(self, client, db):
        resp = await _report(client, headers=_signed(BODY, key=Ed25519PrivateKey.generate()))

        assert resp.status_code == 401
        db["record"].assert_not_awaited()
        # A forged report never spends the tunnel's one report a minute.
        db["throttle"].assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_body_changed_after_signing_is_refused(self, client, db):
        resp = await _report(client, body=BODY + b" ", headers=_signed(BODY))

        assert resp.status_code == 401

    @pytest.mark.asyncio
    @pytest.mark.parametrize("signature", ["", "not base64!", base64.b64encode(b"x" * 64).decode()])
    async def test_a_missing_or_malformed_signature_is_refused(self, client, db, signature):
        headers = {**_signed(BODY), "X-Helper-Signature": signature}

        assert (await _report(client, headers=headers)).status_code == 401

    @pytest.mark.asyncio
    async def test_a_tunnel_there_is_not_is_refused_alike(self, client, db):
        db["row"]["tunnel_id"] = None

        assert (await _report(client)).status_code == 401
        assert (await _report(client, tunnel="not-a-tunnel")).status_code == 401

    @pytest.mark.asyncio
    async def test_a_tunnel_removed_as_its_report_lands_is_refused_not_throttled(
        self, client, db
    ):
        db["record"].return_value = None

        assert (await _report(client)).status_code == 401
        db["told"].assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("skew", [-301, 301])
    async def test_a_timestamp_more_than_five_minutes_off_is_refused(
        self, client, db, skew, monkeypatch
    ):
        # The server's clock held still: 301 s ahead is within the 5 minutes a
        # second later.
        now = int(time.time())
        monkeypatch.setattr(
            "src.server.app.computers_ssh_health.time", SimpleNamespace(time=lambda: now)
        )
        resp = await _report(client, headers=_signed(BODY, ts=now + skew))

        assert resp.status_code == 400

    @pytest.mark.asyncio
    @pytest.mark.parametrize("timestamp", ["", "12a", "1" * 400])
    async def test_a_timestamp_that_is_not_unix_seconds_is_a_400(self, client, db, timestamp):
        headers = {**_signed(BODY), "X-Helper-Timestamp": timestamp}

        assert (await _report(client, headers=headers)).status_code == 400

    @pytest.mark.asyncio
    async def test_a_body_past_16_kib_is_refused(self, client, db):
        body = b"{}" + b" " * (16 * 1024)

        assert (await _report(client, body=body, headers=_signed(body))).status_code == 413

    @pytest.mark.asyncio
    async def test_a_body_that_never_finishes_is_cut_off(self, client, db):
        """The body comes before the signature is checked, so a caller past
        the cheap checks cannot hold the request open by stalling it."""

        async def stalled():
            yield b"{"
            await asyncio.Event().wait()

        with patch.object(db["module"], "_REPORT_BODY_TIMEOUT_S", 0.05):
            resp = await _report(client, body=stalled(), headers=_signed(BODY))

        assert resp.status_code == 408
        db["record"].assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("body", [b"[]", b"not json", b'{"checks": [{"name": 1}]}'])
    async def test_a_body_that_is_not_a_report_is_refused(self, client, db, body):
        assert (await _report(client, body=body, headers=_signed(body))).status_code == 400
        db["record"].assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_second_report_within_a_minute_is_refused_before_it_is_kept(
        self, client, db
    ):
        db["throttle"].return_value = False

        resp = await _report(client)

        assert resp.status_code == 429
        assert resp.headers["retry-after"] == "60"
        db["throttle"].assert_awaited_once_with(f"ssh_tunnel_report:{TUNNEL}", 1, 60)
        db["record"].assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_p384_tunnel_keys_report_is_kept(self, client, db):
        """A helper paired now has a P-384 key, and signs as SSH encodes it."""
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.asymmetric import ec
        from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature

        key = ec.generate_private_key(ec.SECP384R1())
        db["row"]["public_key"] = _public_line(key)
        ts = int(time.time())
        text = f"{TUNNEL}\n{ts}\n{hashlib.sha256(BODY).hexdigest()}".encode()
        r, s = decode_dss_signature(key.sign(text, ec.ECDSA(hashes.SHA384())))
        blob = b"".join(
            len(v).to_bytes(4, "big") + v
            for v in (n.to_bytes(n.bit_length() // 8 + 1, "big") for n in (r, s))
        )
        headers = {
            "X-Helper-Timestamp": str(ts),
            "X-Helper-Signature": base64.b64encode(blob).decode(),
        }

        assert (await _report(client, headers=headers)).status_code == 204

    @pytest.mark.asyncio
    async def test_a_key_of_another_type_is_refused(self, client, db):
        from cryptography.hazmat.primitives.asymmetric import rsa

        db["row"]["public_key"] = _public_line(rsa.generate_private_key(65537, 2048))

        assert (await _report(client)).status_code == 401


def test_the_helpers_own_p384_signature_verifies():
    """A signature the helper made with a P-384 tunnel key, as ``report.rs``
    sends it, over the contract's three lines for ``{"version":"0.2.0"}``."""
    from src.server.services.ssh_tunnel_report import signed_text, verifies

    key = (
        "ecdsa-sha2-nistp384 AAAAE2VjZHNhLXNoYTItbmlzdHAzODQAAAAIbmlzdHAzODQAAABhBJQdh8jA4eSzWmmd3VfZ1kKeJpk2MwAMT1ijNriU8kLtKY7/MItodIj631i4yuwvKsytIpfNkb5w5i2SQW776yYWfzeSKcx3Duik6xEIV7cIXTsbI6xUHbPG0a3EVYdKig=="
    )
    signature = base64.b64decode(
        "AAAAMQCoeyFnF7lWnHV3hnsQMdzlrBI8K/7qly/O3YoobYmnJVDRaTTFD73Ow5h6lFVTwF0AAAAxAIIsDTMdBtrvG4KHAL8ijaj01vhq6VUDv8UBiu5wExfeMQNn1sgbPfS5silerHJPbA=="
    )
    signed = signed_text(TUNNEL, "1765202531", b'{"version":"0.2.0"}')

    assert verifies(key, signature, signed)
    assert not verifies(key, signature, signed + b"x")
    assert not verifies(key, signature[:-1], signed)


def _ssh_computer(sample_computer_dict, **config):
    return sample_computer_dict(
        computer_id=COMPUTER_ID,
        kind="ssh",
        provider_config={"host": "box", "port": 22, "username": "dev", "tunnel": TUNNEL},
        config=config,
    )


@pytest.fixture
def owned(sample_computer_dict):
    computer = _ssh_computer(sample_computer_dict)
    with patch(
        "src.server.app.computers.get_computer", AsyncMock(return_value=computer)
    ):
        yield computer


class TestDiagnostics:
    @pytest.mark.asyncio
    async def test_an_ask_of_a_connected_machine_reaches_the_gateway(self, client, db, owned):
        db["row"].update(state="live", live=True, health="connected")

        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/ssh/diagnostics", json={"logs": True}
        )

        assert resp.status_code == 202
        asked = resp.json()["id"]
        db["ask"].assert_awaited_once_with(TUNNEL, asked, logs=True)

    @pytest.mark.asyncio
    async def test_a_second_ask_within_ten_seconds_is_refused(self, client, db, owned):
        db["row"].update(state="live", live=True, health="connected")
        db["throttle"].return_value = False

        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/ssh/diagnostics", json={})

        assert resp.status_code == 429
        assert resp.headers["retry-after"] == "10"
        db["ask"].assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_machine_not_connected_says_why_in_one_sentence(self, client, db, owned):
        db["row"].update(
            state="down",
            live=False,
            health="asleep",
            health_since=datetime(2026, 12, 8, 14, 2, tzinfo=timezone.utc),
        )
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/ssh/diagnostics", json={})

        assert resp.status_code == 409
        assert resp.json()["detail"] == (
            "The machine has been asleep since 14:02 UTC on Dec 8. It reconnects "
            "when it wakes."
        )
        db["ask"].assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_machine_whose_helper_said_nothing_cannot_be_asked(self, client, db, owned):
        db["row"].update(state="live", live=True)

        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/ssh/diagnostics", json={})

        assert resp.status_code == 409
        db["ask"].assert_not_awaited()

    @pytest.mark.asyncio
    async def test_what_came_back_is_read_and_none_is_404(self, client, db, owned):
        url = f"/api/v1/computers/{COMPUTER_ID}/ssh/diagnostics"
        assert (await client.get(url)).status_code == 404

        at = datetime(2026, 12, 8, 14, 3, tzinfo=timezone.utc)
        checks = [{"name": "tcp_gateway", "ok": False, "failure": "timed_out"}]
        db["module"].health_db.get_diagnostics.return_value = {
            "diagnostics": {"id": "a1", "checks": checks, "log_tail": None},
            "diagnostics_at": at,
        }
        resp = await client.get(url)

        assert resp.status_code == 200
        assert resp.json() == {
            "id": "a1",
            "collected_at": "2026-12-08T14:03:00Z",
            "checks": checks,
            "log_tail": None,
        }

    @pytest.mark.asyncio
    async def test_only_the_owner_asks(self, client, db, sample_computer_dict):
        theirs = {**_ssh_computer(sample_computer_dict), "user_id": "someone-else"}
        with patch("src.server.app.computers.get_computer", AsyncMock(return_value=theirs)):
            resp = await client.post(
                f"/api/v1/computers/{COMPUTER_ID}/ssh/diagnostics", json={"logs": True}
            )

        assert resp.status_code in (403, 404)
        db["ask"].assert_not_awaited()


class TestLimits:
    URL = f"/api/v1/computers/{COMPUTER_ID}/ssh/limits"

    @pytest.fixture
    def linux(self, sample_computer_dict):
        computer = sample_computer_dict(
            computer_id=COMPUTER_ID,
            kind="ssh",
            provider_config={"tunnel": TUNNEL, "helper": True, "os": "Linux"},
        )
        with patch("src.server.app.computers.get_computer", AsyncMock(return_value=computer)):
            yield computer

    @pytest.mark.asyncio
    async def test_only_the_limit_named_changes_and_open_pages_hear_of_it(self, client, db, linux):
        now = ComputerLimits(memory_gb=8)
        with patch.object(computer_limits, "change", AsyncMock(return_value=now)) as change:
            resp = await client.patch(self.URL, json={"cores": None})

        assert (resp.status_code, resp.json()) == (200, {"memory_gb": 8, "cores": None})
        assert change.await_args.args[1] == {"cores": None}
        db["told"].assert_awaited_once_with("test-user-123", {"type": "computer_health"})

    @pytest.mark.asyncio
    @pytest.mark.parametrize("outcome", [computer_limits.LimitsRefused(), None])
    async def test_limits_not_taken_are_a_conflict(self, client, db, linux, outcome):
        with patch.object(computer_limits, "change", AsyncMock(side_effect=[outcome])):
            resp = await client.patch(self.URL, json={"cores": 2})

        assert resp.status_code == 409
        db["told"].assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_machine_that_cannot_be_limited_is_not_asked(self, client, db, owned):
        with patch.object(computer_limits, "change", AsyncMock()) as change:
            resp = await client.patch(self.URL, json={"cores": 2})

        assert resp.status_code == 409
        change.assert_not_awaited()


class TestKeepAwake:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("keep_awake", [True, False])
    async def test_the_choice_is_written_on_the_machines_tunnel(
        self, client, db, owned, keep_awake
    ):
        resp = await client.put(
            f"/api/v1/computers/{COMPUTER_ID}/ssh/keep-awake", json={"keep_awake": keep_awake}
        )

        assert resp.status_code == 204
        db["keep"].assert_awaited_once_with(TUNNEL, keep_awake)

    @pytest.mark.asyncio
    async def test_a_machine_with_no_tunnel_cannot_be_kept_awake(
        self, client, db, sample_computer_dict
    ):
        for computer in (
            sample_computer_dict(computer_id=COMPUTER_ID),
            sample_computer_dict(
                computer_id=COMPUTER_ID, kind="ssh", provider_config={"host": "box"}
            ),
        ):
            with patch(
                "src.server.app.computers.get_computer", AsyncMock(return_value=computer)
            ):
                resp = await client.put(
                    f"/api/v1/computers/{COMPUTER_ID}/ssh/keep-awake",
                    json={"keep_awake": True},
                )

            assert resp.status_code == 409
        db["keep"].assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_tunnel_gone_meanwhile_is_a_conflict(self, client, db, owned):
        db["keep"].return_value = False

        resp = await client.put(
            f"/api/v1/computers/{COMPUTER_ID}/ssh/keep-awake", json={"keep_awake": True}
        )

        assert resp.status_code == 409

    @pytest.mark.asyncio
    async def test_a_rename_takes_only_a_name_again(self, client, owned):
        resp = await client.patch(f"/api/v1/computers/{COMPUTER_ID}", json={"keep_awake": True})

        assert resp.status_code == 422


@pytest.mark.asyncio
async def test_finder_requires_the_owners_paired_mac(client, owned, monkeypatch):
    from types import SimpleNamespace

    from src.server.auth import computer_token_core as core
    from src.server.services.finder import leases
    from src.server.services.ssh_computer_info import host_key_fingerprint

    key = _public_line(TUNNEL_KEY)
    params = {"fingerprint": host_key_fingerprint(key)}
    url = f"/api/v1/computers/{COMPUTER_ID}/ssh/finder"
    info = owned["provider_config"]
    info.update(os="Darwin", host_key=key)
    mint = AsyncMock(return_value=SimpleNamespace(token="test", expires_at=datetime.now(timezone.utc)))
    revoke = AsyncMock()
    monkeypatch.setattr(leases, "mint", mint)
    monkeypatch.setattr(leases, "revoke", revoke)
    prefs = AsyncMock(return_value={})
    monkeypatch.setattr("src.server.services.features.read_feature_overrides", prefs)

    assert (await client.post(url, params=params)).status_code == 409
    info.update(helper=True, os="Linux")
    assert (await client.post(url, params=params)).status_code == 409
    info.update(os="Darwin")
    assert (await client.post(url, params={"fingerprint": "old"})).status_code == 409
    owned["user_id"] = "another"
    assert (await client.post(url, params=params)).status_code == 403
    assert (await client.delete(url, params=params)).status_code == 403
    mint.assert_not_awaited()
    revoke.assert_not_awaited()
    owned["user_id"] = USER
    response = await client.post(url, params=params)
    assert response.status_code == 200
    assert response.json()["token"] == "test"
    assert response.headers["Cache-Control"] == "no-store"
    prefs.return_value = {"finder_sync": False}
    assert (await client.post(url, params=params)).status_code == 403
    prefs.return_value = {}
    monkeypatch.setattr(
        "src.server.services.account.account_for",
        AsyncMock(return_value=SimpleNamespace(features={"finder_sync": False})),
    )
    assert (await client.post(url, params=params)).status_code == 403
    mint.assert_awaited_once_with(COMPUTER_ID, USER)
    monkeypatch.setattr(leases, "allowed", AsyncMock(return_value=True))
    mint.return_value = None
    assert (await client.post(url, params=params)).status_code == 503
    info.clear()
    assert (await client.delete(url, params=params)).status_code == 200
    revoke.assert_awaited_once_with(COMPUTER_ID)
    revoke.side_effect = core.RevocationPending(COMPUTER_ID)
    assert (await client.delete(url, params=params)).status_code == 503
