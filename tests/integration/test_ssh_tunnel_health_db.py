"""A tunnel's stored health and its owner's asks, against real Postgres.

The fold runs at the database's clock under the row's lock, a connect clears
what was said before it, and the owner's asks live in the row: an answer
lands only on the ask it names, and the gateway is kicked only by a write
that landed.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone

import psycopg
import pytest
import pytest_asyncio

from src.server.contracts import tunnel_health
from src.server.database import ssh_tunnel_health as health_db
from src.server.database import ssh_tunnels as db
from src.server.models.computer_ssh import HelperReport

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

USER = "test-user-ssh-tunnel-health"
HELLO = {
    "type": "hello",
    "version": "0.2.0",
    "os": "macos",
    "arch": "aarch64",
    "wsl": False,
    "boot_id": "b",
    "last_run": "unclean",
    "last_run_detail": "panicked",
    "uptime_s": 3,
    "slept_s": None,
}


@pytest_asyncio.fixture(loop_scope="session")
async def tunnel(patched_get_db_connection, test_db_pool):
    from src.server.database.user import create_user, get_user

    if await get_user(USER) is None:
        await create_user(user_id=USER, email=f"{USER}@example.com", name="Test")
    async with test_db_pool.connection() as conn:
        cur = await conn.execute(
            "INSERT INTO ssh_tunnels (user_id, public_key, fingerprint, paired_at,"
            " connected_at, seen_at)"
            " VALUES (%s, 'ssh-ed25519 AAAA', %s, NOW(), NOW(), NOW())"
            " RETURNING tunnel_id::text AS tunnel_id",
            (USER, uuid.uuid4().hex),
        )
        tunnel_id = (await cur.fetchone())["tunnel_id"]
    try:
        yield tunnel_id
    finally:
        async with test_db_pool.connection() as conn:
            await conn.execute("DELETE FROM ssh_tunnels WHERE user_id = %s", (USER,))


async def _row(tunnel_id: str) -> dict:
    found = await db.get_tunnels([tunnel_id])
    return found[tunnel_id]


@pytest_asyncio.fixture(loop_scope="session")
async def kicks(test_db_uri):
    """The gateway's listener: the kicks the workers' writes sent."""
    conn = await psycopg.AsyncConnection.connect(test_db_uri, autocommit=True)
    await conn.execute(f"LISTEN {health_db.GATEWAY_CONTROL_CHANNEL}")

    async def heard() -> list[dict]:
        return [
            json.loads(note.payload)
            async for note in conn.notifies(timeout=0.5)
        ]

    try:
        yield heard
    finally:
        await conn.close()


async def test_one_unclean_run_is_counted_once_across_its_reconnects(tunnel):
    """Each reconnect of a run says its last run was unclean; the run's start,
    now less its uptime, is the same each time."""
    await health_db.record_control(tunnel, [HELLO])
    await health_db.record_control(tunnel, [{**HELLO, "uptime_s": 4}])
    assert await db.mark_connected(tunnel)
    await health_db.record_control(tunnel, [{**HELLO, "uptime_s": 5}])

    row = await _row(tunnel)
    assert len(row["unclean_runs"]) == 1
    assert tunnel_health.read(row, row["health_since"]).crashes_24h == 1


async def test_a_counted_crash_waits_for_its_owner_to_be_told_once(tunnel):
    """A crash moves no status, so the gateway leaves it on the row for the
    status pass to tell; a hello that counts nothing new leaves nothing."""
    await health_db.record_control(tunnel, [{**HELLO, "last_run": "clean"}])
    assert await health_db.take_untold_health() == []

    await health_db.record_control(tunnel, [HELLO])
    await health_db.record_control(tunnel, [{**HELLO, "uptime_s": 4}])
    assert await health_db.take_untold_health() == [USER]
    assert await health_db.take_untold_health() == []

    # The same run's next hello counts it again, not anew.
    await health_db.record_control(tunnel, [{**HELLO, "uptime_s": 5}])
    assert await health_db.take_untold_health() == []


async def test_a_connect_clears_what_was_said_before_it(tunnel):
    await health_db.record_control(tunnel, [{**HELLO, "last_run": "clean"}, {"type": "sleeping"}])
    assert (await _row(tunnel))["health"] == "asleep"

    assert await db.mark_connected(tunnel)

    row = await _row(tunnel)
    assert (row["health"], row["health_detail"], row["health_since"]) == (None, None, None)
    assert row["helper_version"] == "0.2.0"


async def test_a_logins_word_replaces_another_logins_whole(tunnel):
    """Dials came back to a login that never said its state: the row is its
    word alone, nothing of the other login's state left."""
    state = {"type": "state", "transport": "tcp", "attempts": 7, "last_error": "refused"}
    await health_db.record_control(tunnel, [HELLO, state])
    assert (await _row(tunnel))["health_detail"]["attempts"] == 7

    await health_db.record_control(tunnel, [{**HELLO, "arch": "aarch64"}])

    row = await _row(tunnel)
    assert row["health"] == "connected"
    assert not {"transport", "attempts", "last_error"} & set(row["health_detail"])
    assert row["health_detail"]["arch"] == "aarch64"


async def test_a_fold_is_dated_by_the_database(tunnel, test_db_pool):
    await health_db.record_control(tunnel, [HELLO])

    async with test_db_pool.connection() as conn:
        cur = await conn.execute(
            "SELECT health_since >= connected_at AS after FROM ssh_tunnels"
            " WHERE tunnel_id = %s",
            (tunnel,),
        )
        assert (await cur.fetchone())["after"]


async def test_a_report_is_kept_only_while_the_tunnel_is_down(tunnel, test_db_pool):
    report = HelperReport(checks=[{"name": "tcp_gateway", "ok": False}]).model_dump(mode="json")
    await health_db.record_control(tunnel, [HELLO])

    assert await health_db.record_report(tunnel, report)
    row = await _row(tunnel)
    # Not a report of a live tunnel, so a later silence is dated as it was.
    assert (row["health"], row["reported_at"]) == ("connected", None)

    await db.mark_disconnected(tunnel)
    assert await health_db.record_report(tunnel, report)
    row = await _row(tunnel)
    assert row["health"] == "blocked"
    assert row["health_detail"]["checks"][0]["name"] == "tcp_gateway"
    assert len(row["unclean_runs"]) == 1

    async with test_db_pool.connection() as conn:
        await conn.execute("DELETE FROM ssh_tunnels WHERE tunnel_id = %s", (tunnel,))
    assert not await health_db.record_report(tunnel, report)


async def test_a_word_written_after_its_login_went_keeps_a_newer_report(tunnel):
    """A word whose write was retried past its login's end does not stand
    over the signed report the machine made after it was heard; one heard
    after the report does."""
    report = HelperReport(checks=[{"name": "tcp_gateway", "ok": False}]).model_dump(mode="json")
    heard = datetime.now(timezone.utc) - timedelta(seconds=30)
    await db.mark_disconnected(tunnel)
    assert await health_db.record_report(tunnel, report)

    await health_db.record_control(tunnel, [{**HELLO, "heard_at": heard}], held=False)
    assert (await _row(tunnel))["health"] == "blocked"

    later = datetime.now(timezone.utc) + timedelta(seconds=5)
    await health_db.record_control(tunnel, [{"type": "sleeping", "heard_at": later}], held=False)
    assert (await _row(tunnel))["health"] == "asleep"


async def test_an_answer_lands_only_on_its_ask_and_keeps_logs_only_when_asked(
    tunnel, kicks
):
    checks = [{"name": "tcp_gateway", "ok": True, "failure": None}]
    assert not await health_db.record_diagnostics(tunnel, "nobody", checks, ["a line"])

    assert await health_db.ask_diagnostics(tunnel, "a1", logs=False)
    assert await kicks() == [{"tunnel_id": tunnel, "send": "collect"}]
    assert await health_db.diagnostics_ask(tunnel) == {"id": "a1", "logs": False}
    assert await health_db.get_diagnostics(tunnel) is None

    assert not await health_db.record_diagnostics(tunnel, "a0", checks, ["a line"])
    assert await health_db.record_diagnostics(tunnel, "a1", checks, ["a line"])
    found = await health_db.get_diagnostics(tunnel)
    assert found["diagnostics"]["checks"] == checks
    assert found["diagnostics"]["log_tail"] is None
    assert await health_db.diagnostics_ask(tunnel) is None

    assert await health_db.ask_diagnostics(tunnel, "a2", logs=True)
    assert await health_db.get_diagnostics(tunnel) is None  # the last answer is not this ask's
    assert await health_db.record_diagnostics(tunnel, "a2", checks, ["a line"])
    assert (await health_db.get_diagnostics(tunnel))["diagnostics"]["log_tail"] == ["a line"]


async def test_keep_awake_is_the_tunnels_and_kicks_the_gateway(tunnel, kicks):
    assert await health_db.tunnel_keep_awake(tunnel) is None

    assert await health_db.set_keep_awake(tunnel, True)

    assert await health_db.tunnel_keep_awake(tunnel) is True
    assert (await _row(tunnel))["keep_awake"] is True
    assert await kicks() == [{"tunnel_id": tunnel, "send": "settings"}]
    assert not await health_db.set_keep_awake(str(uuid.uuid4()), False)
    assert await kicks() == []


async def test_a_computers_tunnel_is_read_with_whether_it_is_down(tunnel, test_db_pool):
    from src.server.database.computer import create_computer

    async with test_db_pool.connection() as conn:
        await conn.execute(
            "INSERT INTO ssh_gateway_state (singleton, started_at, seen_at)"
            " VALUES (TRUE, NOW() - interval '1 hour', NOW()) ON CONFLICT (singleton)"
            " DO UPDATE SET started_at = EXCLUDED.started_at, seen_at = EXCLUDED.seen_at"
        )
    computer = await create_computer(
        USER,
        kind="ssh",
        name=f"mini-{uuid.uuid4().hex[:6]}",
        status="running",
        provider_ref="mini-1",
        provider_config={"tunnel": tunnel},
    )
    computer_id = str(computer["computer_id"])
    try:
        down, row = await db.computer_tunnel(computer_id, tunnel)
        assert (down, row["tunnel_id"], row["live"]) == (False, tunnel, True)

        await db.mark_disconnected(tunnel)
        down, row = await db.computer_tunnel(computer_id, tunnel)
        assert (down, row["live"]) == (True, False)

        assert await db.computer_tunnel(computer_id, str(uuid.uuid4())) == (True, None)
    finally:
        async with test_db_pool.connection() as conn:
            await conn.execute("DELETE FROM computers WHERE user_id = %s", (USER,))
            await conn.execute("DELETE FROM ssh_gateway_state")
