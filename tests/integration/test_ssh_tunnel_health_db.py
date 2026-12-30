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


async def test_a_drop_is_counted_and_its_owner_told_where_a_goodbye_is_not(
    tunnel, test_db_pool
):
    await db.mark_disconnected(tunnel)
    assert (await _row(tunnel))["drops"] is None
    assert await health_db.take_untold_health() == []

    await db.mark_disconnected(tunnel, dropped=True)
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE ssh_tunnels SET drops = array_prepend("
            "NOW() - INTERVAL '25 hours', drops) WHERE tunnel_id = %s",
            (tunnel,),
        )
    await db.mark_disconnected(tunnel, dropped=True)
    assert len((await _row(tunnel))["drops"]) == 2
    # Told once it can be read: when the machine is back and says hello.
    assert await health_db.take_untold_health() == []
    assert await db.mark_connected(tunnel)
    clean = {**HELLO, "last_run": "clean"}
    await health_db.record_control(tunnel, [clean])
    assert await health_db.take_untold_health() == [USER]
    await health_db.record_control(tunnel, [clean], continues=True)
    assert await health_db.take_untold_health() == []
    # A day on there is no drop left to tell of.
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE ssh_tunnels SET drops = ARRAY[NOW() - INTERVAL '25 hours'] "
            "WHERE tunnel_id = %s",
            (tunnel,),
        )
    assert await db.mark_connected(tunnel)
    await health_db.record_control(tunnel, [clean])
    assert await health_db.take_untold_health() == []


async def test_a_slow_machine_is_written_once_a_minute(tunnel):
    await db.mark_slow(tunnel)
    first = (await _row(tunnel))["slow_at"]
    await db.mark_slow(tunnel)
    assert first is not None
    assert (await _row(tunnel))["slow_at"] == first

    # Its machine has a new connection, which that says nothing of.
    assert await db.mark_connected(tunnel)
    assert (await _row(tunnel))["slow_at"] is None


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


@pytest.fixture
def inventory_computer(tunnel):
    from src.server.database.computer import create_computer

    async def add(name, **config):
        cid = str(uuid.uuid4())
        await create_computer(
            USER,
            computer_id=cid,
            kind="ssh",
            status="running",
            name=name,
            provider_config={
                "tunnel": tunnel,
                "host": "localhost",
                "username": "test",
                "helper": True,
                "os": "Linux",
                **config,
            },
        )
        return cid

    return add


async def test_inventory_is_single_flight_bound_to_the_owner_and_expires(
    tunnel, test_db_pool, kicks, inventory_computer
):
    import asyncio

    from src.server.database import helper_inventory as jobs

    async def complete(ask, report):
        await jobs.complete(tunnel, ask, report, is_current=lambda: True)

    async def expire():
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE ssh_tunnels SET inventory_expires = NOW() - interval '1 second' WHERE tunnel_id = %s",
                (tunnel,),
            )

    async def detach(cid):
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE computers SET provider_config = '{}' WHERE computer_id = %s",
                (cid,),
            )

    a = await inventory_computer("Inventory A")
    b = await inventory_computer("Inventory B")
    assert await jobs.request(tunnel, a, USER) is None
    await health_db.record_control(
        tunnel, [{**HELLO, "os": "linux", "inventory_v1": True}]
    )
    with pytest.raises(jobs.BindingChanged):
        await jobs.request(tunnel, a, "other")
    first, same, sibling = await asyncio.gather(
        *(jobs.request(tunnel, cid, USER) for cid in [a, a, b])
    )
    assert first and first == same == sibling
    assert await jobs.pending(tunnel) == str(first)
    assert await kicks() == [{"tunnel_id": tunnel, "send": "inventory_v1"}]
    await complete("stale", {"wrong": True})
    assert await jobs.result(tunnel, a, USER, first) is None

    # The reader that started the check can leave without breaking the other.
    await detach(a)
    assert await jobs.pending(tunnel) == str(first)
    await complete(str(first), {"ok": True})
    await complete(str(first), {"wrong": True})
    assert await jobs.pending(tunnel) is None
    with pytest.raises(jobs.BindingChanged):
        await jobs.result(tunnel, a, USER, first)
    with pytest.raises(jobs.BindingChanged):
        await jobs.result(tunnel, b, "other", first)

    # An immediate recheck never reuses a finished snapshot. A slow poll
    # still sees the result even after the publication deadline.
    retry = await jobs.request(tunnel, b, USER)
    assert retry > first
    assert await jobs.result(tunnel, b, USER, first) == {"ok": True}
    assert await jobs.result(tunnel, b, USER, retry) is None
    await expire()
    await complete(str(retry), {"late": True})
    assert await jobs.result(tunnel, b, USER, retry) == {}
    assert await jobs.result(tunnel, b, USER, first) == {"ok": True}
    last = await jobs.request(tunnel, b, USER)
    assert last > retry
    # A new ask cannot silently extend the old reader's deadline.
    assert await jobs.result(tunnel, b, USER, retry) == {}
    assert await jobs.result(tunnel, b, USER, last) is None
    await detach(b)
    assert await jobs.pending(tunnel) is None
    await complete(str(last), {"wrong": True})
    with pytest.raises(jobs.BindingChanged):
        await jobs.result(tunnel, b, USER, last)

    # The gateway may have already found no eligible reader on the last
    # notification. A new computer must start a probe and notify it again.
    c = await inventory_computer("Inventory C")
    fresh = await jobs.request(tunnel, c, USER)
    assert fresh > last
    assert await jobs.pending(tunnel) == str(fresh)
    await complete(str(fresh), {})
    assert await jobs.result(tunnel, c, USER, fresh) == {}


@pytest.mark.parametrize("capable", [True, False])
async def test_inventory_lock_contention_preserves_pinned_ssh(
    tunnel, test_db_pool, inventory_computer, capable
):
    import asyncio

    from src.server.database import helper_inventory as jobs
    from src.server.services.system_dependencies import _probe

    cid = await inventory_computer(f"Busy {capable}", host_key="test-pin")
    await health_db.record_control(
        tunnel, [{**HELLO, "os": "linux", "inventory_v1": capable}]
    )
    async with test_db_pool.connection() as conn, conn.transaction():
        await conn.execute(
            "SELECT 1 FROM ssh_tunnels WHERE tunnel_id = %s FOR UPDATE", (tunnel,)
        )
        async with asyncio.timeout(2):
            assert await _probe(tunnel, cid, USER, "test-pin") is None
            with pytest.raises(jobs.BindingChanged):
                await _probe(tunnel, cid, USER, "stale-pin")
    assert await jobs.pending(tunnel) is None
    if capable:
        assert await jobs.request(tunnel, cid, USER, host_key="test-pin") == 1


async def test_inventory_handoff_during_blocked_completion(
    tunnel, test_db_pool, inventory_computer
):
    import asyncio
    from types import SimpleNamespace

    import asyncssh

    from src.server.database import helper_inventory as jobs
    from src.server.ssh_gateway.server import Gateway

    cid = await inventory_computer("Inventory takeover")
    await health_db.record_control(
        tunnel, [{**HELLO, "os": "linux", "inventory_v1": True}]
    )
    generation = await jobs.request(tunnel, cid, USER)
    assert generation
    controls = Gateway(asyncssh.generate_private_key("ssh-ed25519")).controls
    older = current = SimpleNamespace(tunnel_id=tunnel)
    controls.session_of = lambda _: current

    async with test_db_pool.connection() as conn, conn.transaction():
        await conn.execute(
            "SELECT 1 FROM ssh_tunnels WHERE tunnel_id = %s FOR UPDATE", (tunnel,)
        )
        writer = asyncio.create_task(
            controls._record_inventory(older, str(generation), {"from": "older"})
        )
        # Switch only once the UPDATE is actually waiting on our row lock.
        async with asyncio.timeout(3):
            while True:
                blocked = await conn.execute(
                    "SELECT 1 FROM pg_locks WHERE NOT granted "
                    "AND pg_backend_pid() = ANY(pg_blocking_pids(pid))"
                )
                if await blocked.fetchone():
                    break
                await asyncio.sleep(0.01)
        current = SimpleNamespace(tunnel_id=tunnel)
    await writer
    assert await jobs.result(tunnel, cid, USER, generation) is None
    await controls._record_inventory(current, str(generation), {"from": "current"})
    assert await jobs.result(tunnel, cid, USER, generation) == {"from": "current"}


@pytest.mark.parametrize(
    "withdrawal",
    ["recorded", "stalled", "reconnected", "stale-heartbeat", "disconnected", "rebound"],
)
async def test_inventory_falls_back_when_control_withdraws(
    tunnel, inventory_computer, kicks, test_db_pool, withdrawal
):
    import asyncio
    from pathlib import Path
    from unittest.mock import AsyncMock

    from fastapi import HTTPException

    from src.server.services.system_dependencies import system_dependencies

    cid = await inventory_computer(f"Control lost {withdrawal}", host_key="test-pin")
    computer = {
        "computer_id": cid,
        "kind": "ssh",
        "provider_config": {"tunnel": tunnel, "host_key": "test-pin"},
    }
    manager = AsyncMock()
    inventory = Path("web/src/lib/__tests__/__fixtures__/inventory.json").read_bytes()
    manager.ssh_system_dependencies.return_value = inventory
    hello = {**HELLO, "os": "linux"}
    await health_db.record_control(tunnel, [{**hello, "inventory_v1": True}])
    check = asyncio.create_task(system_dependencies(computer, USER, manager))
    assert await kicks() == [{"tunnel_id": tunnel, "send": "inventory_v1"}]
    if withdrawal == "recorded":
        await health_db.record_control(tunnel, [hello], continues=True)
    elif withdrawal == "reconnected":
        # The replacement forward is ready but has not sent a control hello.
        assert await db.mark_connected(tunnel)
    else:
        # The gateway hasn't published withdrawal by the probe deadline.
        if withdrawal == "disconnected":
            await db.mark_disconnected(tunnel)
        async with test_db_pool.connection() as conn:
            if withdrawal == "stale-heartbeat":
                await conn.execute(
                    "UPDATE ssh_tunnels SET seen_at = NOW() - interval '1 day' WHERE tunnel_id = %s",
                    (tunnel,),
                )
            if withdrawal == "rebound":
                await conn.execute(
                    "UPDATE computers SET provider_config = '{}' WHERE computer_id = %s",
                    (cid,),
                )
            await conn.execute(
                "UPDATE ssh_tunnels SET inventory_expires = NOW() WHERE tunnel_id = %s",
                (tunnel,),
            )
    if withdrawal in {"disconnected", "rebound"}:
        with pytest.raises(HTTPException) as error:
            await asyncio.wait_for(check, timeout=3)
        assert error.value.status_code == (409 if withdrawal == "rebound" else 504)
        manager.ssh_system_dependencies.assert_not_awaited()
        return
    result = await asyncio.wait_for(check, timeout=3)
    assert result.model_dump() == json.loads(inventory)
    manager.ssh_system_dependencies.assert_awaited_once_with(computer)


async def test_shared_inventory_verifies_each_computers_pin(
    tunnel, test_db_pool, inventory_computer
):
    import asyncio
    from pathlib import Path
    from unittest.mock import AsyncMock

    import asyncssh

    from src.server.database import helper_inventory as jobs
    from src.server.services.system_dependencies import system_dependencies

    # A real signed Linux reply, shared by two computers with different pins.
    contract = Path("helper/contract")
    messages = (contract / "control-from-helper").read_text().splitlines()
    answer = next(m for m in map(json.loads, messages) if m["type"] == "inventory_v1")
    pin = (contract / "inventory-host.pub").read_text().strip()
    other = asyncssh.generate_private_key("ssh-ed25519").export_public_key().decode()
    await health_db.record_control(tunnel, [{**HELLO, "os": "linux", "inventory_v1": True}])
    manager = AsyncMock()
    alternate = {**json.loads(answer["report"]), "helper_version": "other-host"}
    manager.ssh_system_dependencies.return_value = json.dumps(alternate).encode()

    async def check(name, key):
        cid = await inventory_computer(name, host_key=key)
        computer = {
            "computer_id": cid,
            "kind": "ssh",
            "provider_config": {"tunnel": tunnel, "host_key": key},
        }
        return await system_dependencies(computer, USER, manager)

    async def respond():
        async with asyncio.timeout(3), test_db_pool.connection() as conn:
            while True:
                cur = await conn.execute(
                    "SELECT inventory_generation, inventory_readers FROM ssh_tunnels WHERE tunnel_id = %s",
                    (tunnel,),
                )
                row = await cur.fetchone()
                if len(row["inventory_readers"] or {}) == 2:
                    break
                await asyncio.sleep(0.01)
        await jobs.complete(tunnel, str(row["inventory_generation"]), answer, is_current=lambda: True)

    accepted, fallback, _ = await asyncio.gather(
        check("Pinned", pin), check("Other host", other), respond()
    )
    assert accepted.model_dump() == json.loads(answer["report"])
    assert fallback.model_dump() == alternate
    manager.ssh_system_dependencies.assert_awaited_once()
    retried = manager.ssh_system_dependencies.await_args.args[0]
    assert retried["provider_config"]["host_key"] == other
