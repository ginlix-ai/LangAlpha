"""A tunneled machine's status follows its tunnel, against real Postgres.

The pass reads the computers whose status disagrees with their tunnel and
writes each through the status writer, which rechecks the read's predicate
as it lands. Both are SQL over the tunnel's timestamps, the gateway's own
row and the computer's last failure, so only a real database shows what they
match.
"""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from psycopg.rows import dict_row, tuple_row

from src.server.database import ssh_tunnels as db
from src.server.database.computer import computer_advisory_key, get_computer
from src.server.services import own_machine_status as own
from src.server.services import ssh_tunnel_status as status

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


async def _gateway(pool, *, started_ago: str) -> None:
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO ssh_gateway_state (singleton, started_at, seen_at)"
            f" VALUES (TRUE, NOW() - interval '{started_ago}', NOW())"
            " ON CONFLICT (singleton) DO UPDATE"
            " SET started_at = EXCLUDED.started_at, seen_at = EXCLUDED.seen_at"
        )


@pytest_asyncio.fixture(loop_scope="session")
async def machine(patched_get_db_connection, test_db_pool):
    """A tunneled machine's computer under a settled gateway, its tunnel live."""
    from src.server.database.computer import create_computer
    from src.server.database.user import create_user

    user_id = f"tunnel-status-{uuid.uuid4().hex[:12]}"
    await create_user(user_id=user_id, email=f"{user_id}@example.com", name="Test")
    await _gateway(test_db_pool, started_ago="1 hour")
    async with test_db_pool.connection() as conn:
        cur = await conn.execute(
            "INSERT INTO ssh_tunnels (user_id, public_key, fingerprint, paired_at,"
            " connected_at, seen_at)"
            " VALUES (%s, 'ssh-ed25519 AAAA', %s, NOW(), NOW() - interval '1 hour', NOW())"
            " RETURNING tunnel_id::text AS tunnel_id",
            (user_id, uuid.uuid4().hex),
        )
        tunnel_id = (await cur.fetchone())["tunnel_id"]
    computer = await create_computer(
        user_id,
        kind="ssh",
        name="mini",
        status="stopped",
        provider_ref="mini-1",
        provider_config={"tunnel": tunnel_id},
    )
    computer_id = str(computer["computer_id"])

    async def set_row(**values) -> None:
        cols = ", ".join(f"{k} = %({k})s" for k in values)
        async with test_db_pool.connection() as conn:
            await conn.execute(
                f"UPDATE computers SET {cols} WHERE computer_id = %(id)s",
                {**values, "id": computer_id},
            )

    async def dropped(ago: str) -> None:
        """The gateway wrote the tunnel's disconnect that long ago."""
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE ssh_tunnels SET disconnected_at = NOW() - %s::interval,"
                " seen_at = NOW() - %s::interval WHERE tunnel_id = %s",
                (ago, ago, tunnel_id),
            )

    @asynccontextmanager
    async def lock_connection(conn=None):
        # The test pool hands out dict rows, where the server's hands out
        # tuples, which the session lock reads.
        async with test_db_pool.connection() as conn:
            conn.row_factory = tuple_row
            try:
                yield conn
            finally:
                conn.row_factory = dict_row

    started: list[str] = []

    async def start_computer(cid, *, on_start_claimed, claim_guard):
        # The real claim, under the guard the pass hands it, then a start that
        # reaches the machine, landed by the time it says it claimed, so the
        # pass's wait for the claim sees the row the start leaves.
        from src.server.database.computer import (
            try_claim_computer_for_start,
            update_computer_status,
        )

        if await try_claim_computer_for_start(cid, guard=claim_guard) is None:
            return None
        started.append(cid)
        await update_computer_status(cid, "running", expected="starting")
        on_start_claimed()

    try:
        with (
            patch.object(status, "refuse_machine_use", AsyncMock(return_value=None)),
            patch(
                "src.server.database.session_lock.pool",
                SimpleNamespace(get_db_connection=lock_connection),
            ),
            patch(
                "src.server.services.computer_manager.ComputerManager.get_instance",
                return_value=SimpleNamespace(start_computer=start_computer),
            ),
        ):
            yield SimpleNamespace(
                computer_id=computer_id,
                tunnel_id=tunnel_id,
                set_row=set_row,
                dropped=dropped,
                started=started,
            )
    finally:
        async with test_db_pool.connection() as conn:
            await conn.execute("DELETE FROM computers WHERE user_id = %s", (user_id,))
            await conn.execute("DELETE FROM ssh_tunnels WHERE user_id = %s", (user_id,))
            await conn.execute("DELETE FROM users WHERE user_id = %s", (user_id,))
            await conn.execute("DELETE FROM ssh_gateway_state")


async def _status(machine) -> str:
    return (await get_computer(machine.computer_id))["status"]


async def test_a_stopped_machine_whose_tunnel_is_live_comes_back_through_a_start(machine):
    """Never a status write: a stop, or a start that failed or was cancelled,
    may have revoked tokens only a start mints again."""
    await status.reconcile_once()

    assert machine.started == [machine.computer_id]
    assert await _status(machine) == "running"


@pytest.mark.parametrize(
    "code",
    [
        "auth_failed",
        "host_key_mismatch",
        "paired_elsewhere",
        "folder_marked",
        own.USE_REFUSED,
        "refused",
    ],
)
async def test_a_held_failure_keeps_it_stopped_however_it_connects(machine, code):
    """A failure that needs its owner, recorded before the tunnel last
    connected: a start would only fail again, on every connection."""
    await machine.set_row(
        start_failure=f'{{"code": "{code}", "message": "m", "at": "2000-01-01T00:00:00Z"}}'
    )

    await status.reconcile_once()

    assert machine.started == []
    assert await _status(machine) == "stopped"


def _failure(code: str, *, ago: str, failures: int | None = None) -> str:
    """A kept failed start, recorded ``ago`` (an SQL interval) ago."""
    count = "" if failures is None else f", 'failures', {failures}"
    return (
        f"jsonb_build_object('code', '{code}', 'message', 'm',"
        f" 'at', NOW() - interval '{ago}'{count})"
    )


async def _keep_failure(machine, pool, failure_sql: str) -> None:
    async with pool.connection() as conn:
        await conn.execute(
            f"UPDATE computers SET start_failure = {failure_sql} WHERE computer_id = %s",
            (machine.computer_id,),
        )


@pytest.mark.parametrize("code", sorted(own.RETRIED_WHILE_CONNECTED))
async def test_a_failed_start_that_may_succeed_is_retried_once_its_backoff_passes(
    machine, test_db_pool, code
):
    """Recorded after the tunnel last connected, as a start that failed while
    it stayed up: no new connection is needed, only the backoff's wait."""
    await _keep_failure(machine, test_db_pool, _failure(code, ago="20 seconds"))
    assert await status.reconcile_once() == 0
    assert machine.started == []

    await _keep_failure(machine, test_db_pool, _failure(code, ago="31 seconds"))
    assert await status.reconcile_once() == 1
    assert machine.started == [machine.computer_id]
    assert await _status(machine) == "running"


@pytest.mark.parametrize(
    ("failures", "waiting", "due"),
    [
        (1, "25 seconds", "35 seconds"),
        (2, "55 seconds", "65 seconds"),
        (4, "235 seconds", "245 seconds"),
        # Capped at an hour, however many failed.
        (8, "59 minutes", "61 minutes"),
        (500, "59 minutes", "61 minutes"),
    ],
)
async def test_the_backoff_doubles_with_each_start_failed_in_a_row(
    machine, test_db_pool, failures, waiting, due
):
    """A start that keeps failing, one that crashes the helper and so
    reconnects its tunnel each time included, is tried ever less often."""
    await _keep_failure(
        machine, test_db_pool, _failure("start_failed", ago=waiting, failures=failures)
    )
    assert await status.reconcile_once() == 0

    await _keep_failure(
        machine, test_db_pool, _failure("start_failed", ago=due, failures=failures)
    )
    assert await status.reconcile_once() == 1


async def test_the_claim_rechecks_the_backoff(machine, test_db_pool):
    """A pass on another worker that read the row before a start failed
    again does not claim it while the new failure's backoff runs."""
    from src.server.database.computer import try_claim_computer_for_start

    await _keep_failure(
        machine, test_db_pool, _failure("start_failed", ago="10 seconds", failures=3)
    )
    up = db.tunnel_moves(db.START, own.RETRIED_WHILE_CONNECTED)
    assert await try_claim_computer_for_start(machine.computer_id, guard=up) is None
    assert await _status(machine) == "stopped"


async def test_each_failed_start_counts_and_one_that_succeeds_clears_the_count(
    machine,
):
    from src.server.database.computer import (
        try_claim_computer_for_start,
        update_computer_status,
    )

    async def fail_a_start() -> dict:
        claim = await try_claim_computer_for_start(machine.computer_id)
        row = await update_computer_status(
            machine.computer_id,
            "stopped",
            start_claim=claim["start_claim_id"],
            start_failure={"code": "start_failed", "message": "m"},
        )
        return row["start_failure"]

    assert (await fail_a_start())["failures"] == 1
    assert (await fail_a_start())["failures"] == 2
    second = (await get_computer(machine.computer_id))["start_failure"]
    assert second["code"] == "start_failed" and second["at"]

    claim = await try_claim_computer_for_start(machine.computer_id)
    await update_computer_status(
        machine.computer_id, "running", start_claim=claim["start_claim_id"]
    )
    assert (await get_computer(machine.computer_id))["start_failure"] is None
    await update_computer_status(machine.computer_id, "stopped", expected="running")
    assert (await fail_a_start())["failures"] == 1


async def test_a_machine_whose_first_start_failed_is_started_when_its_tunnel_reconnects(
    machine, test_db_pool
):
    """Nothing built yet is no reason to wait for its owner: the start builds
    it, as the first one would have."""
    await machine.set_row(provider_ref=None)
    await _keep_failure(machine, test_db_pool, _failure("timeout", ago="1 second"))
    assert await status.reconcile_once() == 0
    assert machine.started == []

    await _keep_failure(machine, test_db_pool, _failure("timeout", ago="1 hour"))
    assert await status.reconcile_once() == 1
    assert machine.started == [machine.computer_id]
    assert await _status(machine) == "running"


async def test_a_dropped_tunnel_takes_it_down_only_past_the_grace(machine):
    await machine.set_row(status="running")

    await machine.dropped("44 seconds")
    await status.reconcile_once()
    assert await _status(machine) == "running"

    await machine.dropped("46 seconds")
    await status.reconcile_once()
    row = await get_computer(machine.computer_id)
    assert row["status"] == "stopped" and row["stopped_at"] is not None


async def _said(test_db_pool, machine, health: str, ago: str) -> None:
    """The machine's helper said ``health`` that long ago."""
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE ssh_tunnels SET health = %s, health_since = NOW() - %s::interval"
            " WHERE tunnel_id = (SELECT (provider_config->>'tunnel')::uuid"
            " FROM computers WHERE computer_id = %s)",
            (health, ago, machine.computer_id),
        )


@pytest.mark.parametrize("health", ["asleep", "shut_down", "removed"])
async def test_a_machine_that_said_it_was_going_goes_down_at_once(
    machine, test_db_pool, health
):
    """Its drop is no blip: the grace would only show it connected while it sleeps."""
    await machine.set_row(status="running")
    await _said(test_db_pool, machine, health, "3 seconds")
    await machine.dropped("2 seconds")

    await status.reconcile_once()

    assert await _status(machine) == "stopped"


async def test_a_stopped_helper_gets_a_short_grace_a_restart_rides_out(
    machine, test_db_pool
):
    await machine.set_row(status="running")
    await _said(test_db_pool, machine, "stopped", "15 seconds")

    await machine.dropped("14 seconds")
    await status.reconcile_once()
    assert await _status(machine) == "running"

    await machine.dropped("16 seconds")
    await status.reconcile_once()
    assert await _status(machine) == "stopped"


async def test_an_update_and_an_old_word_still_wait_out_the_grace(machine, test_db_pool):
    """An updating helper is back in seconds; a sleep said on a connection
    before this one says nothing of this drop, as the connect cleared it."""
    await machine.set_row(status="running")
    await machine.dropped("2 seconds")

    await _said(test_db_pool, machine, "updating", "3 seconds")
    await status.reconcile_once()
    assert await _status(machine) == "running"

    await _said(test_db_pool, machine, "asleep", "3 seconds")
    assert await db.mark_connected(machine.tunnel_id)
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE ssh_tunnels SET connected_at = NOW() - interval '10 seconds'"
            " WHERE tunnel_id = %s",
            (machine.tunnel_id,),
        )
    await machine.dropped("2 seconds")
    await status.reconcile_once()
    assert await _status(machine) == "running"


async def test_nothing_goes_down_while_the_gateway_settles(machine, test_db_pool):
    """A gateway that just started is still taking its machines back."""
    await machine.set_row(status="running")
    await machine.dropped("10 minutes")
    await _gateway(test_db_pool, started_ago="10 seconds")

    await status.reconcile_once()

    assert await _status(machine) == "running"


async def test_the_write_yields_to_a_decision_on_the_machine(machine, test_db_pool):
    """A repair holds the computer's decision lock while it stops the machine
    to change it; the pass leaves the row, and the next one moves it."""
    key = computer_advisory_key(machine.computer_id)
    async with test_db_pool.connection() as holder:
        await holder.execute("SELECT pg_advisory_lock(%s)", (key,))
        try:
            await status.reconcile_once()
            assert await _status(machine) == "stopped"
        finally:
            await holder.execute("SELECT pg_advisory_unlock(%s)", (key,))

    await status.reconcile_once()
    assert await _status(machine) == "running"


async def test_the_move_rechecks_what_the_read_saw(machine):
    """A start whose pass read the row before a held failure landed does not
    claim it, and a pass that read it before the tunnel came back does not
    stop it."""
    from src.server.database.computer import try_claim_computer_for_start

    await machine.set_row(start_failure='{"code": "auth_failed", "message": "m"}')
    up = db.tunnel_moves(db.START, own.RETRIED_WHILE_CONNECTED)
    assert await try_claim_computer_for_start(machine.computer_id, guard=up) is None
    assert await _status(machine) == "stopped"

    await machine.set_row(status="running", start_failure=None)
    down = db.tunnel_moves("stopped", own.RETRIED_WHILE_CONNECTED)
    assert await own.mark_away(machine.computer_id, expected="running", guard=down) is None
    assert await _status(machine) == "running"


async def test_a_start_that_fails_elsewhere_after_the_read_is_not_started_over(machine):
    """Another worker's start claims the row after the pass read it, reaches
    the machine and fails there; the pass's start, coming after, finds the
    held failure in its own claim and starts nothing."""
    from src.server.database.computer import (
        try_claim_computer_for_start,
        update_computer_status,
    )

    attempts = []

    async def start_computer(cid, *, on_start_claimed, claim_guard):
        other = await try_claim_computer_for_start(cid)
        await update_computer_status(
            cid,
            "stopped",
            start_claim=other["start_claim_id"],
            start_failure={"code": "auth_failed", "message": "m"},
        )
        claimed = await try_claim_computer_for_start(cid, guard=claim_guard)
        attempts.append(claimed)
        if claimed is not None:
            on_start_claimed()
        return claimed

    with patch(
        "src.server.services.computer_manager.ComputerManager.get_instance",
        return_value=SimpleNamespace(start_computer=start_computer),
    ):
        assert await status.reconcile_once() == 0

    assert attempts == [None]
    row = await get_computer(machine.computer_id)
    assert row["status"] == "stopped"
    assert row["start_failure"]["code"] == "auth_failed"


async def test_a_repair_cannot_take_the_machine_before_a_slow_start_claims_it(
    machine, test_db_pool
):
    """The pass moves on before the claim; the start keeps the computer's
    decision lock until it claims, so a repair asking for it is refused until
    then."""
    import asyncio

    from src.server.database.computer import (
        try_claim_computer_for_start,
        update_computer_status,
    )

    go = asyncio.Event()

    async def start_computer(cid, *, on_start_claimed, claim_guard):
        await go.wait()
        claimed = await try_claim_computer_for_start(cid, guard=claim_guard)
        on_start_claimed()
        await update_computer_status(cid, "running", expected="starting")
        return claimed

    key = computer_advisory_key(machine.computer_id)

    async def repair_may_decide() -> bool:
        async with test_db_pool.connection() as conn:
            cur = await conn.execute("SELECT pg_try_advisory_lock(%s) AS got", (key,))
            got = (await cur.fetchone())["got"]
            if got:
                await conn.execute("SELECT pg_advisory_unlock(%s)", (key,))
            return got

    with (
        patch(
            "src.server.services.computer_manager.ComputerManager.get_instance",
            return_value=SimpleNamespace(start_computer=start_computer),
        ),
        patch.object(status, "_CLAIM_WAIT_S", 0.05),
    ):
        assert await status.reconcile_once() == 1
        assert not await repair_may_decide()
        go.set()
        for _ in range(100):
            if await _status(machine) == "running":
                break
            await asyncio.sleep(0.02)
        for _ in range(100):
            if await repair_may_decide():
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("the start kept the decision lock past its claim")

    assert await _status(machine) == "running"


async def test_a_failed_dial_stops_the_machine_it_dialed_not_one_repaired_since(machine):
    """The attach stamps the row itself before it dials, so the fence is not
    that the row is unwritten since; a repair stops the machine before it
    changes it, even one that keeps its folder and target, and that stop is
    what the fence reads: the row's own ``stopped_at`` as the dial found it,
    so a skewed clock cannot let a stop slip under it."""
    from datetime import UTC, datetime, timedelta

    from src.server.database.computer import stamp_running_computer

    failure = {"code": "auth_failed", "message": "m", "owner": None}

    async def settle(dialed):
        guard = own.same_machine(
            dialed["root_dir"], dialed["provider_config"], stopped_at=dialed["stopped_at"]
        )
        return await own.mark_away(
            machine.computer_id, expected="running", failure=failure, guard=guard
        )

    await machine.set_row(status="running", stopped_at=datetime.now(UTC) - timedelta(days=1))
    dialed = await get_computer(machine.computer_id)
    await stamp_running_computer(machine.computer_id)
    assert await settle(dialed)

    await machine.set_row(status="running", start_failure=None)
    dialed = await get_computer(machine.computer_id)
    # The repair's stop, stamped as a database whose clock runs behind the
    # worker's would stamp it: earlier than the dial by the worker's clock.
    await machine.set_row(status="stopped", stopped_at=dialed["stopped_at"] + timedelta(seconds=1))
    await machine.set_row(status="running")
    assert await settle(dialed) is None
