"""Which machines the helper sweep takes, against real Postgres: connected,
quiet, a Linux helper's, and each by one worker at a time."""

from __future__ import annotations

import json
import uuid
from datetime import timedelta

import pytest
import pytest_asyncio

from src.server.database import helper_updates as db
from src.server.database.computer import create_computer
from src.server.database.user import create_user

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

HOUR = timedelta(hours=1)
QUIET = timedelta(minutes=10)


@pytest_asyncio.fixture(loop_scope="session")
async def machine(patched_get_db_connection, test_db_pool):
    owner = f"helper-updates-{uuid.uuid4().hex[:12]}"
    await create_user(user_id=owner, email=f"{owner}@example.com", name="Test")

    async def make(*, live=True, status="running", used="1 day", computers=1, **config):
        async with test_db_pool.connection() as conn:
            cur = await conn.execute(
                "INSERT INTO ssh_tunnels (user_id, public_key, fingerprint, paired_at,"
                " connected_at, seen_at) VALUES (%s, 'ssh-ed25519 AAAA', %s, NOW(),"
                " NOW() - INTERVAL '2 hours', NOW() - %s::interval)"
                " RETURNING tunnel_id::text AS tunnel_id",
                (owner, uuid.uuid4().hex, "0" if live else "1 hour"),
            )
            tunnel_id = (await cur.fetchone())["tunnel_id"]
        ids = []
        for _ in range(computers):
            row = await create_computer(
                owner, kind="ssh", name=uuid.uuid4().hex[:8], status=status,
                provider_config={"tunnel": tunnel_id, "os": "Linux", "helper": True, **config},
            )
            ids.append(str(row["computer_id"]))
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE computers SET last_activity_at = NOW() - %s::interval"
                " WHERE computer_id = ANY(%s::uuid[])",
                (used, ids),
            )
        return tunnel_id, ids

    yield make
    async with test_db_pool.connection() as conn:
        await conn.execute("DELETE FROM computers WHERE user_id = %s", (owner,))
        await conn.execute("DELETE FROM ssh_tunnels WHERE user_id = %s", (owner,))


async def _due() -> dict[str, dict]:
    due = {}
    while row := await db.claim_due(quiet=QUIET, hold=HOUR):
        due[row["tunnel_id"]] = row
    return due


async def test_takes_only_a_connected_quiet_linux_helper(machine):
    taken, ids = await machine(computers=2)
    left = [
        (await machine(**case))[0]
        for case in (
            dict(live=False),
            dict(status="stopped"),
            dict(used="5 minutes"),
            dict(os="Darwin"),
            dict(helper=False),
        )
    ]
    due = await _due()
    assert sorted(due[taken]["computer_ids"]) == sorted(ids)
    assert due.keys().isdisjoint(left)


async def test_one_computer_in_use_holds_the_whole_machine(machine, test_db_pool):
    tunnel_id, ids = await machine(computers=2)
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET last_activity_at = NOW() WHERE computer_id = %s::uuid", (ids[0],)
        )
    assert tunnel_id not in await _due()


async def test_a_machine_is_taken_once_until_it_is_due_again(machine):
    tunnel_id, _ = await machine()
    assert tunnel_id in await _due()
    assert tunnel_id not in await _due()
    await db.settle(tunnel_id, again_in=timedelta(0), install="standalone", failed=False)
    assert (await _due())[tunnel_id]["helper_auto_update"] is True
    # Turned on, it is looked at again now; turned off, when it was due.
    assert await db.set_auto_update(tunnel_id, False)
    assert tunnel_id not in await _due()
    assert await db.set_auto_update(tunnel_id, True)
    assert (await _due())[tunnel_id]["helper_auto_update"] is True
    assert not await db.set_auto_update(str(uuid.uuid4()), True)


async def test_the_switch_puts_no_machine_ahead_of_one_waiting(machine, test_db_pool):
    await _due()
    waiting, _ = await machine()
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE ssh_tunnels SET helper_check_at = NOW() - INTERVAL '1 hour'"
            " WHERE tunnel_id = %s::uuid", (waiting,),
        )
    mine, _ = await machine()
    await db.settle(mine, again_in=HOUR, install="standalone", failed=False)
    # On already, so nothing changes.
    await db.set_auto_update(mine, True)
    assert list(await _due()) == [waiting]
    await db.settle(waiting, again_in=timedelta(minutes=-60), install="standalone", failed=False)
    await db.set_auto_update(mine, False)
    await db.set_auto_update(mine, True)
    assert list(await _due()) == [waiting, mine]


async def test_an_update_starts_only_while_the_machine_is_still_free_for_it(machine, test_db_pool):
    async def change(sql, *args):
        async with test_db_pool.connection() as conn:
            await conn.execute(sql, args)

    tunnel_id, ids = await machine()
    assert await db.may_update(tunnel_id, quiet=QUIET)
    await db.set_auto_update(tunnel_id, False)
    assert not await db.may_update(tunnel_id, quiet=QUIET)
    await db.set_auto_update(tunnel_id, True)
    await change("UPDATE computers SET last_activity_at = NOW() WHERE computer_id = %s::uuid", ids[0])
    assert not await db.may_update(tunnel_id, quiet=QUIET)
    # Reconnected to another machine.
    moved, ids = await machine()
    await change(
        "UPDATE computers SET provider_config = provider_config || %s::jsonb WHERE computer_id = %s::uuid",
        json.dumps({"tunnel": str(uuid.uuid4())}), ids[0],
    )
    assert not await db.may_update(moved, quiet=QUIET)
