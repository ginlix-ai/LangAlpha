"""What a machine ends with after its owner changes its limits, and after it
connects again, against real Postgres.

The choice is one row's, read and written under its lock, while the machine is
given it over a connection that can break at any point. The machine here is a
stand-in that remembers what it was last given.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import psycopg
import pytest
import pytest_asyncio

from src.server.contracts.computer_errors import ComputerBusyError
from src.server.database import ssh_tunnel_limits as db
from src.server.database.computer import create_computer, get_computer, record_machine_facts
from src.server.database.computer_root import repoint_computer_machine
from src.server.database.session_lock import try_own_session_lock
from src.server.models.computer_ssh import ComputerLimits
from src.server.services import computer_limits

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]
GB = 1024**3


class _Machine:
    """Answers with what it was given, unless it takes none or is *gone*."""

    def __init__(self):
        self.has = (0, 0)
        self.given = 0
        self.refuses = self.gone = False
        self.slow = 0.0

    async def run_on_machine(self, script, *, timeout):
        asked = re.match(r"\nmemory=(\d+) cores=(\d+)\n", script)
        if not asked:
            return ""
        if self.gone:
            raise OSError("connection lost")
        await asyncio.sleep(self.slow)
        memory, cores = map(int, asked.groups())
        if self.refuses and cores:
            return "refused=systemd"
        self.has, self.given = (memory, cores), self.given + 1
        return f"memory={memory * GB or 'max'}\ncpu={cores * 100000 or 'max'} 100000"


@pytest_asyncio.fixture(loop_scope="session")
async def box(patched_get_db_connection, test_db_pool):
    from src.server.database.user import create_user

    user_id = f"limits-{uuid.uuid4().hex[:12]}"
    await create_user(user_id=user_id, email=f"{user_id}@example.com", name="Test")

    async def tunnel() -> str:
        async with test_db_pool.connection() as conn:
            cur = await conn.execute(
                "INSERT INTO ssh_tunnels (user_id, public_key, fingerprint, paired_at,"
                " connected_at, seen_at)"
                " VALUES (%s, 'ssh-ed25519 AAAA', %s, NOW(), NOW(), NOW())"
                " RETURNING tunnel_id::text AS tunnel_id",
                (user_id, uuid.uuid4().hex),
            )
            return (await cur.fetchone())["tunnel_id"]

    async def computer(tunnel_id: str, **target) -> dict:
        return await create_computer(
            user_id, kind="ssh", name=uuid.uuid4().hex[:8], status="stopped", provider_ref=uuid.uuid4().hex,
            provider_config={"tunnel": tunnel_id, "helper": True, "os": "Linux", **target},
        )

    async def connects(tunnel_id: str) -> None:
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE ssh_tunnels SET connected_at = clock_timestamp() WHERE tunnel_id = %s", (tunnel_id,)
            )

    async def a_pass() -> None:
        await computer_limits.settle_due()
        await asyncio.gather(*computer_limits._settling)

    machine = _Machine()

    @asynccontextmanager
    async def machine_of(row):
        yield machine

    tunnel_id = await tunnel()
    with (
        patch.object(computer_limits, "_machine_of", machine_of),
        patch.object(computer_limits, "throttle", AsyncMock(return_value=True)),
    ):
        yield SimpleNamespace(
            user_id=user_id, tunnel_id=tunnel_id, tunnel=tunnel, computer=computer,
            row=await computer(tunnel_id), machine=machine, connects=connects, a_pass=a_pass,
            kept=lambda tid=tunnel_id: _kept(tid),
        )
    async with test_db_pool.connection() as conn:
        await conn.execute("DELETE FROM computers WHERE user_id = %s", (user_id,))
        await conn.execute("DELETE FROM ssh_tunnels WHERE user_id = %s", (user_id,))


async def _kept(tunnel_id: str) -> ComputerLimits:
    return computer_limits.kept(await db.get_limits(tunnel_id))


async def test_a_change_leaves_the_other_limit_and_two_at_once_both_hold(box):
    box.machine.slow = 0.1
    second = await box.computer(box.tunnel_id)
    await asyncio.gather(
        computer_limits.change(box.row, {"memory_gb": 8}),
        computer_limits.change(second, {"cores": 4}),
    )
    assert box.machine.has == (8, 4)
    assert await box.kept() == ComputerLimits(memory_gb=8, cores=4)


async def test_a_machine_is_given_them_once_on_each_connection_none_included(box):
    await box.a_pass()
    assert box.machine.given == 1
    await computer_limits.change(box.row, {"memory_gb": 8})
    await box.a_pass()
    assert box.machine.given == 2

    # Its helper installed anew has none.
    box.machine.has = (0, 0)
    await box.connects(box.tunnel_id)
    await box.a_pass()
    assert box.machine.has == (8, 0)

    # Left with some by an earlier pairing, and its owner chose none.
    await computer_limits.change(box.row, {"memory_gb": None})
    box.machine.has = (8, 0)
    await box.connects(box.tunnel_id)
    await box.a_pass()
    assert box.machine.has == (0, 0)


async def test_a_refusal_keeps_what_it_had(box):
    await computer_limits.change(box.row, {"memory_gb": 8})
    box.machine.refuses = True
    with pytest.raises(computer_limits.LimitsRefused):
        await computer_limits.change(box.row, {"cores": 4})
    assert box.machine.has == (8, 0)
    assert await box.kept() == ComputerLimits(memory_gb=8)


async def test_a_change_cut_off_is_settled_to_the_kept_ones(box):
    """The machine may have taken what its answer never said."""
    await computer_limits.change(box.row, {"memory_gb": 8})
    box.machine.gone = True
    with pytest.raises(OSError):
        await computer_limits.change(box.row, {"memory_gb": 2})
    box.machine.gone, box.machine.has = False, (2, 0)
    await box.a_pass()
    assert box.machine.has == (8, 0)
    assert await box.kept() == ComputerLimits(memory_gb=8)


async def test_a_change_that_lost_its_lock_saves_nothing(box, test_db_pool):
    """Another may have changed them since, and is the one that knows."""
    box.machine.slow = 1.0
    changing = asyncio.create_task(computer_limits.change(box.row, {"memory_gb": 4}))
    await asyncio.sleep(0.5)
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_locks"
            " WHERE locktype = 'advisory' AND objsubid = 1"
            " AND (classid::bigint << 32) | objid::bigint = hashtextextended(%s, 0)",
            (computer_limits._lock_key(box.tunnel_id),),
        )
    box.machine.slow = 0.0
    await computer_limits.change(box.row, {"memory_gb": 12})
    with pytest.raises(psycopg.OperationalError):
        await changing
    assert await box.kept() == ComputerLimits(memory_gb=12)


async def test_a_change_waits_its_turn_and_says_so_when_it_never_comes(box, monkeypatch):
    monkeypatch.setattr(computer_limits, "_LOCK_WAIT_S", 0.2)
    async with try_own_session_lock(computer_limits._lock_key(box.tunnel_id)) as alone:
        assert alone
        with pytest.raises(ComputerBusyError):
            await computer_limits.change(box.row, {"cores": 2})
    assert box.machine.given == 0


async def test_only_a_connected_linux_helper_is_due(box, test_db_pool):
    mac, plain = await box.tunnel(), await box.tunnel()
    await box.computer(mac, os="Darwin")
    await box.computer(plain, helper=False)
    assert [r["provider_config"]["tunnel"] for r in await db.unsettled_machines(25)] == [box.tunnel_id]
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE ssh_tunnels SET seen_at = NOW() - interval '1 hour' WHERE tunnel_id = %s", (box.tunnel_id,)
        )
    assert await db.unsettled_machines(25) == []


@pytest.mark.parametrize("taken", [False, True])
async def test_paired_again_it_keeps_them_unless_another_computer_is_there(box, taken):
    await computer_limits.change(box.row, {"memory_gb": 8})
    new = await box.tunnel()
    if taken:
        await box.computer(new)
    was = box.row["provider_config"]
    assert await repoint_computer_machine(
        str(box.row["computer_id"]), provider_config={**was, "tunnel": new}, expected_provider_config=was
    )
    assert await box.kept(new) == (ComputerLimits() if taken else ComputerLimits(memory_gb=8))


async def test_a_machines_size_is_every_computers_on_it_and_told_once(box):
    second = str((await box.computer(box.tunnel_id))["computer_id"])
    facts = {"machine": {"cores": 8}}
    assert await record_machine_facts(str(box.row["computer_id"]), facts) == box.user_id
    assert (await get_computer(second))["config"]["machine"] == {"cores": 8}
    assert await record_machine_facts(second, facts) is None


async def test_machines_reached_directly_share_nothing(box):
    direct = [str((await box.computer(""))["computer_id"]) for _ in range(2)]
    await record_machine_facts(direct[0], {"machine": {"cores": 8}})
    assert "machine" not in ((await get_computer(direct[1]))["config"] or {})
