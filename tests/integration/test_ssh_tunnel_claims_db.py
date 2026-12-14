"""The tunnel claims, against real Postgres.

A claim stamps ``swept_at``, and a fresh stamp refuses every pairing of the
machine while a take-off may be running its uninstall. So a claim may take
only a tunnel that a take-off or a forget follows at once: one it would leave
on its machine has to stay unstamped, or the pairing it was left for is
refused as if the tunnel were going.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio

from src.server.database import ssh_tunnels as db

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

USER = "test-user-ssh-tunnels"
COMPUTER = "0b7f8a52-3c1e-4d2b-9a6f-5e4d3c2b1a09"
DAY = timedelta(days=1)
GIVE_UP_AFTER = timedelta(days=30)


@pytest_asyncio.fixture(loop_scope="session")
async def tunnels(patched_get_db_connection, test_db_pool):
    yield
    async with test_db_pool.connection() as conn:
        await conn.execute("DELETE FROM ssh_tunnels WHERE user_id = %s", (USER,))


async def _tunnel(test_db_pool, *, login: bool = True, **at: timedelta) -> str:
    """A tunnel of USER's; each of ``at`` is a timestamp column, that long ago."""
    now = datetime.now(timezone.utc)
    cols = {"paired_at": now, **{k: now - v for k, v in at.items()}}
    if login:
        cols.update(username="dev", host_key="ssh-ed25519 AAAA")
    names = ", ".join(cols)
    async with test_db_pool.connection() as conn:
        cur = await conn.execute(
            f"INSERT INTO ssh_tunnels (user_id, public_key, fingerprint, {names}) "
            f"VALUES (%s, 'ssh-ed25519 AAAA', %s, {', '.join(['%s'] * len(cols))}) "
            "RETURNING tunnel_id::text AS tunnel_id",
            (USER, uuid.uuid4().hex, *cols.values()),
        )
        return (await cur.fetchone())["tunnel_id"]


async def _release(tunnel_id: str, made_ago: timedelta | None):
    made_at = None if made_ago is None else datetime.now(timezone.utc) - made_ago
    return await db.claim_released_tunnel(
        tunnel_id,
        retry_after=db.TAKE_OFF_WINDOW,
        computer_id=COMPUTER,
        made_at=made_at,
        paired_within=DAY,
    )


async def _sweep() -> set[str]:
    rows = await db.claim_unused_tunnels(
        paired_before=DAY,
        retry_after=timedelta(hours=1),
        give_up_after=GIVE_UP_AFTER,
        limit=25,
    )
    return {row["tunnel_id"] for row in rows}


async def test_a_release_leaves_a_tunnel_paired_again_for_a_new_computer(
    tunnels, test_db_pool
):
    tunnel_id = await _tunnel(test_db_pool)

    assert await _release(tunnel_id, made_ago=timedelta(hours=1)) is None
    assert await db.renew_tunnel(USER, tunnel_id, paired_for=None) is True


async def test_a_release_takes_a_tunnel_its_own_reconnect_paired_again(
    tunnels, test_db_pool
):
    """A Reconnect pairs the same tunnel again for the computer it serves,
    which its removal then wants gone at once, not after the sweep's day."""
    reconnected = await _tunnel(test_db_pool, paired_at=timedelta(hours=2))
    assert await db.renew_tunnel(USER, reconnected, paired_for=COMPUTER) is True
    assert await _release(reconnected, made_ago=timedelta(hours=3)) is not None

    # A pairing for a computer still to be made, after the Reconnect, wants
    # the machine's service again.
    paired_after = await _tunnel(test_db_pool, paired_at=timedelta(hours=2))
    assert await db.renew_tunnel(USER, paired_after, paired_for=COMPUTER) is True
    row = await db.upsert_tunnel(
        USER,
        public_key="ssh-ed25519 AAAA",
        fingerprint=(await db.get_tunnel(paired_after))["fingerprint"],
        hostname="box",
        paired_for=None,
    )
    assert row is not None
    assert await _release(paired_after, made_ago=timedelta(hours=3)) is None


async def test_a_release_takes_a_shared_tunnel_a_removed_siblings_reconnect_paired(
    tunnels, test_db_pool
):
    """Two computers share a tunnel; one reconnects and is then removed,
    leaving the other on it. Removing the other takes the tunnel at once:
    the Reconnect's computer is gone, so its pairing wants nothing more. A
    Reconnect for a computer still live, moving it onto the tunnel, keeps
    it."""
    from src.server.database.computer import create_computer
    from src.server.database.user import create_user

    owner = f"tunnel-claims-{uuid.uuid4().hex[:12]}"
    await create_user(user_id=owner, email=f"{owner}@example.com", name="Test")
    shared = await _tunnel(test_db_pool, paired_at=timedelta(hours=4))

    async def computer(tunnel_id: str) -> str:
        row = await create_computer(
            owner,
            kind="ssh",
            name=f"m-{uuid.uuid4().hex[:6]}",
            status="stopped",
            provider_config={"tunnel": tunnel_id},
        )
        return str(row["computer_id"])

    async def remove(computer_id: str) -> None:
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE computers SET status = 'deleted' WHERE computer_id = %s",
                (computer_id,),
            )

    async def release(computer_id: str):
        return await db.claim_released_tunnel(
            shared,
            retry_after=db.TAKE_OFF_WINDOW,
            computer_id=computer_id,
            made_at=datetime.now(timezone.utc) - timedelta(hours=3),
            paired_within=DAY,
        )

    try:
        x, z = await computer(shared), await computer(shared)
        assert await db.renew_tunnel(USER, shared, paired_for=x) is True
        await remove(x)
        assert await release(x) is None  # z still names it
        await remove(z)
        assert await release(z) is not None

        # A live computer reconnecting onto the tunnel from another one.
        elsewhere = await _tunnel(test_db_pool)
        moving = await computer(elsewhere)
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE ssh_tunnels SET swept_at = NULL WHERE tunnel_id = %s", (shared,)
            )
        assert await db.renew_tunnel(USER, shared, paired_for=moving) is True
        assert await release(z) is None
    finally:
        async with test_db_pool.connection() as conn:
            await conn.execute("DELETE FROM computers WHERE user_id = %s", (owner,))


async def test_a_reconnect_keeps_a_pairing_for_a_new_computer_on_the_tunnel(
    tunnels, test_db_pool
):
    """A pairing for a new computer, then a Reconnect of a computer already
    on the machine: removing the reconnected one leaves the tunnel for the
    add to come. A Reconnect with no such pairing since its computer was
    made still has the tunnel taken at its removal."""
    from src.server.database.computer import create_computer
    from src.server.database.user import create_user

    owner = f"tunnel-claims-{uuid.uuid4().hex[:12]}"
    await create_user(user_id=owner, email=f"{owner}@example.com", name="Test")

    async def computer(tunnel_id: str) -> dict:
        return await create_computer(
            owner,
            kind="ssh",
            name=f"m-{uuid.uuid4().hex[:6]}",
            status="stopped",
            provider_config={"tunnel": tunnel_id},
        )

    async def remove_and_release(row: dict, tunnel_id: str):
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE computers SET status = 'deleted' WHERE computer_id = %s",
                (row["computer_id"],),
            )
        return await db.claim_released_tunnel(
            tunnel_id,
            retry_after=db.TAKE_OFF_WINDOW,
            computer_id=str(row["computer_id"]),
            made_at=row["created_at"],
            paired_within=DAY,
        )

    async def paired_for(tunnel_id: str):
        async with test_db_pool.connection() as conn:
            cur = await conn.execute(
                "SELECT paired_for::text AS paired_for FROM ssh_tunnels"
                " WHERE tunnel_id = %s",
                (tunnel_id,),
            )
            return (await cur.fetchone())["paired_for"]

    try:
        pending = await _tunnel(test_db_pool, paired_at=timedelta(hours=4))
        a = await computer(pending)
        assert await db.renew_tunnel(USER, pending, paired_for=None) is True
        assert (
            await db.renew_tunnel(USER, pending, paired_for=str(a["computer_id"]))
            is True
        )
        assert await paired_for(pending) is None
        # The same pairing again, as a Reconnect whose machine sends its key.
        row = await db.upsert_tunnel(
            USER,
            public_key="ssh-ed25519 AAAA",
            fingerprint=(await db.get_tunnel(pending))["fingerprint"],
            hostname="box",
            paired_for=str(a["computer_id"]),
        )
        assert row is not None
        assert await paired_for(pending) is None
        assert await remove_and_release(a, pending) is None

        # Its own create renewed the tunnel before the computer was made.
        own = await _tunnel(test_db_pool, paired_at=timedelta(hours=4))
        b = await computer(own)
        assert (
            await db.renew_tunnel(USER, own, paired_for=str(b["computer_id"])) is True
        )
        assert await paired_for(own) == str(b["computer_id"])
        assert await remove_and_release(b, own) is not None
    finally:
        async with test_db_pool.connection() as conn:
            await conn.execute("DELETE FROM computers WHERE user_id = %s", (owner,))


async def test_a_release_takes_a_tunnel_not_paired_since_its_computer(
    tunnels, test_db_pool
):
    tunnel_id = await _tunnel(test_db_pool, paired_at=timedelta(hours=2))
    assert await _release(tunnel_id, made_ago=timedelta(hours=1)) is not None
    assert await db.renew_tunnel(USER, tunnel_id, paired_for=None) is False

    unknown_age = await _tunnel(test_db_pool)
    assert await _release(unknown_age, made_ago=None) is not None


async def test_a_release_after_the_sweep_claimed_it_leaves_it_to_the_sweep(
    tunnels, test_db_pool
):
    swept = await _tunnel(test_db_pool, login=False, paired_at=2 * DAY)
    paired_again = await _tunnel(test_db_pool)

    assert swept in await _sweep()

    assert await _release(swept, made_ago=3 * DAY) is None
    assert await db.taken_off_elsewhere(swept, within=db.TAKE_OFF_WINDOW) is True
    assert await _release(paired_again, made_ago=timedelta(hours=1)) is None
    assert (
        await db.taken_off_elsewhere(paired_again, within=db.TAKE_OFF_WINDOW) is False
    )


async def test_the_sweep_leaves_a_machine_away_less_than_its_give_up(
    tunnels, test_db_pool
):
    away = dict(
        paired_at=2 * DAY, connected_at=2 * DAY, disconnected_at=DAY, seen_at=DAY
    )
    resting = await _tunnel(test_db_pool, **away)
    given_up = await _tunnel(
        test_db_pool, **away | {"disconnected_at": 40 * DAY, "seen_at": 40 * DAY}
    )
    live = await _tunnel(
        test_db_pool,
        paired_at=2 * DAY,
        connected_at=timedelta(hours=1),
        seen_at=timedelta(0),
    )
    no_login = await _tunnel(test_db_pool, login=False, paired_at=2 * DAY)

    claimed = await _sweep()

    assert resting not in claimed
    assert {given_up, live, no_login} <= claimed
    assert await db.renew_tunnel(USER, resting, paired_for=None) is True


async def test_pairings_at_once_stop_at_the_cap(tunnels, test_db_pool):
    for _ in range(db.MAX_TUNNELS_PER_USER - 1):
        await _tunnel(test_db_pool)

    # Warm the pool, so each pairing below holds its own connection at once.
    async def hold():
        async with test_db_pool.connection():
            await asyncio.sleep(0.2)

    await asyncio.gather(*(hold() for _ in range(test_db_pool.max_size)))

    async def pair():
        try:
            return await db.upsert_tunnel(
                USER,
                public_key="ssh-ed25519 AAAA",
                fingerprint=uuid.uuid4().hex,
                hostname="box",
                paired_for=None,
            )
        except db.TooManyTunnels:
            return None

    made = await asyncio.gather(*(pair() for _ in range(test_db_pool.max_size)))

    assert sum(row is not None for row in made) == 1
    async with test_db_pool.connection() as conn:
        cur = await conn.execute(
            "SELECT count(*) AS held FROM ssh_tunnels WHERE user_id = %s", (USER,)
        )
        assert (await cur.fetchone())["held"] == db.MAX_TUNNELS_PER_USER
