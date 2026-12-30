"""A thread on a user's own machine that connects out through a tunnel and is
away, for the database tests of the work that waits for it."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest_asyncio


async def set_gateway(pool, *, started: timedelta, seen: timedelta | None) -> None:
    """The gateway's own row: started and last seen that long ago."""
    now = datetime.now(timezone.utc)
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO ssh_gateway_state (singleton, started_at, seen_at)"
            " VALUES (TRUE, %(started)s, %(seen)s) ON CONFLICT (singleton)"
            " DO UPDATE SET started_at = %(started)s, seen_at = %(seen)s",
            {"started": now - started, "seen": None if seen is None else now - seen},
        )


@pytest_asyncio.fixture(loop_scope="session")
async def settled_gateway(test_db_pool):
    """A gateway that has run long enough to judge its tunnels."""
    await set_gateway(test_db_pool, started=timedelta(hours=1), seen=timedelta(seconds=10))
    try:
        yield
    finally:
        async with test_db_pool.connection() as conn:
            await conn.execute("DELETE FROM ssh_gateway_state")


@pytest_asyncio.fixture(loop_scope="session")
async def machine(patched_get_db_connection, test_db_pool, settled_gateway):
    """A thread whose workspace runs on a machine that connects out through a
    tunnel; ``seen`` sets how long ago the gateway last saw it."""
    from src.server.database.computer import create_computer
    from src.server.database.conversation import create_thread
    from src.server.database.user import create_user
    from src.server.database.workspace import create_workspace

    user_id = f"away-test-{uuid.uuid4().hex[:12]}"
    await create_user(user_id=user_id, email=f"{user_id}@example.com", name="Test")
    workspace = await create_workspace(user_id=user_id, name="Away", status="running")
    workspace_id = str(workspace["workspace_id"])
    thread_id = str(uuid.uuid4())
    await create_thread(
        conversation_thread_id=thread_id, workspace_id=workspace_id, current_status="completed"
    )
    async with test_db_pool.connection() as conn:
        cur = await conn.execute(
            "INSERT INTO ssh_tunnels (user_id, public_key, fingerprint, paired_at,"
            " connected_at, disconnected_at, seen_at)"
            " VALUES (%s, 'ssh-ed25519 AAAA', %s, NOW(), NOW(), NOW(), NOW())"
            " RETURNING tunnel_id::text AS tunnel_id",
            (user_id, uuid.uuid4().hex),
        )
        tunnel_id = (await cur.fetchone())["tunnel_id"]
    computer = await create_computer(
        user_id,
        kind="ssh",
        name="mini",
        status="running",
        provider_ref="mini-1",
        provider_config={"tunnel": tunnel_id},
    )

    async def seen(ago: timedelta) -> None:
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE ssh_tunnels SET seen_at = %s, created_at = %s WHERE tunnel_id = %s",
                (datetime.now(timezone.utc) - ago, datetime.now(timezone.utc) - ago, tunnel_id),
            )

    try:
        yield SimpleNamespace(
            thread_id=thread_id, user_id=user_id, workspace_id=workspace_id,
            computer_id=str(computer["computer_id"]), tunnel_id=tunnel_id, seen=seen,
        )
    finally:
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "DELETE FROM conversation_threads WHERE workspace_id = %s", (workspace_id,)
            )
            await conn.execute("DELETE FROM automations WHERE user_id = %s", (user_id,))
            await conn.execute("DELETE FROM computers WHERE user_id = %s", (user_id,))
            await conn.execute("DELETE FROM ssh_tunnels WHERE user_id = %s", (user_id,))
            await conn.execute("DELETE FROM workspaces WHERE workspace_id = %s", (workspace_id,))
            await conn.execute("DELETE FROM users WHERE user_id = %s", (user_id,))
