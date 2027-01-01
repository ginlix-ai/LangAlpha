"""Ordered teams survive the transition from the single workspace baseline."""

import uuid

import psycopg
import pytest

from tests.integration.migration_support import alembic_run

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_175_round_trip(scratch):
    await alembic_run(scratch, "upgrade", "174")
    ws = uuid.uuid4()
    holder = f"shared-{ws}"
    async with await psycopg.AsyncConnection.connect(scratch) as conn:
        await conn.execute("INSERT INTO users (user_id) VALUES ('u-175')")
        await conn.execute("INSERT INTO users (user_id, auth_provider) VALUES (%s, 'shared_workspace')", (holder,))
        await conn.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name, status) VALUES (%s, %s, 'Desk', 'running')",
            (ws, holder),
        )
        cur = await conn.execute(
            "INSERT INTO shared_workspaces (workspace_id, holder_id, org_id, created_by, team_id,"
            " team_since) VALUES (%s, %s, 'org', 'u-175', 'b', now())"
            " RETURNING team_since",
            (ws, holder),
        )
        (since,) = await cur.fetchone()

    async def check_upgrade():
        await alembic_run(scratch, "upgrade", "175")
        async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as conn:
            rows = await conn.execute("SELECT team_id, added_at FROM shared_workspace_teams ORDER BY position")
            assert await rows.fetchall() == [("b", since)]
            with pytest.raises(psycopg.errors.ForeignKeyViolation):
                await conn.execute("UPDATE shared_workspaces SET everyone = true, everyone_since = now()")

    await check_upgrade()
    async with await psycopg.AsyncConnection.connect(scratch) as conn:
        await conn.execute(
            "INSERT INTO shared_workspace_teams (workspace_id, team_id, position) VALUES (%s, 'a', 2)", (ws,)
        )
    await alembic_run(scratch, "downgrade", "174")
    async with await psycopg.AsyncConnection.connect(scratch) as conn:
        row = await conn.execute("SELECT team_id, team_since FROM shared_workspaces")
        assert await row.fetchone() == ("b", since)
    await check_upgrade()
