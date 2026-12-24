"""A shared workspace's team against real PostgreSQL.

The rule for who reaches a workspace lives in Python for one workspace and
in SQL for lists; across every mix of listed, open to everyone and the team
named, the list returns exactly the workspaces the Python rule says. Naming
a team closes the workspace to everyone and opening it clears the team, and
the count of workspaces naming a team leaves out deleted ones and other
organizations.
"""

from __future__ import annotations

import itertools
import uuid

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

ORG = "org-team-db"
CALLER = "sw-team-caller"
CREATOR = "sw-team-creator"
TEAM, OTHER = "team-semis", "team-macro"


async def _workspace(cur, *, listed: bool, everyone: bool, team: str | None, org: str = ORG) -> str:
    ws = uuid.uuid4()
    holder = f"shared-{ws}"
    await cur.execute("INSERT INTO users (user_id, auth_provider) VALUES (%s, 'shared_workspace')", (holder,))
    await cur.execute(
        "INSERT INTO workspaces (workspace_id, user_id, name, status) VALUES (%s, %s, %s, 'running')",
        (ws, holder, str(ws)[:8]),
    )
    await cur.execute(
        "INSERT INTO shared_workspaces (workspace_id, holder_id, org_id, everyone, everyone_since,"
        " created_by) VALUES (%s, %s, %s, %s, CASE WHEN %s THEN now() END, %s)",
        (ws, holder, org, everyone, everyone, CREATOR),
    )
    if team:
        await cur.execute(
            "INSERT INTO shared_workspace_teams(workspace_id, team_id, position) VALUES (%s, %s, 1)",
            (ws, team),
        )
    await cur.execute(
        "INSERT INTO shared_workspace_members (workspace_id, user_id, role, added_by) VALUES (%s, %s, 'manager', %s)",
        (ws, CREATOR, CREATOR),
    )
    if listed:
        await cur.execute(
            "INSERT INTO shared_workspace_members (workspace_id, user_id, role, added_by) VALUES (%s, %s, 'member', %s)",
            (ws, CALLER, CREATOR),
        )
    return str(ws)


async def _seed_users(cur) -> None:
    for uid in (CALLER, CREATOR):
        await cur.execute("INSERT INTO users (user_id, name) VALUES (%s, %s)", (uid, uid))


async def test_the_list_returns_exactly_what_the_rule_says(patched_get_db_connection, cleanup_tables):
    from src.server.database import shared_workspaces as db

    mixes = [
        (listed, everyone, team)
        for listed, everyone, team in itertools.product((False, True), (False, True), (None, TEAM, OTHER))
        if not (everyone and team)
    ]
    async with patched_get_db_connection() as conn, conn.cursor() as cur:
        await _seed_users(cur)
        made = {mix: await _workspace(cur, listed=mix[0], everyone=mix[1], team=mix[2]) for mix in mixes}
        # Another organization's workspace naming the same team reaches no one here.
        await _workspace(cur, listed=True, everyone=True, team=None, org="org-elsewhere")

    for teams_in in ((), (TEAM,), (TEAM, OTHER)):
        rows = await db.list_for_member(CALLER, ORG, frozenset(teams_in))
        got = {row.workspace_id: role for row, role in rows}
        want = {
            ws for (listed, _, _), ws in made.items()
            if db.reaches(await db.get_shared_workspace(ws), "member" if listed else None, frozenset(teams_in))
        }
        assert set(got) == want, teams_in
        assert {ws for ws, role in got.items() if role == "member"} == {
            ws for (listed, _, _), ws in made.items() if listed
        }
        with_unread = await db.list_with_unread(CALLER, ORG, frozenset(teams_in))
        assert {row.workspace_id for row, _, _ in with_unread} == want


async def test_naming_a_team_and_opening_to_everyone_exclude_each_other(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import shared_workspaces as db

    async with patched_get_db_connection() as conn, conn.cursor() as cur:
        await _seed_users(cur)
        ws = await _workspace(cur, listed=False, everyone=True, team=None)

    async def since():
        async with patched_get_db_connection() as conn, conn.cursor() as cur:
            await cur.execute(
                "SELECT team_id, added_at FROM shared_workspace_teams WHERE workspace_id = %s", (ws,)
            )
            return {r["team_id"]: r["added_at"] for r in await cur.fetchall()}

    await db.set_audience(ws, everyone=False, team_ids=(TEAM,), by=CREATOR, expected=0)
    first = await since()
    await db.set_audience(ws, everyone=False, team_ids=(OTHER, TEAM), by=CREATOR, expected=1)
    both = await since()
    assert both[TEAM] == first[TEAM] < both[OTHER]
    assert (await db.get_shared_workspace(ws)).team_ids == (OTHER, TEAM)
    with pytest.raises(db.AccessChanged):
        await db.set_audience(ws, everyone=True, by=CREATOR, expected=1)
    assert await since() == both
    await db.set_audience(ws, everyone=True, by=CREATOR, expected=2)
    row = await db.get_shared_workspace(ws)
    assert row.everyone and not row.team_ids and not await since()


async def test_the_count_of_workspaces_naming_a_team(patched_get_db_connection, cleanup_tables):
    from src.server.database import shared_workspaces as db

    async with patched_get_db_connection() as conn, conn.cursor() as cur:
        await _seed_users(cur)
        first = await _workspace(cur, listed=False, everyone=False, team=TEAM)
        await _workspace(cur, listed=False, everyone=False, team=TEAM)
        await _workspace(cur, listed=False, everyone=False, team=TEAM, org="org-elsewhere")
        await _workspace(cur, listed=False, everyone=False, team=OTHER)

    assert await db.count_naming_team(ORG, TEAM) == 2
    assert await db.count_naming_team("org-elsewhere", TEAM) == 1
    assert await db.count_naming_team(ORG, "team-none") == 0

    async with patched_get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute("UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", (first,))
    assert await db.count_naming_team(ORG, TEAM) == 1


async def test_whoever_started_its_threads_is_read_latest_first(patched_get_db_connection, cleanup_tables):
    """The people a holder's grants may be read through past its rows: each
    once, the latest to start a thread first, as many as asked."""
    from src.server.database import shared_workspaces as db

    async with patched_get_db_connection() as conn, conn.cursor() as cur:
        await _seed_users(cur)
        ws = await _workspace(cur, listed=False, everyone=True, team=None)
        for index, (who, ago) in enumerate(
            [(CREATOR, "3 days"), (CALLER, "2 days"), (CREATOR, "1 day"), (None, "1 hour")]
        ):
            await cur.execute(
                "INSERT INTO conversation_threads"
                " (conversation_thread_id, workspace_id, current_status, thread_index, created_by,"
                "  created_at)"
                " VALUES (%s, %s, 'completed', %s, %s, NOW() - %s::interval)",
                (uuid.uuid4(), ws, index, who, ago),
            )

    assert await db.thread_starters(ws, 5) == [CREATOR, CALLER]
    assert await db.thread_starters(ws, 1) == [CREATOR]


async def test_secondary_team_reaches_and_counts_until_removed(patched_get_db_connection, cleanup_tables):
    from src.server.database import shared_workspaces as db

    async with patched_get_db_connection() as conn, conn.cursor() as cur:
        await _seed_users(cur)
        ws = await _workspace(cur, listed=False, everyone=False, team=TEAM)

    await db.set_audience(ws, everyone=False, team_ids=(TEAM, OTHER), by=CREATOR, expected=0)
    assert (await db.get_shared_workspace(ws)).team_ids == (TEAM, OTHER)
    assert await db.count_naming_team(ORG, OTHER) == 1
    assert db.reaches(await db.get_shared_workspace(ws), None, (OTHER,))
    for team_ids in [(TEAM,), (OTHER,), (TEAM, OTHER)]:
        assert [row.workspace_id for row, _ in await db.list_for_member(CALLER, ORG, team_ids)] == [ws]
        assert [row.workspace_id for row, _, _ in await db.list_with_unread(CALLER, ORG, team_ids)] == [ws]

    await db.set_audience(ws, everyone=False, team_ids=(TEAM,), by=CREATOR, expected=1)
    assert not await db.list_for_member(CALLER, ORG, (OTHER,))
    await db.set_audience(ws, everyone=False, team_ids=(TEAM, OTHER), by=CREATOR, expected=2)
    await db.set_audience(ws, everyone=True, by=CREATOR, expected=3)
    after = await db.get_shared_workspace(ws)
    assert after.everyone and not after.team_ids
    assert not await db.count_naming_team(ORG, OTHER)


async def test_gallery_caps_each_preview_and_counts_every_member(patched_get_db_connection, cleanup_tables):
    from src.server.database import shared_workspaces as db

    async with patched_get_db_connection() as conn, conn.cursor() as cur:
        await _seed_users(cur)
        big = await _workspace(cur, listed=True, everyone=False, team=TEAM)
        small = await _workspace(cur, listed=False, everyone=True, team=None)
        people = {f"member-{i}": "member" for i in range(6)}
        await cur.executemany("INSERT INTO users(user_id) VALUES (%s)", [(uid,) for uid in people])
        await db.edit_members(cur, big, CREATOR, people, {})

    cards = await db.card_people([big, small])
    assert cards[big]["total"] == 8 and len(cards[big]["avatars"]) == 4
    assert cards[big]["avatars"][0]["user_id"] == CREATOR
    assert cards[big]["managers"] == [CREATOR]
    assert cards[small]["total"] == len(cards[small]["avatars"]) == 1
