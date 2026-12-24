"""Team and organization space rows against real PostgreSQL (migration 163):
made once however many requests ask at once, a folder no other team of the
organization holds, a name refreshed from the account, and the shapes the
table refuses."""

from __future__ import annotations

import asyncio
import uuid

import psycopg
import pytest

from src.server.database.drive import reads, spaces
from src.server.database.drive.reads import fetch

pytestmark = [
    pytest.mark.integration,
    pytest.mark.asyncio(loop_scope="session"),
    pytest.mark.usefixtures("patched_get_db_connection", "cleanup_tables"),
]


def _org() -> str:
    return f"org-{uuid.uuid4().hex[:12]}"


async def _settle(space_id: str) -> None:
    """Age the space's name past the time it stands before another member's
    account may change it."""
    await fetch(
        "UPDATE drive_spaces SET named_at = now() - interval '1 hour'"
        " WHERE space_id = %(id)s RETURNING 1",
        {"id": space_id},
    )


async def test_an_organizations_space_is_made_once_and_follows_its_name():
    org = _org()
    made = await asyncio.gather(*(spaces.org_space(org, "Acme") for _ in range(5)))
    assert len({s.space_id for s in made}) == 1
    first = made[0]
    assert (first.kind, first.folder, first.name, first.user_id) == ("org", "org", "Acme", None)
    await _settle(first.space_id)
    renamed = await spaces.org_space(org, "Acme Capital")
    assert (renamed.space_id, renamed.name, renamed.folder) == (first.space_id, "Acme Capital", "org")
    assert renamed.bytes_owner == f"drive-space-{first.space_id}"


async def test_a_teams_space_is_made_once():
    org = _org()
    made = await asyncio.gather(*(spaces.team_space(org, "t-1", "Research") for _ in range(5)))
    assert len({s.space_id for s in made}) == 1
    assert made[0].folder == "team-research"
    assert await spaces.team_by_folder(org, "team-research") == made[0]


async def test_a_folder_another_team_holds_takes_the_start_of_its_id():
    org = _org()
    first = await spaces.team_space(org, "aaaaaaaa-1", "Research")
    second = await spaces.team_space(org, "bbbbbbbb-2", "research!")
    assert (first.folder, second.folder) == ("team-research", "team-research.bbbbbb")
    # The same name in another organization takes the plain folder.
    other = await spaces.team_space(_org(), "bbbbbbbb-2", "Research")
    assert other.folder == "team-research"


async def test_a_renamed_team_moves_to_its_new_folder_and_frees_the_old():
    org = _org()
    team = await spaces.team_space(org, "t-1", "Alpha")
    await _settle(team.space_id)
    renamed = await spaces.team_space(org, "t-1", "Beta")
    assert (renamed.space_id, renamed.name, renamed.folder) == (team.space_id, "Beta", "team-beta")
    assert await spaces.team_by_folder(org, "team-alpha") is None
    taken = await spaces.team_space(org, "t-2", "Alpha")
    assert taken.folder == "team-alpha"
    # A rename onto a folder another team holds takes the suffixed one.
    await _settle(team.space_id)
    moved = await spaces.team_space(org, "t-1", "Alpha")
    assert moved.folder == "team-alpha.t-1"


async def test_a_name_stands_until_it_settles():
    """A member whose account still shows the old name lists right after
    another's renamed the team: the row keeps the new name."""
    org = _org()
    team = await spaces.team_space(org, "t-1", "Alpha")
    await _settle(team.space_id)
    await spaces.team_space(org, "t-1", "Beta")
    behind = await spaces.team_space(org, "t-1", "Alpha")
    assert (behind.name, behind.folder) == ("Beta", "team-beta")


async def test_the_pool_counts_only_the_organizations_spaces():
    org = _org()
    team = await spaces.team_space(org, "t-1", "Alpha")
    whole = await spaces.org_space(org, "Acme")
    await spaces.team_space(_org(), "t-1", "Alpha")
    await _held(team.space_id, 70, gone=20, released=5)
    assert await spaces.org_bytes(org) == {team.space_id: 45, whole.space_id: 0}


async def _held(space_id: str, held: int, *, gone: int = 0, released: int = 0) -> None:
    """Set the space's counters as a save and a delete would leave them."""
    await fetch(
        "UPDATE drive_spaces SET held_bytes = %(held)s, gone_bytes = %(gone)s,"
        " released_bytes = %(released)s WHERE space_id = %(id)s RETURNING 1",
        {"id": space_id, "held": held, "gone": gone, "released": released},
    )


async def test_the_organizations_bytes_are_read_by_index(db_conn, monkeypatch):
    """It runs on every write in a shared space, so it must not scan the
    table: with sequential scans off, the plan names the organization index."""
    seen = []

    async def recorded(sql, params, conn=None):
        seen.append((sql, params))
        return []

    monkeypatch.setattr(spaces, "fetch", recorded)
    await spaces.org_bytes(_org())
    (sql, params), = seen
    async with db_conn.transaction():
        await db_conn.execute("SET LOCAL enable_seqscan = off")
        cur = await db_conn.execute(f"EXPLAIN {sql}", params)
        plan = "\n".join(row["QUERY PLAN"] for row in await cur.fetchall())
    assert "ix_drive_spaces_org" in plan, plan


async def test_a_members_team_rows_are_read_at_once():
    org = _org()
    alpha = await spaces.team_space(org, "t-1", "Alpha")
    beta = await spaces.team_space(org, "t-2", "Beta")
    await spaces.team_space(_org(), "t-1", "Alpha")  # another organization's
    await spaces.org_space(org, "Acme")
    found = await spaces.team_spaces(org, ["t-1", "t-2", "t-9"])
    assert sorted(found, key=lambda s: s.team_id) == [alpha, beta]
    assert await spaces.team_spaces(org, []) == []


async def test_a_listing_reads_each_spaces_usage_and_cursor_as_alone():
    """One statement for many spaces answers what ``usage`` and ``cursor``
    answer for each alone, and leaves out an id no row names."""
    org = _org()
    team = await spaces.team_space(org, "t-1", "Alpha")
    whole = await spaces.org_space(org, "Acme")
    await _held(team.space_id, 70, gone=20, released=5)
    await fetch(
        "UPDATE drive_spaces SET change_seq = 12, entry_count = 4"
        " WHERE space_id = %(id)s RETURNING 1",
        {"id": team.space_id},
    )
    missing = str(uuid.uuid4())
    found = await reads.usages_and_cursors([team.space_id, whole.space_id, missing])
    assert found == {
        s: (*await reads.usage(s), await reads.cursor(s))
        for s in (team.space_id, whole.space_id)
    }
    assert found[team.space_id] == (45, 20, 4, 12)
    assert await reads.usages_and_cursors([]) == {}


async def test_teams_named_after_another_teams_fallbacks_still_find_a_folder():
    """No name's folder holds a dot, so a team named to sit on another's
    fallbacks takes none of them, and the last, the id's digest, is free."""
    org = _org()
    await spaces.team_space(org, "aaaaaa-1", "Research")
    for n, name in enumerate(["research.aaaaaa", "research aaaaaa-1", "research-aaaaaa"]):
        await spaces.team_space(org, f"squatter-{n}", name)
    second = await spaces.team_space(org, "aaaaaa-2", "Research")
    third = await spaces.team_space(org, "aaaaaa-3", "Research")
    assert second.folder == "team-research.aaaaaa"
    assert third.folder == spaces.team_folders("Research", "aaaaaa-3")[-1]
    assert await spaces.team_by_folder(org, third.folder) == third


async def test_teams_of_one_name_whose_ids_read_alike_each_find_a_folder():
    """Ids that differ only in punctuation have one slug, so the last
    folder is from the id as given and a third such team is still made."""
    org = _org()
    made = [await spaces.team_space(org, team_id, "Research") for team_id in ("a_b", "a-b", "a.b")]
    assert len({s.folder for s in made}) == 3
    assert made[0].folder == "team-research"


@pytest.mark.parametrize(
    "values",
    [
        "('org', NULL, NULL, NULL, 'org')",  # an org space with no organization
        "('team', NULL, 'o', NULL, 'team-x')",  # a team space with no team
        "('team', NULL, 'o', 't', 'org')",  # a team space outside team-
        "('org', NULL, 'o', 't', 'org')",  # an org space naming a team
    ],
)
async def test_the_table_refuses_a_space_of_no_shape(values, db_conn):
    with pytest.raises(psycopg.errors.CheckViolation):
        async with db_conn.transaction():
            await db_conn.execute(
                "INSERT INTO drive_spaces (kind, user_id, org_id, team_id, folder)"
                f" VALUES {values}"
            )
