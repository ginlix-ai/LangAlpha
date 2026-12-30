"""What may be on a person's list of files others share with them, against a
real Postgres (migration 186): a team's with no row of theirs, any other once
opened, none they removed, and only what a link still shows."""

# The ``space`` fixture comes from drive_helpers; each test takes it by name.
# ruff: noqa: F811

from __future__ import annotations

import hashlib

import pytest
import pytest_asyncio

from src.server.database import artifacts
from src.server.database import shared_with_me as rows
from src.server.database.artifacts import ReadBasis, Shown, VersionFile
from src.server.database.drive import trash as trash_rows
from src.server.database.drive import writes
from src.server.database.user import create_user
from tests.integration.drive_helpers import LIMITS, person_of, save_text, space  # noqa: F401

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

READER = "test-user-integration-reader"
TEAM = {"audience": "organization", "team_id": "t-1"}
ORG = {"audience": "organization", "team_id": None}
ANYONE = {"audience": None, "team_id": None}


@pytest_asyncio.fixture(loop_scope="session")
async def reader(seed_user):
    await create_user(user_id=READER, email="reader@example.com", name="Reader")
    return READER


async def _publish(owner: str, link, body: bytes = b"one"):
    await artifacts.publish_version(
        user_id=owner, artifact_id=link.artifact_id, read=ReadBasis.of(link), shown=Shown.of(link),
        files=[VersionFile(link.path, hashlib.sha256(body).hexdigest(), len(body), "text/markdown", body)],
        title=None, label=None, keep_updated=None, loaded_files=[], left_out_files=[],
    )


async def _shared(space, path: str, audience: dict):
    entry = await save_text(space, path, path)
    link = await artifacts.ensure_drive_link(entry.entry_id, **audience)
    await _publish(space.bytes_owner, link)
    return await artifacts.find_drive_link(entry_id=entry.entry_id)


async def _listed(user_id: str, *, teams=("t-1",), spaces=(), after=None, limit=50):
    return await rows.candidates(
        user_id, team_ids=teams, reached_spaces=spaces, after=after, limit=limit
    )


async def _codes(user_id: str, **asked) -> list[str]:
    return [f.code for f in await _listed(user_id, **asked)]


async def test_a_teams_file_is_there_unopened_and_a_wider_one_once_opened(space, reader):
    team = await _shared(space, "notes/team.md", TEAM)
    org = await _shared(space, "notes/org.md", ORG)
    public = await _shared(space, "public.md", ANYONE)
    [only] = await _listed(reader)
    assert (only.code, only.name, only.owner_id) == (team.code, "team.md", space.user_id)
    assert (only.audience, only.audience_team_id, only.opened_at) == ("organization", "t-1", None)
    # Nobody's team: nothing is there on its own.
    assert await _codes(reader, teams=()) == []

    for link in (org, public, team):
        await rows.opened(reader, link.code)
    # The last published first.
    seen = await _listed(reader)
    assert [f.code for f in seen] == [public.code, org.code, team.code]
    assert all(f.opened_at for f in seen)
    assert await _codes(reader, limit=2) == [public.code, org.code]


async def test_the_list_is_read_a_page_at_a_time_in_one_order(space, reader, db_conn):
    codes = {(await _shared(space, f"{n}.md", TEAM)).code for n in range(5)}
    # Three published at one moment: the code tells them apart.
    await db_conn.execute(
        "UPDATE artifact_versions v SET published_at = '2026-01-01' FROM share_links l"
        " WHERE l.artifact_id = v.artifact_id AND l.code = ANY(%s)",
        (sorted(codes)[1:4],),
    )
    whole = await _listed(reader)
    paged, after = [], None
    while page := await _listed(reader, after=after, limit=2):
        paged += page
        after = page[-1]
    assert paged == whole and {f.code for f in paged} == codes


async def test_a_new_version_brings_a_file_to_the_top(space, reader):
    first, second = await _shared(space, "a.md", TEAM), await _shared(space, "b.md", TEAM)
    assert await _codes(reader) == [second.code, first.code]
    await _publish(space.bytes_owner, first, b"two")
    assert await _codes(reader) == [first.code, second.code]


async def test_a_removed_file_stays_off_until_it_is_opened_again(space, reader):
    team, public = await _shared(space, "a.md", TEAM), await _shared(space, "b.md", ANYONE)
    await rows.opened(reader, public.code)
    for link in (team, public):
        await rows.removed(reader, link.code)
    assert await _codes(reader) == []
    # Off one person's list, on the next member's still.
    assert await _codes("a-teammate") == [team.code]
    await rows.opened(reader, team.code)
    [back] = await _listed(reader)
    assert back.code == team.code and back.opened_at is not None


async def test_removing_a_code_that_names_no_link_keeps_nothing(reader, db_conn):
    await rows.removed(reader, "nosuchcode00")
    cur = await db_conn.execute("SELECT count(*) AS n FROM shared_with_me")
    assert (await cur.fetchone())["n"] == 0


async def test_what_a_person_reaches_themselves_is_left_out(space, reader):
    link = await _shared(space, "a.md", TEAM)
    await rows.opened(space.user_id, link.code)
    assert await _codes(space.user_id) == []
    assert await _codes(reader, spaces=[space.space_id]) == []
    assert await _codes(reader) == [link.code]


async def test_only_what_a_link_shows_now_is_listed(space, reader):
    stopped, trashed = await _shared(space, "a.md", TEAM), await _shared(space, "b.md", TEAM)
    private = await save_text(space, "c.md", "c")
    await artifacts.ensure_drive_link(private.entry_id, **TEAM)
    assert set(await _codes(reader)) == {stopped.code, trashed.code}
    await artifacts.unshare(user_id=space.bytes_owner, artifact_id=stopped.artifact_id)
    async with writes.locked(space.space_id, LIMITS) as tx:
        item = await trash_rows.trash(tx, "b.md", person_of(space), None, False)
    assert await _codes(reader) == []
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash_rows.restore(tx, item)
    assert await _codes(reader) == [trashed.code]


async def test_a_workspaces_file_is_listed_while_the_workspace_is_there(seed_workspace, reader, db_conn):
    ws, owner = str(seed_workspace["workspace_id"]), seed_workspace["user_id"]
    link = await artifacts.ensure_record(ws, "file", "results/q3.md")
    await _publish(owner, link)
    await rows.opened(reader, link.code)
    [seen] = await _listed(reader, spaces=["00000000-0000-4000-8000-000000000001"])
    assert (seen.name, seen.workspace_id, seen.owner_id, seen.audience) == ("q3.md", ws, owner, None)
    await db_conn.execute("UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s", (ws,))
    assert await _codes(reader) == []


async def test_a_row_goes_with_its_link_and_with_its_person(space, reader, db_conn):
    async def kept() -> int:
        cur = await db_conn.execute("SELECT count(*) AS n FROM shared_with_me")
        return (await cur.fetchone())["n"]

    gone, stays = await _shared(space, "a.md", ANYONE), await _shared(space, "b.md", ANYONE)
    for link in (gone, stays):
        await rows.opened(reader, link.code)
    await db_conn.execute("DELETE FROM drive_entries WHERE entry_id = %s", (gone.entry_id,))
    assert await kept() == 1
    await db_conn.execute("DELETE FROM users WHERE user_id = %s", (reader,))
    assert await kept() == 0
