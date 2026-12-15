"""A shared workspace's private thread, real PostgreSQL.

Maya keeps one thread private and shares another; Lee is a member and Nate a
manager. Every list a member reads (the workspace's, recents, search, the
feed snapshot, the attention count, one thread by id) holds the private
thread for Maya alone, and so does the unread flag. A feed event is addressed
from the database when it is published. Making a thread private and a colleague's first
turn decide under the thread row's lock, in either order: the turn is refused
once the flip committed first, and the flip is refused once the turn did.
A removal or a change of who the workspace is open to meets a turn's START
under the member row and the workspace row: committed first, it refuses the
turn; waiting, it finds the run to stop.
"""

from __future__ import annotations

import asyncio
import uuid
from unittest.mock import patch
from functools import partial

import pytest
from fastapi import HTTPException

from tests.integration.test_shared_thread_reads_db import _turn

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

MAYA, LEE, NATE = "pt-maya", "pt-lee", "pt-nate"
HOLDER = "shared-00000000-0000-4000-8000-0000000000cc"


@pytest.fixture(autouse=True)
def _tuple_rows(patched_get_db_connection, monkeypatch):
    from tests.integration.test_steer_outbox_db import _app_rows

    _app_rows(monkeypatch)


async def _change_role(ws, user, role):
    from src.server.database import shared_workspaces as db

    row = await db.get_shared_workspace(ws)
    async with db.get_db_connection() as conn, conn.transaction(), conn.cursor() as cur:
        await db.advance_access(cur, ws, row.access_revision)
        await db.edit_members(cur, ws, MAYA, {}, {user: role})


async def _sharing(access, sharing):
    from src.server.database import shared_workspaces as db
    from src.server.models.shared_workspace import SharingUpdate
    from src.server.services.shared_workspaces import service

    access.row = await db.get_shared_workspace(access.workspace_id)
    await service.update_sharing(access, SharingUpdate(sharing=sharing))


async def _seed(conn) -> dict[str, str]:
    ws = uuid.uuid4()
    private, shared = uuid.uuid4(), uuid.uuid4()
    async with conn.cursor() as cur:
        for uid in (MAYA, LEE, NATE):
            await cur.execute("INSERT INTO users (user_id) VALUES (%s)", (uid,))
        await cur.execute(
            "INSERT INTO users (user_id, auth_provider) VALUES (%s, 'shared_workspace')", (HOLDER,)
        )
        await cur.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name, status) VALUES (%s, %s, 'Desk', 'running')",
            (ws, HOLDER),
        )
        await cur.execute(
            "INSERT INTO shared_workspaces (workspace_id, holder_id, org_id, created_by, share_out)"
            " VALUES (%s, %s, 'org', %s, 'members')",
            (ws, HOLDER, MAYA),
        )
        for uid, role in ((MAYA, "manager"), (LEE, "member"), (NATE, "manager")):
            await cur.execute(
                "INSERT INTO shared_workspace_members (workspace_id, user_id, role, added_by, added_at)"
                " VALUES (%s, %s, %s, %s, NOW() - INTERVAL '2 hours')",
                (ws, uid, role, MAYA),
            )
        await cur.execute(
            "INSERT INTO conversation_threads"
            " (conversation_thread_id, workspace_id, current_status, thread_index, title, created_by)"
            " VALUES (%s, %s, 'completed', 0, 'Orchid takeover memo', %s)",
            (private, ws, MAYA),
        )
        await cur.execute(
            "INSERT INTO conversation_threads"
            " (conversation_thread_id, workspace_id, current_status, thread_index, title, created_by,"
            "  workspace_shared_at, workspace_shared_by)"
            " VALUES (%s, %s, 'completed', 1, 'Orchid supply chain', %s, NOW(), %s)",
            (shared, ws, MAYA, MAYA),
        )
    return {"ws": str(ws), "private": str(private), "shared": str(shared)}


async def _lists(who: str, s: dict[str, str]) -> dict[str, set[str]]:
    from src.server.database.conversation.viewer_threads import (
        get_thread_for_viewer,
        shared_lifecycle_rows,
        threads_with_shared,
        workspace_threads_for_member,
    )
    from src.server.database.search.read import search_threads

    ids = lambda rows: {str(r["conversation_thread_id"]) for r in rows}  # noqa: E731
    page, total = await workspace_threads_for_member(s["ws"], who)
    assert total == len(page)
    recents, _ = await threads_with_shared(who, [s["ws"]])
    snapshot, _ = await shared_lifecycle_rows(who, [s["ws"]])
    found = await search_threads(who, ["Orchid"], limit=20, shared=[s["ws"]])
    return {
        "workspace": ids(page),
        "recents": ids(recents),
        "snapshot": {str(r["conversation_thread_id"]) for r in snapshot},
        "search": {m.thread_id for m in found},
        "by_id": {t for t in (s["private"], s["shared"]) if await get_thread_for_viewer(t, who)},
    }


async def test_only_its_starter_lists_a_private_thread(patched_get_db_connection, cleanup_tables):
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        # A finished turn in each, so the snapshot names both as unread.
        await _turn(conn, s["private"], MAYA, "completed")
        await _turn(conn, s["shared"], MAYA, "completed")

    both = {s["private"], s["shared"]}
    for name, got in (await _lists(MAYA, s)).items():
        assert got == both, name
    for who in (LEE, NATE):
        for name, got in (await _lists(who, s)).items():
            assert got == {s["shared"]}, (who, name)


async def test_a_member_is_shown_no_thread_number(patched_get_db_connection, cleanup_tables):
    """A workspace numbers its threads in one sequence, private ones
    included, so the numbers would count what a member cannot see."""
    from src.server.database.conversation.viewer_threads import (
        get_thread_for_viewer,
        threads_with_shared,
        workspace_threads_for_member,
    )

    own_ws, own = uuid.uuid4(), uuid.uuid4()
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        async with conn.cursor() as cur:
            await cur.execute(
                "INSERT INTO workspaces (workspace_id, user_id, name, status)"
                " VALUES (%s, %s, 'Own', 'running')",
                (own_ws, LEE),
            )
            await cur.execute(
                "INSERT INTO conversation_threads"
                " (conversation_thread_id, workspace_id, current_status, thread_index, title)"
                " VALUES (%s, %s, 'completed', 4, 'Lee alone')",
                (own, own_ws),
            )

    for who in (MAYA, LEE):
        page, _ = await workspace_threads_for_member(s["ws"], who)
        assert page and all(r["thread_index"] is None for r in page), who
        assert (await get_thread_for_viewer(s["shared"], who))["thread_index"] is None

    recents, _ = await threads_with_shared(LEE, [s["ws"]])
    numbers = {str(r["conversation_thread_id"]): r["thread_index"] for r in recents}
    assert numbers == {s["shared"]: None, str(own): 4}

    # A sort by number is the order the threads were started in.
    by_number, _ = await workspace_threads_for_member(
        s["ws"], MAYA, sort_by="thread_index", sort_order="asc"
    )
    by_start, _ = await workspace_threads_for_member(
        s["ws"], MAYA, sort_by="created_at", sort_order="asc"
    )
    assert [r["conversation_thread_id"] for r in by_number] == [
        r["conversation_thread_id"] for r in by_start
    ]


async def test_a_private_threads_folders_are_named_only_to_its_starter(
    patched_get_db_connection, cleanup_tables
):
    """A thread's folders in the workspace's folder carry its id's first
    eight characters; one no thread has is hidden from everyone."""
    from src.server.database.conversation.thread_reach import unreached_folders

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    private, shared, stray = s["private"][:8], s["shared"][:8], "0badf00d"
    names = [private, shared, stray]

    assert await unreached_folders(s["ws"], MAYA, names) == {stray}
    for who in (LEE, NATE):
        assert await unreached_folders(s["ws"], who, names) == {private, stray}


async def test_the_unread_flag_counts_only_threads_the_member_reaches(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database.conversation.shared_thread_reads import stamp_member_seen
    from src.server.database.conversation.viewer_threads import count_shared_attention
    from src.server.database.shared_workspaces import list_with_unread

    async def unread(who: str) -> bool:
        [(_, _, flag)] = await list_with_unread(who, "org")
        return flag

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        run, _ = await _turn(conn, s["private"], MAYA, "completed")
    # Only the private thread holds an unread turn: Maya's flag, nobody else's.
    assert await unread(MAYA) is True
    assert await unread(LEE) is False and await unread(NATE) is False
    assert await count_shared_attention(LEE, [s["ws"]]) == 0
    await stamp_member_seen(s["private"], MAYA, run)
    assert await unread(MAYA) is False


async def test_only_the_viewers_teams_determine_unread_history(patched_get_db_connection, cleanup_tables):
    from src.server.database.conversation.viewer_threads import count_shared_attention
    from src.server.database.shared_workspaces import list_with_unread

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        await conn.execute("DELETE FROM shared_workspace_members WHERE user_id = %s", (LEE,))
        await conn.execute(
            "INSERT INTO shared_workspace_teams (workspace_id, team_id, position) VALUES (%s, 'early', 1)",
            (s["ws"],),
        )
    async with patched_get_db_connection() as conn:
        await _turn(conn, s["shared"], MAYA, "completed")
    async with patched_get_db_connection() as conn:
        await conn.execute(
            "INSERT INTO shared_workspace_teams (workspace_id, team_id, position) VALUES (%s, 'late', 2)",
            (s["ws"],),
        )
    for teams, expected in [(("early",), True), (("late",), False), (("early", "late"), True)]:
        [(_, _, unread)] = await list_with_unread(LEE, "org", teams)
        assert unread is expected
        assert await count_shared_attention(LEE, [s["ws"]], team_ids=teams) == int(expected)


async def test_a_feed_event_is_addressed_from_the_database_when_published(
    patched_get_db_connection, cleanup_tables, monkeypatch
):
    import json
    from types import SimpleNamespace

    from src.server.database.conversation import thread_reach
    from src.server.ports import thread_lifecycle_feed
    from src.server.services import thread_feed
    from src.server.services.shared_workspaces import feed
    from src.server.services.shared_workspaces.feed import Reach, SharedFeed

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)

    async def reach_of(user_id, **_):
        return Reach("org", frozenset({s["ws"]}))

    sent: list[dict] = []

    async def publish(channel, message):
        sent.append(json.loads(message))

    monkeypatch.setattr(feed, "reach_of", reach_of)
    monkeypatch.setattr(
        thread_lifecycle_feed, "get_cache_client",
        lambda: SimpleNamespace(enabled=True, client=SimpleNamespace(publish=publish)),
    )

    async def told(who: str) -> int:
        sent.clear()
        await thread_feed.publish_thread_title(
            user_id=None, thread_id=s["private"], workspace_id=s["ws"], title="t", shared_org="org"
        )
        return len(await (await SharedFeed.open(who)).on_event(sent[0]))

    assert (await told(MAYA), await told(LEE)) == (1, 0)
    # Shared now: the next event published is everyone's.
    assert (await thread_reach.set_shared(s["private"], MAYA, True))[0] == "done"
    assert await told(LEE) == 1


async def _start(thread: str, user: str, hold: float = 0.0):
    from src.server.database.runs import lifecycle
    from src.server.services.runs import admission

    async def hook(conn):
        await asyncio.sleep(hold)
        await admission._refuse_private_thread(thread, user, conn)

    return await lifecycle.start_run(
        run_id=str(uuid.uuid4()), thread_id=thread, request_key=str(uuid.uuid4()),
        user_id=user, before_commit=hook,
    )


async def _start_reaching(thread: str, user: str, *, teams=(), hold: float = 0.0):
    """START with both of a shared turn's hooks, holding the transaction open
    for ``hold`` seconds once they have read."""
    from src.server.database.runs import lifecycle
    from src.server.services.account_contract import Team
    from src.server.services.runs import admission
    from src.server.services.shared_workspaces.access import Seat

    seat = Seat("org", tuple(Team(t, t, "member") for t in teams))

    async def held(conn):
        await asyncio.sleep(hold)

    async def hook(conn):
        await admission._refuse_private_thread(
            thread, user, conn,
            then=partial(admission._refuse_unreached_workspace, HOLDER, user, seat, then=held),
        )

    return await lifecycle.start_run(
        run_id=str(uuid.uuid4()), thread_id=thread, request_key=str(uuid.uuid4()),
        user_id=user, before_commit=hook,
    )


async def test_a_turn_holding_its_member_row_is_found_by_the_removal_that_waited(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import shared_workspaces as db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    start = asyncio.create_task(_start_reaching(s["shared"], LEE, hold=1.0))
    await asyncio.sleep(0.4)  # START now holds Lee's member row
    # The delete waits on START's lock, so the run has committed once it
    # returns, and the removal's stop finds it.
    await _change_role(s["ws"], LEE, None)
    turns, _ = await db.running_work(s["ws"], LEE)
    await start
    assert [str(t["conversation_thread_id"]) for t in turns] == [s["shared"]]


async def test_a_removal_that_committed_first_refuses_the_turn(
    patched_get_db_connection, cleanup_tables
):
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    async with patched_get_db_connection() as conn:
        async with conn.transaction():
            await conn.execute(
                "DELETE FROM shared_workspace_members WHERE workspace_id = %s AND user_id = %s",
                (s["ws"], LEE),
            )
            start = asyncio.create_task(_start_reaching(s["shared"], LEE))
            await asyncio.sleep(0.4)  # START waits on the deleted row
            assert not start.done()
    with pytest.raises(HTTPException) as refused:
        await start
    assert (refused.value.status_code, refused.value.detail) == (404, "Thread not found")
    async with patched_get_db_connection() as conn:
        assert await _runs(conn, s["shared"], LEE) == 0


async def test_team_and_everyone_count_as_reach_at_start(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import shared_workspaces as db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        await conn.execute(
            "INSERT INTO shared_workspace_teams(workspace_id, team_id, position) VALUES (%s, 'team-1', 1)",
            (s["ws"],),
        )
    await _change_role(s["ws"], LEE, None)
    with pytest.raises(HTTPException):
        await _start_reaching(s["shared"], LEE, teams=("team-2",))
    await _start_reaching(s["shared"], LEE, teams=("team-1",))
    await db.set_audience(s["ws"], everyone=True, by=MAYA, expected=1)
    async with patched_get_db_connection() as conn:
        await conn.execute(
            "UPDATE conversation_responses SET status = 'completed'"
            " WHERE conversation_thread_id = %s",
            (s["shared"],),
        )
    await _start_reaching(s["shared"], LEE)
    async with patched_get_db_connection() as conn:
        assert await _runs(conn, s["shared"], LEE) == 2


async def test_closing_to_everyone_waits_for_a_turn_holding_the_workspace_row(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database import shared_workspaces as db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await _change_role(s["ws"], LEE, None)
    await db.set_audience(s["ws"], everyone=True, by=MAYA, expected=1)
    start = asyncio.create_task(_start_reaching(s["shared"], LEE, hold=1.0))
    await asyncio.sleep(0.4)
    await db.set_audience(s["ws"], everyone=False, by=MAYA, expected=2)
    turns, _ = await db.running_work(s["ws"], None)
    await start
    assert [str(t["conversation_thread_id"]) for t in turns] == [s["shared"]]


async def _visibility(conn, thread_id: str):
    from psycopg.rows import dict_row

    from src.server.database.conversation import thread_reach

    async with conn.cursor(row_factory=dict_row) as cur:
        return await thread_reach._visibility(cur, thread_id)


async def _runs(conn, thread: str, user: str) -> int:
    row = await (
        await conn.execute(
            "SELECT count(*) FROM conversation_responses"
            " WHERE conversation_thread_id = %s AND user_id = %s",
            (thread, user),
        )
    ).fetchone()
    return int(row["count"] if isinstance(row, dict) else row[0])


async def test_a_colleagues_first_turn_holding_the_row_wins_and_the_flip_is_refused(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database.conversation import thread_reach

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    start = asyncio.create_task(_start(s["shared"], LEE, hold=1.0))
    await asyncio.sleep(0.4)  # START now holds the thread row, inside its hook
    outcome, _, _ = await thread_reach.set_shared(s["shared"], MAYA, False)
    await start
    assert outcome == "others_sent"
    async with patched_get_db_connection() as conn:
        assert await _runs(conn, s["shared"], LEE) == 1
        visibility = await _visibility(conn, s["shared"])
    assert visibility.shared and visibility.others_sent


async def test_a_flip_holding_the_row_wins_and_the_colleagues_turn_is_refused(
    patched_get_db_connection, cleanup_tables, monkeypatch
):
    from src.server.database.conversation import thread_reach

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    original = thread_reach._visibility

    async def slow(cur, thread_id):
        await asyncio.sleep(1.0)  # the flip has updated the row and not committed
        return await original(cur, thread_id)

    monkeypatch.setattr(thread_reach, "_visibility", slow)
    flip = asyncio.create_task(thread_reach.set_shared(s["shared"], MAYA, False))
    await asyncio.sleep(0.4)
    with pytest.raises(HTTPException) as refused:
        await _start(s["shared"], LEE)
    assert (refused.value.status_code, refused.value.detail) == (404, "Thread not found")
    assert (await flip)[0] == "done"
    async with patched_get_db_connection() as conn:
        assert await _runs(conn, s["shared"], LEE) == 0


async def test_the_starter_can_take_back_only_what_no_one_else_wrote_in(
    patched_get_db_connection, cleanup_tables
):
    from src.server.database.conversation import thread_reach

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        await _turn(conn, s["shared"], MAYA, "completed")
    assert (await thread_reach.set_shared(s["shared"], LEE, False))[0] == "not_starter"
    assert (await thread_reach.set_shared(s["shared"], MAYA, False))[0] == "done"
    assert (await thread_reach.set_shared(s["shared"], MAYA, False))[0] == "unchanged"
    assert (await thread_reach.set_shared(s["shared"], MAYA, True))[0] == "done"
    async with patched_get_db_connection() as conn:
        await _turn(conn, s["shared"], LEE, "completed")
    assert (await thread_reach.set_shared(s["shared"], MAYA, False))[0] == "others_sent"
    assert (await thread_reach.set_shared(str(uuid.uuid4()), MAYA, False))[0] == "missing"


async def _published_from(
    thread_id: str, org: str = "org", *, by: str = LEE, shows: tuple[str, ...] = ()
):
    """The thread published to its organization's knowledge base, by Lee
    unless ``by`` says who; a fork's page also ``shows`` its sources'
    turns."""
    import dataclasses

    from src.server.database.drive import spaces
    from src.server.services.drive import knowledge
    from src.server.services.drive.service import Actor

    from src.server.services.drive import thread_page

    async def render(*_args, **_kwargs):
        return thread_page.ThreadPage(thread_id, "# Memo\n", [*shows, thread_id])

    kb = dataclasses.replace(await spaces.org_space(org, "Org", purpose="knowledge"), manager=False)
    with patch.object(thread_page, "thread_markdown", render):
        done = await knowledge.publish(
            kb, Actor(kind="person", user_id=by, via="app"),
            knowledge.ThreadSource(thread_id, {}),
        )
    return kb, done.root_entry_id


async def _live_entry(kb, root: str) -> bool:
    from src.server.database.drive import publications

    return await publications.entry(kb.space_id, root=root) is not None


async def _live_of(thread_id: str) -> list[str]:
    """The live entries any publish of which showed the thread's turns."""
    from src.server.database.drive.reads import fetch

    rows = await fetch(
        "SELECT DISTINCT k.root_entry_id::text AS root FROM kb_entries k"
        " JOIN kb_publications p ON p.root_entry_id = k.root_entry_id"
        " WHERE p.source_thread_ids @> ARRAY[%(t)s::uuid] AND k.unpublished_at IS NULL",
        {"t": thread_id},
    )
    return [r["root"] for r in rows]


async def _owed() -> list[dict]:
    """The takedown jobs the outbox holds open, oldest first."""
    from src.server.database.drive import publications
    from src.server.database.drive.reads import fetch

    return await fetch(
        "SELECT hook_outbox_id::text AS id, payload FROM hook_outbox"
        " WHERE hook_type = %(t)s AND status = 'pending' ORDER BY created_at",
        {"t": publications.TAKEDOWN_HOOK},
    )


async def _drain() -> None:
    """Run every open takedown job as the drainer would, closing each that
    ran through; one that fails stays open for its retry."""
    from src.server.database.drive.reads import fetch
    from src.server.services.drive import knowledge_takedown

    for job in await _owed():
        await knowledge_takedown.run_job(job)
        await fetch(
            "UPDATE hook_outbox SET status = 'done' WHERE hook_outbox_id = %(id)s RETURNING 1",
            {"id": job["id"]},
        )


@pytest.fixture
def knowledge_writes(monkeypatch):
    """Publishing without object storage, at the Drive's own limits, and the
    service's feed and activity calls answered here, as is the auth
    service's word on a publisher's say as a manager (none beyond the
    listed managers, each active)."""
    from unittest.mock import AsyncMock

    from src.server.services.drive import knowledge
    from src.server.services.drive import service as drive
    from src.server.services.shared_workspaces import thread_visibility
    from tests.integration.drive_helpers import LIMITS

    async def limits(*_a, **_k):
        return LIMITS

    monkeypatch.setattr(drive, "limits", limits)
    monkeypatch.setattr(knowledge, "is_storage_enabled", lambda: False)
    monkeypatch.setattr(thread_visibility, "publish_user_event", AsyncMock())
    monkeypatch.setattr(knowledge, "manager_say", AsyncMock(return_value=knowledge.ManagerSay()))


async def test_making_private_takes_its_link_and_knowledge_base_entry_down_for_good(
    patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Lee turned the link on for the organization and published the thread
    to the knowledge base; once Maya makes the thread private, the token
    answers as for a link never turned on, the entry is unpublished by the
    system, and sharing it again leaves the link off and the entry down."""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from src.server.database.conversation.threads_read import get_thread_by_share_token
    from src.server.database.conversation.threads_write import update_thread_sharing
    from src.server.services.shared_workspaces import thread_visibility

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    monkeypatch.setattr(
        thread_visibility, "thread_access",
        AsyncMock(return_value=SimpleNamespace(
            is_shared=True, org_id="org", shared=SimpleNamespace(workspace_id=s["ws"]),
        )),
    )
    on = await update_thread_sharing(
        s["shared"], True, share_permissions={"audience": "organization", "allow_files": True}
    )
    token = on["share_token"]
    assert await get_thread_by_share_token(token)
    kb, root = await _published_from(s["shared"])
    other_kb, other = await _published_from(s["private"], by=MAYA)

    assert await thread_visibility.set_shared(s["shared"], MAYA, False) is True
    assert await get_thread_by_share_token(token) is None
    await _drain()
    assert not await _live_entry(kb, root)
    # Another thread's entry stays.
    assert await _live_entry(other_kb, other)

    await thread_visibility.set_shared(s["shared"], MAYA, True)
    assert await get_thread_by_share_token(token) is None
    assert not await _live_entry(kb, root)
    async with patched_get_db_connection() as conn:
        row = await (
            await conn.execute(
                "SELECT share_token FROM conversation_threads WHERE conversation_thread_id = %s",
                (s["shared"],),
            )
        ).fetchone()
    # The token is kept, so turning the link on again opens the same URL.
    assert (row["share_token"] if isinstance(row, dict) else row[0]) == token


async def test_keeping_its_work_inside_or_deleting_the_workspace_takes_its_entries_down(
    patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Nate keeps the workspace's work inside it: every entry published from
    any of its threads is unpublished. One published after, from a workspace
    Maya then deletes, goes with the workspace."""
    from types import SimpleNamespace

    from src.server.database import shared_workspaces as db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, shared_root = await _published_from(s["shared"])
    _, private_root = await _published_from(s["private"], by=MAYA)
    row = await db.get_shared_workspace(s["ws"])
    access = SimpleNamespace(workspace_id=s["ws"], caller=NATE, org_id="org", row=row)
    await _sharing(access, "members")
    assert await _live_entry(kb, shared_root)
    await _sharing(access, "none")
    await _drain()
    assert not await _live_entry(kb, shared_root) and not await _live_entry(kb, private_root)

    await _sharing(access, "members")
    _, again = await _published_from(s["shared"])
    await _source_change("deleted", s, monkeypatch)
    await _drain()
    assert not await _live_entry(kb, again)


@pytest.mark.parametrize("change", ["kept_in", "deleted"])
async def test_a_workspace_takedown_reaches_an_entry_whose_thread_was_deleted_first(
    change, patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Lee published a thread of the workspace, which was deleted after: its
    work kept inside it, or the workspace deleted, still takes the entry
    down, by the workspace recorded with the publish."""
    from src.server.database.conversation.threads_write import delete_thread

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, root = await _published_from(s["shared"])
    assert await delete_thread(s["shared"])
    await _source_change(change, s, monkeypatch)
    await _drain()
    assert not await _live_entry(kb, root)
    assert await _trashed(kb) == []


async def _nothing(*_args, **_kwargs) -> None:
    return None


async def _source_change(change: str, s: dict[str, str], monkeypatch) -> None:
    """Maya's or Nate's change that takes the shared thread's entries down:
    the thread made private, the workspace's work kept inside it, or the
    workspace deleted, each with its takedown."""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from src.server.database import shared_workspaces as db
    from src.server.database import workspace as workspace_db
    from src.server.services.shared_workspaces import service, thread_visibility

    if change == "private":
        monkeypatch.setattr(
            thread_visibility, "thread_access",
            AsyncMock(return_value=SimpleNamespace(
                is_shared=True, org_id="org", shared=SimpleNamespace(workspace_id=s["ws"]),
            )),
        )
        await thread_visibility.set_shared(s["shared"], MAYA, False)
    elif change == "kept_in":
        row = await db.get_shared_workspace(s["ws"])
        access = SimpleNamespace(workspace_id=s["ws"], caller=NATE, org_id="org", row=row)
        await _sharing(access, "none")
    else:
        async def delete(workspace_id, *_a, **_k):
            assert await workspace_db.delete_workspace(workspace_id)

        monkeypatch.setattr(service, "publish_workspace_changed", _nothing)
        monkeypatch.setattr(
            service.workspace_manager.WorkspaceManager, "get_instance",
            lambda: SimpleNamespace(delete_workspace=delete),
        )
        await service.delete(s["ws"], MAYA)


@pytest.mark.parametrize("change", ["private", "kept_in", "deleted"])
async def test_a_publish_rendered_before_its_source_changed_is_refused_at_its_commit(
    change, patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Lee's publish passed the route's check and is rendering when the
    thread stops being publishable; that change's takedown finds nothing yet.
    The publish's commit reads the thread again under its rows' locks and is
    refused, so nothing is left published."""
    import dataclasses

    from src.server.database.drive import spaces
    from src.server.services.drive import knowledge, thread_page
    from src.server.services.drive.service import Actor, DriveError

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    rendering, rendered = asyncio.Event(), asyncio.Event()

    async def render(*_args, **_kwargs):
        rendering.set()
        await rendered.wait()
        return thread_page.ThreadPage("Memo", "# Memo\n", [s["shared"]])

    kb = dataclasses.replace(await spaces.org_space("org", "Org", purpose="knowledge"), manager=False)
    monkeypatch.setattr(thread_page, "thread_markdown", render)
    publish = asyncio.create_task(
        knowledge.publish(
            kb, Actor(kind="person", user_id=LEE, via="app"), knowledge.ThreadSource(s["shared"], {})
        )
    )
    await asyncio.wait_for(rendering.wait(), 10)
    await _source_change(change, s, monkeypatch)
    # The change owed nothing: the publish had recorded nothing yet.
    assert await _owed() == []
    rendered.set()
    with pytest.raises((DriveError, HTTPException)) as refused:
        await publish
    if change == "kept_in":
        assert refused.value.status_code == 403
        assert refused.value.detail["type"] == "share_out_none"
    else:
        assert refused.value.code == "not_found"
    assert await _live_of(s["shared"]) == []


# The session's loop, which the pool's own workers run on: it opens the
# connections three open transactions need.
@pytest.mark.asyncio(loop_scope="session")
async def test_a_privacy_change_waits_for_a_committing_publish_and_takes_it_down(
    patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch, test_db_pool
):
    """Lee's publish holds the thread's row while it commits: Maya's flip
    to private waits for it, so the takedown the flip owes names the entry
    and takes it down."""
    from src.server.database.drive import publications
    from tests.integration.drive_helpers import waiting_on_a_lock

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    recorded, committing = asyncio.Event(), asyncio.Event()
    holder = {}
    record = publications.record

    async def record_and_wait(tx, **kwargs):
        row = await record(tx, **kwargs)
        holder["conn"] = tx.cur.connection
        recorded.set()
        await committing.wait()
        return row

    monkeypatch.setattr(publications, "record", record_and_wait)
    publish = asyncio.create_task(_published_from(s["shared"]))
    await asyncio.wait_for(recorded.wait(), 10)
    flip = asyncio.create_task(_source_change("private", s, monkeypatch))
    try:
        await waiting_on_a_lock(test_db_pool, holder["conn"])
    finally:
        # Both end before the tables are emptied, whatever the wait found.
        committing.set()
        published, flipped = await asyncio.gather(publish, flip, return_exceptions=True)
    assert not isinstance(flipped, BaseException), flipped
    kb, root = published
    (job,) = await _owed()
    assert job["payload"]["roots"] == [{"space_id": kb.space_id, "root_entry_id": root}]
    await _drain()
    assert not await _live_entry(kb, root)
    assert await _live_of(s["shared"]) == []


async def test_a_colleagues_comment_words_keep_the_thread_shared(
    patched_get_db_connection, cleanup_tables
):
    """Lee queues a comment for the shared thread: Maya cannot take it back,
    nor once her own send carried his words into her turn. Words of Lee's
    cannot be left waiting for her private thread either."""
    from src.server.database.artifacts import comments, delivery, routing
    from src.server.database.conversation import thread_reach

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        artifact = str(uuid.uuid4())
        await conn.execute(
            "INSERT INTO share_links (code, workspace_id, kind, path, artifact_id)"
            " VALUES (%s, %s, 'file', 'memo.md', %s)",
            (f"pt{uuid.uuid4().hex[:10]}", s["ws"], artifact),
        )
    anchor = {"kind": "text", "quote": "Orchid"}
    lees = await comments.create_comment(
        user_id=HOLDER, artifact_id=artifact, anchor=anchor, body="check the margin",
        delivery="queued", thread_id=s["shared"], caller=LEE,
    )
    assert (await thread_reach.set_shared(s["shared"], MAYA, False))[0] == "others_sent"
    assert (await delivery.claim_comments(
        user_id=HOLDER, thread_id=s["shared"], comment_ids=[lees.comment_id],
        request_key=str(uuid.uuid4()), caller=MAYA, drive_on=True,
    )).comments
    assert (await thread_reach.set_shared(s["shared"], MAYA, False))[0] == "others_sent"
    async with patched_get_db_connection() as conn:
        assert (await _visibility(conn, s["shared"])).others_sent

    mayas = await comments.create_comment(
        user_id=HOLDER, artifact_id=artifact, anchor=anchor, body="for my draft",
        delivery="queued", thread_id=s["private"], caller=MAYA,
    )
    with pytest.raises(routing.DestinationUnavailable):
        await comments.add_owner_message(
            user_id=HOLDER, artifact_id=artifact, comment_id=mayas.comment_id,
            body="and the capex", delivery=None, caller=LEE,
        )
    async with patched_get_db_connection() as conn:
        assert not (await _visibility(conn, s["private"])).others_sent


async def test_a_colleagues_send_does_not_carry_a_comment_queued_for_a_private_thread(
    patched_get_db_connection, cleanup_tables
):
    """Maya's comment waits for her private thread. Lee's send to the shared
    thread, naming it as a Send all would, carries nothing and leaves it
    queued; her own send to that thread carries it."""
    from src.server.database.artifacts import comments, delivery

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        artifact = str(uuid.uuid4())
        await conn.execute(
            "INSERT INTO share_links (code, workspace_id, kind, path, artifact_id)"
            " VALUES (%s, %s, 'file', 'memo.md', %s)",
            (f"pt{uuid.uuid4().hex[:10]}", s["ws"], artifact),
        )
    mayas = await comments.create_comment(
        user_id=HOLDER, artifact_id=artifact, anchor={"kind": "text", "quote": "Orchid"},
        body="for my draft", delivery="queued", thread_id=s["private"], caller=MAYA,
    )
    assert (await delivery.claim_comments(
        user_id=HOLDER, thread_id=s["shared"], comment_ids=[mayas.comment_id],
        request_key=str(uuid.uuid4()), caller=LEE, drive_on=True,
    )).comments == []
    async with patched_get_db_connection() as conn:
        row = await (
            await conn.execute(
                "SELECT delivery, thread_id::text FROM artifact_comments WHERE comment_id = %s",
                (mayas.comment_id,),
            )
        ).fetchone()
    assert tuple(row.values() if isinstance(row, dict) else row) == ("queued", s["private"])
    (claimed,) = (await delivery.claim_comments(
        user_id=HOLDER, thread_id=s["private"], comment_ids=[mayas.comment_id],
        request_key=str(uuid.uuid4()), caller=MAYA, drive_on=True,
    )).comments
    assert claimed.delivered == ["for my draft"]


async def _unpublished_by(root: str):
    from src.server.database.drive.reads import fetch

    rows = await fetch(
        "SELECT unpublished_by FROM kb_entries WHERE root_entry_id = %(r)s", {"r": root}
    )
    return rows[0]["unpublished_by"]


async def _reverse(change: str, s: dict[str, str]) -> None:
    """The change undone: the thread shared again, or Nate opening the rule
    again."""
    from types import SimpleNamespace

    from src.server.database import shared_workspaces as db
    from src.server.database.conversation import thread_reach

    if change == "private":
        assert (await thread_reach.set_shared(s["shared"], MAYA, True))[0] == "done"
    else:
        row = await db.get_shared_workspace(s["ws"])
        access = SimpleNamespace(workspace_id=s["ws"], caller=NATE, org_id="org", row=row)
        await _sharing(access, "members")


_REASON = {"private": "thread_private", "kept_in": "kept_in", "deleted": "workspace_deleted"}


@pytest.mark.parametrize("change", ["private", "kept_in"])
async def test_a_takedown_owed_stands_though_its_cause_is_reversed_before_its_retry(
    change, patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """The change owed the takedown of Lee's entry and its first run failed;
    before the retry the thread is shared again, or the rule opened again.
    The retry still takes the entry down: it was owed from the change."""
    from src.server.services.drive import knowledge

    async def fail(*_args, **_kwargs):
        raise RuntimeError("storage down")

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, root = await _published_from(s["shared"])
    await _source_change(change, s, monkeypatch)
    (job,) = await _owed()
    assert job["payload"]["reason"] == _REASON[change]
    with patch.object(knowledge, "take_down_owed", fail), pytest.raises(RuntimeError):
        await _drain()
    assert await _live_entry(kb, root)

    await _reverse(change, s)
    await _drain()
    assert not await _live_entry(kb, root)
    assert await _owed() == []


@pytest.mark.parametrize("change", ["private", "kept_in"])
async def test_a_publish_after_the_cause_is_reversed_is_not_in_the_takedown_owed(
    change, patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """The change owed the takedown of Lee's entry and has not run; the
    cause is reversed and Maya publishes the thread to another knowledge
    base. The takedown takes Lee's entry down and leaves hers."""
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, root = await _published_from(s["shared"])
    await _source_change(change, s, monkeypatch)
    await _reverse(change, s)
    other_kb, again = await _published_from(s["shared"], "org2", by=MAYA)

    (job,) = await _owed()
    assert job["payload"]["roots"] == [{"space_id": kb.space_id, "root_entry_id": root}]
    await _drain()
    assert not await _live_entry(kb, root)
    assert await _live_entry(other_kb, again)


@pytest.mark.parametrize(("change", "by"), [("deleted", HOLDER), ("kept_in", NATE)])
async def test_deleting_the_workspace_or_keeping_its_work_inside_owes_every_entry_of_it(
    change, by, patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Maya deletes the workspace, or Nate keeps its work inside it: in that
    change's own transaction one takedown is owed for every entry published
    from any of its threads, recorded for Nate, or for the workspace's holder
    on a delete; the job takes them all down."""
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, root = await _published_from(s["shared"])
    _, mine = await _published_from(s["private"], by=MAYA)
    await _source_change(change, s, monkeypatch)

    (job,) = await _owed()
    assert (job["payload"]["reason"], job["payload"]["by"]) == (_REASON[change], by)
    assert sorted(r["root_entry_id"] for r in job["payload"]["roots"]) == sorted([root, mine])
    await _drain()
    assert not await _live_entry(kb, root) and not await _live_entry(kb, mine)
    assert await _unpublished_by(root) == by


@pytest.mark.parametrize("manager", [False, True])
async def test_a_rule_turned_to_managers_while_a_publish_renders_refuses_a_member_at_its_commit(
    manager, patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Lee's publish passed the route's check under "members" and is
    rendering when Nate lets only managers publish. Its commit reads the
    rule again under the workspace's rows and refuses Lee as the route now
    would; a publisher acting as a manager still lands."""
    import dataclasses
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from src.server.database import shared_workspaces as db
    from src.server.database.drive import spaces
    from src.server.services.drive import knowledge, thread_page
    from src.server.services.drive.service import Actor

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    rendering, rendered = asyncio.Event(), asyncio.Event()

    async def render(*_args, **_kwargs):
        rendering.set()
        await rendered.wait()
        return thread_page.ThreadPage("Memo", "# Memo\n", [s["shared"]])

    kb = dataclasses.replace(await spaces.org_space("org", "Org", purpose="knowledge"), manager=False)
    monkeypatch.setattr(thread_page, "thread_markdown", render)
    # Acting as a manager by the auth service's word, Lee being listed as none.
    asked = AsyncMock(return_value=knowledge.ManagerSay(team_admin=manager))
    monkeypatch.setattr(knowledge, "manager_say", asked)
    publish = asyncio.create_task(
        knowledge.publish(
            kb, Actor(kind="person", user_id=LEE, via="app"), knowledge.ThreadSource(s["shared"], {})
        )
    )
    await asyncio.wait_for(rendering.wait(), 10)
    row = await db.get_shared_workspace(s["ws"])
    access = SimpleNamespace(workspace_id=s["ws"], caller=NATE, org_id="org", row=row)
    await _sharing(access, "managers")
    rendered.set()
    if manager:
        done = await publish
        assert await _live_entry(kb, done.root_entry_id)
        return
    with pytest.raises(HTTPException) as refused:
        await publish
    assert refused.value.status_code == 403
    assert refused.value.detail["type"] == "share_out_managers_only"
    assert await _live_of(s["shared"]) == []
    # Asked once, after the render, outside the commit's transaction.
    asked.assert_awaited_once_with(s["shared"], LEE)


async def _publish_while(s, who: str, thread_id: str, shows: list[str], meanwhile, **source):
    """``who``'s publish of the thread to the organization's knowledge base,
    its page showing ``shows`` and the thread, with ``meanwhile`` run while
    it renders. What the publish raised, or None once it landed."""
    import dataclasses

    from src.server.database.drive import spaces
    from src.server.services.drive import knowledge, thread_page
    from src.server.services.drive.service import Actor, DriveError

    rendering, rendered = asyncio.Event(), asyncio.Event()

    async def render(*_args, **_kwargs):
        rendering.set()
        await rendered.wait()
        return thread_page.ThreadPage("Memo", "# Memo\n", [*shows, thread_id])

    kb = dataclasses.replace(await spaces.org_space("org", "Org", purpose="knowledge"), manager=False)
    with patch.object(thread_page, "thread_markdown", render):
        publish = asyncio.create_task(
            knowledge.publish(
                kb, Actor(kind="person", user_id=who, via="app"),
                knowledge.ThreadSource(thread_id, {}, **source),
            )
        )
        await asyncio.wait_for(rendering.wait(), 10)
        await meanwhile()
        rendered.set()
        try:
            await publish
        except (DriveError, HTTPException) as e:
            return e
    return None


@pytest.mark.parametrize("demoted", [False, True])
async def test_a_manager_demoted_while_a_publish_renders_is_refused_at_its_commit(
    demoted, patched_get_db_connection, cleanup_tables, knowledge_writes
):
    """Only managers publish the workspace's work, and Nate, a manager, is
    publishing when Maya makes him a member. The commit reads the listed
    managers under their rows' lock and refuses him as the route now would;
    left a manager, he publishes."""
    from types import SimpleNamespace

    from src.server.database import shared_workspaces as db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    row = await db.get_shared_workspace(s["ws"])
    access = SimpleNamespace(workspace_id=s["ws"], caller=MAYA, org_id="org", row=row)
    await _sharing(access, "managers")

    async def demote():
        if demoted:
            await _change_role(s["ws"], NATE, "member")

    refused = await _publish_while(s, NATE, s["shared"], [], demote)
    if not demoted:
        assert refused is None and await _live_of(s["shared"]) != []
        return
    assert isinstance(refused, HTTPException) and refused.status_code == 403
    assert refused.detail["type"] == "share_out_managers_only"
    assert await _live_of(s["shared"]) == []


async def test_a_thread_a_fork_borrows_from_made_private_by_its_publisher_while_rendering(
    patched_get_db_connection, cleanup_tables, knowledge_writes
):
    """Maya publishes her fork, whose page shows the shared thread's earlier
    turns, and makes the shared thread private while it renders. She still
    reads it, but the flip's takedown could not name the entry, so the
    commit refuses it as one sharing changed since the route read it."""
    from src.server.database.conversation import thread_reach
    from src.server.services.drive.service import DriveError

    fork = str(uuid.uuid4())
    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        await _turn(conn, s["shared"], MAYA, "completed")
        async with conn.cursor() as cur:
            await cur.execute(
                "INSERT INTO conversation_threads"
                " (conversation_thread_id, workspace_id, current_status, thread_index, title,"
                "  created_by) VALUES (%s, %s, 'completed', 2, 'Orchid fork', %s)",
                (fork, s["ws"], MAYA),
            )

    async def make_private():
        assert (await thread_reach.set_shared(s["shared"], MAYA, False))[0] == "done"

    read = await thread_reach.shared_since([fork, s["shared"]])
    assert read[s["shared"]] is not None
    refused = await _publish_while(
        s, MAYA, fork, [s["shared"]], make_private, shared_at=read
    )
    assert isinstance(refused, DriveError) and refused.code == "changed"
    assert await _live_of(s["shared"]) == [] and await _live_of(fork) == []


# --- the obligation on the entry: what the job cannot carry --------------------------


async def _job_threads() -> list[str]:
    """The threads the open takedown jobs are written against."""
    from src.server.database.drive import publications
    from src.server.database.drive.reads import fetch

    rows = await fetch(
        "SELECT conversation_thread_id::text AS t FROM hook_outbox WHERE hook_type = %(h)s",
        {"h": publications.TAKEDOWN_HOOK},
    )
    return [r["t"] for r in rows]


async def _sweep_past_grace() -> None:
    """A Drive sweep pass inside the grace, which leaves what is owed to its
    job, then one once the grace has passed."""
    from src.server.database.drive.reads import fetch
    from src.server.services.drive import sweep

    owed = await fetch(
        "SELECT root_entry_id::text AS r FROM kb_entries"
        " WHERE takedown_owed_at IS NOT NULL AND unpublished_at IS NULL",
        {},
    )
    assert owed, "nothing is owed"
    await sweep.sweep_once()
    left = await fetch(
        "SELECT count(*) AS n FROM kb_entries WHERE unpublished_at IS NULL"
        " AND root_entry_id = ANY(%(r)s::uuid[])",
        {"r": [o["r"] for o in owed]},
    )
    assert left[0]["n"] == len(owed)
    await fetch(
        "UPDATE kb_entries SET takedown_owed_at = takedown_owed_at - interval '11 minutes'"
        " WHERE takedown_owed_at IS NOT NULL RETURNING 1",
        {},
    )
    await sweep.sweep_once()


@pytest.mark.parametrize("change", ["private", "kept_in"])
async def test_a_takedown_whose_job_went_with_its_thread_is_taken_by_the_sweep(
    change, patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Maya makes the thread private, or Nate keeps the work inside, and the
    thread the job is written against is deleted before it runs, taking the
    job with it. The entries stay owed, and the Drive sweep takes them down
    once the job's grace has passed, recorded for whoever made the change."""
    from src.server.database.conversation.threads_write import delete_thread

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, root = await _published_from(s["shared"])
    _, mine = await _published_from(s["private"], by=MAYA)
    await _source_change(change, s, monkeypatch)
    (anchor,) = await _job_threads()
    if change == "private":
        assert anchor == s["shared"]
    assert await delete_thread(anchor)
    assert await _owed() == []

    await _sweep_past_grace()
    assert not await _live_entry(kb, root)
    assert await _unpublished_by(root) == (MAYA if change == "private" else NATE)
    # Deleted for good, as the job would have.
    assert await _trashed(kb) == []
    # The flip owed only the shared thread's entry; keeping the work inside, both.
    assert await _live_entry(kb, mine) is (change == "private")


async def test_a_dead_takedown_job_leaves_its_entries_to_the_sweep(
    patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Maya deletes the workspace and its takedown job dies after its
    attempts; the Drive sweep takes every entry it owed down."""
    from src.server.database.drive import publications
    from src.server.database.drive.reads import fetch

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, root = await _published_from(s["shared"])
    _, mine = await _published_from(s["private"], by=MAYA)
    await _source_change("deleted", s, monkeypatch)
    await fetch(
        "UPDATE hook_outbox SET status = 'dead', completed_at = now()"
        " WHERE hook_type = %(h)s RETURNING 1",
        {"h": publications.TAKEDOWN_HOOK},
    )
    assert await _owed() == []

    await _sweep_past_grace()
    assert not await _live_entry(kb, root) and not await _live_entry(kb, mine)
    assert await _unpublished_by(root) == HOLDER


async def test_an_entry_owed_a_takedown_is_not_updated_and_its_unpublish_purges_it(
    patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Maya published the shared thread and then made it private: the entry
    is owed a takedown. Her update of it from her private thread answers as
    an entry taken down would, and her own unpublish deletes it for good,
    leaving nothing in the trash."""
    from src.server.services.drive import knowledge, thread_page
    from src.server.services.drive.service import Actor, DriveError

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, root = await _published_from(s["shared"], by=MAYA)
    await _source_change("private", s, monkeypatch)
    rows = await knowledge.live_rows(kb, root)
    maya = Actor(kind="person", user_id=MAYA, via="app")

    async def render(*_args, **_kwargs):
        return thread_page.ThreadPage("Memo", "# Other\n", [s["private"]])

    monkeypatch.setattr(thread_page, "thread_markdown", render)
    with pytest.raises(DriveError) as refused:
        await knowledge.publish(
            kb, maya, knowledge.ThreadSource(s["private"], {}), update=rows
        )
    assert refused.value.code == "not_found"
    assert [r["seq"] for r in await knowledge.live_rows(kb, root)] == [1]

    await knowledge.unpublish(kb, rows, maya)
    assert not await _live_entry(kb, root)
    assert await _trashed(kb) == []


async def test_the_takedown_job_takes_the_owed_entry_down_and_it_is_owed_no_more(
    patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """The flip marks the entry owed; its job takes it down, and the sweep
    finds nothing left owed."""
    from src.server.database.drive import publications

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, root = await _published_from(s["shared"])
    await _source_change("private", s, monkeypatch)
    owed = await publications.owed_to_sweep(0, 10)
    assert [(r["root_entry_id"], r["by"], r["reason"]) for r in owed] == [
        (root, MAYA, "thread_private")
    ]
    await _drain()
    assert not await _live_entry(kb, root)
    assert await publications.owed_to_sweep(0, 10) == []


async def _trashed(kb) -> list:
    import dataclasses

    from src.server.services.drive import service as drive

    return await drive.trashed(dataclasses.replace(kb, manager=True))


@pytest.mark.parametrize("unpublished", ["before", "after"])
async def test_an_entry_unpublished_around_the_flip_leaves_nothing_in_the_trash(
    unpublished, patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Lee unpublishes his entry just before Maya makes the thread private,
    or just after, before the takedown runs: either way it ends deleted for
    good, not in the trash the knowledge base's managers read."""
    from src.server.services.drive import knowledge
    from src.server.services.drive.service import Actor

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, root = await _published_from(s["shared"])
    lee = Actor(kind="person", user_id=LEE, via="app")

    async def unpublish():
        await knowledge.unpublish(kb, await knowledge.live_rows(kb, root), lee)

    if unpublished == "before":
        await unpublish()
        assert len(await _trashed(kb)) == 1
    await _source_change("private", s, monkeypatch)
    if unpublished == "after":
        await unpublish()
    await _drain()
    assert await _trashed(kb) == []
    assert await _unpublished_by(root) == LEE


async def test_a_starters_publish_rendering_when_they_make_it_private_is_refused(
    patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Maya publishes the shared thread and makes it private while its page
    renders: she still reaches it, but the flip's takedown could not name
    what was not yet recorded, so the commit refuses it. A publish she
    starts after the flip, of her now private thread, lands."""
    import dataclasses

    from src.server.database.drive import spaces
    from src.server.services.drive import knowledge, thread_page
    from src.server.services.drive.service import Actor, DriveError

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    rendering, rendered = asyncio.Event(), asyncio.Event()

    async def render(*_args, **_kwargs):
        rendering.set()
        await rendered.wait()
        return thread_page.ThreadPage("Memo", "# Memo\n", [s["shared"]])

    kb = dataclasses.replace(await spaces.org_space("org", "Org", purpose="knowledge"), manager=False)
    monkeypatch.setattr(thread_page, "thread_markdown", render)
    publish = asyncio.create_task(
        knowledge.publish(
            kb, Actor(kind="person", user_id=MAYA, via="app"),
            knowledge.ThreadSource(s["shared"], {}),
        )
    )
    await asyncio.wait_for(rendering.wait(), 10)
    await _source_change("private", s, monkeypatch)
    rendered.set()
    with pytest.raises(DriveError) as refused:
        await publish
    assert refused.value.code == "changed"
    assert await _live_of(s["shared"]) == []

    # ``_published_from`` renders its own page.
    _, again = await _published_from(s["shared"], by=MAYA)
    assert await _live_of(s["shared"]) == [again]


# The session's loop, which the pool's own workers run on.
@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("change", ["update", "unpublish"])
async def test_a_takedown_mark_waits_for_a_change_that_read_its_entry_not_owed(
    change, patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch,
    test_db_pool,
):
    """Lee updates his entry of the shared thread from a Drive file, or
    unpublishes it, and has read it owed nothing when Maya makes the thread
    private: the mark waits for his change to commit, then covers what it
    wrote, so the takedown removes the new version, or purges the entry from
    the trash, rather than leaving either behind a check that missed it."""
    from src.server.database.drive import publications, spaces
    from src.server.services.drive import knowledge
    from src.server.services.drive.service import Actor
    from tests.integration.drive_helpers import save_text, waiting_on_a_lock

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, root = await _published_from(s["shared"])
    mine = await spaces.personal_space(LEE)
    await save_text(mine, "memo.md", "# From the Drive\n")
    lee = Actor(kind="person", user_id=LEE, via="app")
    read, resume = asyncio.Event(), asyncio.Event()
    holder = {}
    last_seq = publications.last_seq

    async def read_and_wait(tx, root_entry_id):
        found = await last_seq(tx, root_entry_id)
        assert found is not None and not found[1]
        holder["conn"] = tx.cur.connection
        read.set()
        await resume.wait()
        return found

    monkeypatch.setattr(publications, "last_seq", read_and_wait)
    rows = await knowledge.live_rows(kb, root)
    if change == "update":
        changing = knowledge.publish(kb, lee, knowledge.DriveSource(mine, "memo.md"), update=rows)
    else:
        changing = knowledge.unpublish(kb, rows, lee)
    task = asyncio.create_task(changing)
    await asyncio.wait_for(read.wait(), 10)
    flip = asyncio.create_task(_source_change("private", s, monkeypatch))
    try:
        await waiting_on_a_lock(test_db_pool, holder["conn"])
    finally:
        resume.set()
        changed, flipped = await asyncio.gather(task, flip, return_exceptions=True)
    assert not isinstance(changed, BaseException), changed
    assert not isinstance(flipped, BaseException), flipped
    if change == "update":
        assert [r["seq"] for r in await knowledge.live_rows(kb, root)] == [1, 2]
    (job,) = await _owed()
    assert job["payload"]["roots"] == [{"space_id": kb.space_id, "root_entry_id": root}]
    await _drain()
    assert not await _live_entry(kb, root)
    assert await _trashed(kb) == []


async def test_entries_whose_takedown_keeps_failing_do_not_hold_the_sweep_back(
    patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Nate keeps the work inside, owing both entries a takedown, and their
    job is gone. The one owed first fails every time; with one entry a pass,
    the next pass tries the other, not the failing one again."""
    from src.server.database.drive.reads import fetch
    from src.server.services.drive import knowledge, knowledge_takedown

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, failing = await _published_from(s["shared"])
    _, other = await _published_from(s["private"], by=MAYA)
    await _source_change("kept_in", s, monkeypatch)
    await fetch("DELETE FROM hook_outbox RETURNING 1", {})
    await fetch(
        "UPDATE kb_entries SET takedown_owed_at = now() - CASE root_entry_id"
        " WHEN %(failing)s::uuid THEN interval '20 minutes' ELSE interval '15 minutes' END"
        " WHERE takedown_owed_at IS NOT NULL RETURNING 1",
        {"failing": failing},
    )
    take_down = knowledge.take_down_owed
    tried: list[str] = []

    async def failing_one(space, root, actor, detail):
        tried.append(root)
        if root == failing:
            raise RuntimeError("storage unavailable")
        return await take_down(space, root, actor, detail)

    monkeypatch.setattr(knowledge, "take_down_owed", failing_one)
    monkeypatch.setattr(knowledge_takedown, "OWED_PER_PASS", 1)
    assert await knowledge_takedown.sweep_owed() == 0
    assert await knowledge_takedown.sweep_owed() == 1
    assert tried == [failing, other]
    assert not await _live_entry(kb, other) and await _live_entry(kb, failing)
    # Owed still, and tried again on the pass after.
    assert await knowledge_takedown.sweep_owed() == 0
    assert tried == [failing, other, failing]


async def test_a_copy_of_a_thread_entry_from_another_knowledge_base_goes_down_with_it(
    patched_get_db_connection, cleanup_tables, knowledge_writes, monkeypatch
):
    """Lee publishes the shared thread to the organization's knowledge base
    and that entry's file from there to his team's. Once Maya makes the
    thread private, the copy is refused until the takedown runs, which takes
    both entries down."""
    import dataclasses

    from src.server.database.drive import publications, spaces
    from src.server.services.drive import knowledge
    from src.server.services.drive.service import Actor, DriveError

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    kb, root = await _published_from(s["shared"])
    team_kb = dataclasses.replace(
        await spaces.team_space("org", "t1", "Research", purpose="knowledge"), manager=False
    )
    lee = Actor(kind="person", user_id=LEE, via="app")
    path = (await publications.entry(kb.space_id, root=root))["path"]
    copy = await knowledge.publish(team_kb, lee, knowledge.DriveSource(kb, path))
    assert copy.publication["source_thread_id"] is None
    assert sorted(await _live_of(s["shared"])) == sorted([root, copy.root_entry_id])

    await _source_change("private", s, monkeypatch)
    with pytest.raises(DriveError) as refused:
        await knowledge.publish(team_kb, lee, knowledge.DriveSource(kb, path), to="again.md")
    assert refused.value.code == "not_found"
    await _drain()
    assert not await _live_entry(kb, root)
    assert not await _live_entry(team_kb, copy.root_entry_id)
