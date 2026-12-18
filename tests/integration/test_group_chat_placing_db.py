"""A group chat's files put in its workspace's folder, against real PostgreSQL.

The computer is a folder here and its shell this machine's: the claim, the
retry and what a post says of its files are Postgres's, and the name a file
takes is the shell's.
"""

from __future__ import annotations

import asyncio
import subprocess
import uuid
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from tests.integration import test_bot_seats_posts_db as desk
from tests.integration.test_bot_seats_posts_db import LEE, MAYA, ORG, _seed
from tests.integration.test_group_chat_files_db import _one, _upload, _write

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

_tuple_rows, accounts, feed = desk._tuple_rows, desk.accounts, desk.feed


class _Computer:
    """A computer whose disk is ``root``."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.down = False

    async def aupload_file_bytes(self, path: str, content: bytes) -> bool:
        if self.down:
            raise ConnectionError("no answer")
        Path(path).write_bytes(content)
        return True

    async def execute_bash_command(self, command: str, timeout: int = 60) -> dict:
        out = subprocess.run(["sh", "-c", command], capture_output=True, text=True)
        return {"success": out.returncode == 0, "stdout": out.stdout, "exit_code": out.returncode}


@pytest.fixture
def computer(tmp_path):
    from src.server.services.thread_posts import placing

    box = _Computer(tmp_path)
    acquired: list[tuple] = []

    @asynccontextmanager
    async def acquire(workspace_id, user_id, cause):
        acquired.append((workspace_id, user_id, cause))
        yield box, {}

    sent = AsyncMock()
    with (
        patch.object(placing, "acquire_sandbox_to_change", acquire),
        patch.object(placing, "owner_work_dir", lambda held: str(tmp_path)),
        patch.object(placing, "to_client_path", lambda box, path, root: path[len(root) + 1 :]),
        patch.object(placing, "keep_updated_after_change"),
        patch.object(placing, "publish_user_event", sent),
    ):
        yield SimpleNamespace(box=box, root=tmp_path, acquired=acquired, sent=sent)


async def _status(conn_of, ws: str, status: str) -> None:
    async with conn_of() as conn:
        await conn.execute("UPDATE workspaces SET status = %s WHERE workspace_id = %s", (status, ws))


async def _paths(post_id: str) -> list:
    from src.server.database import thread_posts as posts_db

    row = await posts_db.get_post(post_id)
    return [f["workspace_path"] for f in row["files"]]


async def test_files_wait_for_the_workspace_to_run_and_never_start_it(
    patched_get_db_connection, cleanup_tables, computer
):
    from src.server.services.thread_posts import placing

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        holder = await _one(conn, "SELECT user_id FROM workspaces WHERE workspace_id = %s", s.ws)
    (computer.root / "deck.pdf").write_bytes(b"theirs")
    await _status(patched_get_db_connection, s.ws, "stopped")
    post = (await _write(s, LEE, "hi", [await _upload(LEE), await _upload(LEE, "b.pdf", b"b")])).row

    await placing.place_post()
    assert computer.acquired == [] and await _paths(post["post_id"]) == [None, None]

    await _status(patched_get_db_connection, s.ws, "running")
    await placing.place_post()

    assert await _paths(post["post_id"]) == ["deck (2).pdf", "b.pdf"]
    assert (computer.root / "deck.pdf").read_bytes() == b"theirs"
    assert (computer.root / "deck (2).pdf").read_bytes() == b"%PDF-1.7 x"
    # As the workspace's own account, so a sender who left changes nothing.
    assert {a[1] for a in computer.acquired} == {holder}
    events = [c.args[1] for c in computer.sent.await_args_list]
    assert [(e["type"], e["workspace_path"]) for e in events] == [
        ("thread_post_file", "deck (2).pdf"), ("thread_post_file", "b.pdf"),
    ]
    # Nothing is owed after it.
    computer.acquired.clear()
    await placing.place_post()
    assert computer.acquired == []


async def test_two_workers_place_a_file_once(patched_get_db_connection, cleanup_tables, computer):
    from src.server.database import thread_post_files as files_db
    from src.server.services.thread_posts import placing

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await _status(patched_get_db_connection, s.ws, "running")
    await _write(s, LEE, "hi", [await _upload(LEE)])

    claims = await asyncio.gather(
        *[files_db.claim_unplaced(timedelta(minutes=5)) for _ in range(4)]
    )
    assert sum(c is not None for c in claims) == 1
    # Held by its claim: no pass takes it until that lapses.
    await placing.place_post()
    assert computer.acquired == []


async def test_a_computer_that_does_not_answer_is_tried_again_later(
    patched_get_db_connection, cleanup_tables, computer
):
    from src.server.services.thread_posts import placing

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await _status(patched_get_db_connection, s.ws, "running")
    post = (await _write(s, LEE, "hi", [await _upload(LEE)])).row
    computer.box.down = True
    await placing.place_post()
    assert await _paths(post["post_id"]) == [None] and len(computer.acquired) == 1

    computer.box.down = False
    await placing.place_post()
    assert len(computer.acquired) == 1  # not due yet
    async with patched_get_db_connection() as conn:
        await conn.execute("UPDATE thread_post_files SET place_after = now()")
    await placing.place_post()
    assert await _paths(post["post_id"]) == ["deck.pdf"]


async def test_a_file_given_up_is_claimed_no_more(
    patched_get_db_connection, cleanup_tables, computer
):
    """Refused for good, or out of tries, a file waits for a member's Save
    and no pass claims it again."""
    from src.server.database import thread_post_files as files_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
    await _status(patched_get_db_connection, s.ws, "running")
    post = (await _write(s, LEE, "hi", [await _upload(LEE), await _upload(LEE, "b.pdf", b"b")])).row
    first, second = [f["file_id"] for f in post["files"]]

    await files_db.retry_unplaced(first, None)
    async with patched_get_db_connection() as conn:
        await conn.execute(
            "UPDATE thread_post_files SET place_attempts = %s WHERE file_id = %s",
            (files_db.PLACE_ATTEMPTS_MAX, second),
        )
    assert await files_db.claim_unplaced(timedelta(minutes=5)) is None
    async with patched_get_db_connection() as conn:
        assert await _one(
            conn, "SELECT place_after = 'infinity' FROM thread_post_files WHERE file_id = %s", first
        )


async def _asleep(conn, owed: int) -> str:
    """A second shared workspace, stopped, whose chat has ``owed`` files
    waiting, each due before any other; its id."""
    ws, chat, holder = uuid.uuid4(), uuid.uuid4(), "shared-00000000-0000-4000-8000-0000000000aa"
    async with conn.cursor() as cur:
        await cur.execute(
            "INSERT INTO users (user_id, auth_provider) VALUES (%s, 'shared_workspace')", (holder,)
        )
        await cur.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name, dir_name, status)"
            " VALUES (%s, %s, 'Asleep', 'asleep', 'stopped')",
            (ws, holder),
        )
        await cur.execute(
            "INSERT INTO shared_workspaces (workspace_id, holder_id, org_id, created_by)"
            " VALUES (%s, %s, %s, %s)",
            (ws, holder, ORG, MAYA),
        )
        await cur.execute(
            "INSERT INTO conversation_threads (conversation_thread_id, workspace_id,"
            " current_status, thread_index, title, created_by, workspace_shared_at, group_chat)"
            " VALUES (%s, %s, 'completed', 0, 'Old chat', %s, now(), true)",
            (chat, ws, MAYA),
        )
        await cur.execute(
            "INSERT INTO thread_posts (post_id, thread_id, author_kind, user_id, number, text)"
            " SELECT md5(%s || n)::uuid, %s, 'member', %s, n, 'x'"
            " FROM generate_series(1, %s) n",
            (str(chat), chat, LEE, owed),
        )
        await cur.execute(
            "INSERT INTO thread_post_files (file_id, post_id, thread_id, user_id, ordinal, name,"
            "                               mime_type, size, content, place_after)"
            " SELECT gen_random_uuid(), md5(%s || n)::uuid, %s, %s, 0, 'old.pdf',"
            "        'application/pdf', 1, 'x', now() - interval '1 day'"
            " FROM generate_series(1, %s) n",
            (str(chat), chat, LEE, owed),
        )
    return str(ws)


async def test_a_stopped_workspaces_files_hold_up_no_claim_and_wait_for_it_to_run(
    patched_get_db_connection, cleanup_tables
):
    """The claim reads the running workspaces' chats, so files owed where the
    computer is off, older than any other, are passed over at no cost: a
    running one's file is claimed first, with none owed there nothing is,
    and once the workspace runs its files are claimed again. A file's chat
    is its post's, written with it."""
    from src.server.database import thread_post_files as files_db

    async with patched_get_db_connection() as conn:
        s = await _seed(conn)
        asleep = await _asleep(conn, 30)
    await _status(patched_get_db_connection, s.ws, "running")
    post = (await _write(s, LEE, "hi", [await _upload(LEE)])).row

    async with patched_get_db_connection() as conn:
        assert await _one(
            conn,
            "SELECT count(*) FROM thread_post_files f JOIN thread_posts p USING (post_id)"
            " WHERE f.thread_id IS DISTINCT FROM p.thread_id",
        ) == 0
    claimed = await files_db.claim_unplaced(timedelta(minutes=5))
    assert claimed["file_id"] == post["files"][0]["file_id"]
    assert (claimed["workspace_id"], claimed["thread_id"]) == (s.ws, s.shared)
    await files_db.set_placed(claimed["file_id"], "deck.pdf")
    assert await files_db.claim_unplaced(timedelta(minutes=5)) is None

    await _status(patched_get_db_connection, asleep, "deleted")
    assert await files_db.claim_unplaced(timedelta(minutes=5)) is None

    await _status(patched_get_db_connection, asleep, "running")
    claimed = await files_db.claim_unplaced(timedelta(minutes=5))
    assert claimed["workspace_id"] == asleep and claimed["name"] == "old.pdf"
