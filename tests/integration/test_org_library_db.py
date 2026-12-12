"""The organization library against a real Postgres.

The library lists skills: each item keeps its own snapshot, and a member's
copy installed from it has an update once the snapshot moves on; the table
takes no thread or file. Removal is scoped to the publisher or to the
organization the console names.
"""

from __future__ import annotations

import uuid

import psycopg
import pytest
import pytest_asyncio

from src.server.database import org_library as library

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

ORG = "org-lib-a"
OTHER_ORG = "org-lib-b"


@pytest_asyncio.fixture(loop_scope="session")
async def seeded(patched_get_db_connection, test_db_pool):
    """A publisher with a shared thread, and a second member."""
    from src.server.database.user import create_user
    from src.server.database.workspace import create_workspace

    tag = uuid.uuid4().hex[:10]
    publisher, member = f"lib-pub-{tag}", f"lib-mem-{tag}"
    for user_id in (publisher, member):
        await create_user(user_id=user_id, email=f"{user_id}@example.com", name=user_id)
    ws = str((await create_workspace(user_id=publisher, name="Lib", status="running"))["workspace_id"])
    thread = str(uuid.uuid4())
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "INSERT INTO conversation_threads (conversation_thread_id, workspace_id,"
            " current_status, thread_index, title, is_shared, share_token)"
            " VALUES (%s, %s, 'completed', 0, 'Q3 notes', true, %s)",
            (thread, ws, f"tok{tag}"),
        )
    try:
        yield {"publisher": publisher, "member": member, "ws": ws, "thread": thread}
    finally:
        async with test_db_pool.connection() as conn:
            await conn.execute("DELETE FROM org_library_items WHERE publisher_id = %s", (publisher,))
            await conn.execute("DELETE FROM user_skills WHERE user_id IN (%s, %s)", (publisher, member))
            await conn.execute("DELETE FROM workspaces WHERE workspace_id = %s", (ws,))
            await conn.execute("DELETE FROM users WHERE user_id IN (%s, %s)", (publisher, member))


async def _listed(org: str = ORG, **kw) -> list[str]:
    rows, _ = await library.list_items(org, **kw)
    return [r["item_id"] for r in rows]


async def _publish_skill(s: dict, content_hash: str = "sha256:" + "1" * 64, name: str = "dcf"):
    return await library.publish_skill(
        org_id=ORG, publisher_id=s["publisher"], skill_name=name, title=None,
        summary="Discounted cash flow", content_hash=content_hash, archive_key=None,
        archive_blob=b"zip-" + content_hash.encode(), archive_bytes=8,
    )


async def test_a_skill_snapshot_is_listed_installed_and_updated(seeded, test_db_pool):
    item, created, superseded = await _publish_skill(seeded)
    assert created and superseded is None
    member = seeded["member"]
    assert await library.own_skill_origin(member, "dcf") == (False, None)
    row = await library.get_item(item, viewer=member)
    assert (row["title"], row["installed_hash"]) == ("dcf", None)

    async with test_db_pool.connection() as conn:
        await conn.execute(
            "INSERT INTO user_skills (user_id, name, content_hash, archive_blob, org_library_item_id)"
            " VALUES (%s, 'dcf', %s, 'zip', %s)",
            (member, "sha256:" + "1" * 64, item),
        )
    assert await library.own_skill_origin(member, "dcf") == (True, item)
    row = await library.get_item(item, viewer=member)
    assert row["installed_hash"] == row["content_hash"]

    again, created, _ = await _publish_skill(seeded, "sha256:" + "2" * 64)
    assert (again, created) == (item, False)
    row = await library.get_item(item, viewer=member)
    assert row["installed_hash"] != row["content_hash"]
    assert await library.skill_archive(item) == (None, b"zip-sha256:" + b"2" * 64)
    assert await _listed(viewer=member) == [item]
    assert await _listed(OTHER_ORG) == []


async def test_the_library_holds_skills_only(seeded, test_db_pool):
    """Threads and files are published to the knowledge base; the table
    refuses a row of either (migration 167)."""
    async with test_db_pool.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation):
            await conn.execute(
                "INSERT INTO org_library_items (org_id, kind, title, publisher_id, thread_id)"
                " VALUES (%s, 'thread', 'Q3 notes', %s, %s)",
                (ORG, seeded["publisher"], seeded["thread"]),
            )


async def test_removal_is_scoped_to_the_publisher_or_the_organization(seeded):
    item, _, _ = await _publish_skill(seeded)
    assert await library.remove(item, publisher_id=seeded["member"]) is None
    assert await library.remove(item, org_id=OTHER_ORG) is None
    assert await library.edit(item, publisher_id=seeded["member"], title="x", summary=None) is False
    removed = await library.remove(item, org_id=ORG)
    assert removed["publisher_id"] == seeded["publisher"]
    assert await library.get_item(item) is None
    with pytest.raises(ValueError):
        await library.remove(item)


async def test_the_listing_pages_newest_first(seeded):
    first, _, _ = await _publish_skill(seeded, name="a")
    second, _, _ = await _publish_skill(seeded, name="b")
    rows, cursor = await library.list_items(ORG, limit=1)
    assert [r["item_id"] for r in rows] == [second]
    rows, cursor = await library.list_items(ORG, limit=1, cursor=cursor)
    assert ([r["item_id"] for r in rows], cursor) == ([first], None)
