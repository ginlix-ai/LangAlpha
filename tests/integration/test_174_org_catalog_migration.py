"""174 against real PostgreSQL: the library's skills move into the catalog,
and the catalog's own SQL runs on the tables it makes.

Seeds a database at 173 with two organizations' libraries, upgrades to 174
and checks the move (newest row wins a name collision; 173's kind check
leaves only skill rows to exist, so a thread or file item cannot be seeded)
and the guard that makes the library's skill rows read-only, then the
documented rollback to 173 and the upgrade again, since the move must give
the same result when it runs a second time.

The reach rule is one SQL fragment that a listing and the agent's delivery
share; a later test pins it on real rows, and the last one a write that
waited for the item's lock while a maintainer was removed.
"""

from __future__ import annotations

import asyncio
import tempfile
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
import pytest
import pytest_asyncio

from tests.integration.test_117_legacy_annotations_to_layers_migration import (
    _alembic,
    _uri,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

SCRATCH_DB = "langalpha_migration_174"
CATALOG_TABLES = {
    "org_catalog_items",
    "org_catalog_versions",
    "org_catalog_maintainers",
    "org_catalog_requests",
    "org_catalog_events",
}
NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)


@pytest_asyncio.fixture
async def scratch():
    admin = _uri("postgres")

    async def _recreate(create: bool) -> None:
        async with await psycopg.AsyncConnection.connect(admin, autocommit=True) as c:
            await c.execute(f'DROP DATABASE IF EXISTS "{SCRATCH_DB}"')
            if create:
                await c.execute(f'CREATE DATABASE "{SCRATCH_DB}"')

    await _recreate(create=True)
    try:
        with pytest.MonkeyPatch.context() as mp, tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "agent_config.yaml"
            config.write_text("{}\n")
            mp.setenv("LANGALPHA_CONFIG_FILE", str(config))
            yield _uri(SCRATCH_DB)
    finally:
        await _recreate(create=False)


async def _tables(c) -> set[str]:
    rows = await (
        await c.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
    ).fetchall()
    return {r[0] for r in rows}


async def _seed(c) -> None:
    await c.execute("INSERT INTO users (user_id, email) VALUES ('u-old', 'old@example.com')")
    await c.execute("INSERT INTO users (user_id, email) VALUES ('u-new', 'new@example.com')")
    await c.execute("INSERT INTO users (user_id, email) VALUES ('u-b', 'b@example.com')")
    skill = (
        "INSERT INTO org_library_items (org_id, kind, title, summary, publisher_id, skill_name,"
        " content_hash, archive_key, archive_blob, archive_bytes, published_at, updated_at)"
        " VALUES (%s, 'skill', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
    )
    # One name published twice in org-a: the newer row (u-new, keyed archive) must win.
    await c.execute(
        skill,
        ("org-a", "DCF", "old summary", "u-old", "dcf", "sha256:old", None, b"zip", 3,
         NOW - timedelta(days=2), NOW - timedelta(days=2)),
    )
    await c.execute(
        skill,
        ("org-a", "DCF", "new summary", "u-new", "dcf", "sha256:new", "skills/org-a/dcf.zip", None, 99,
         NOW - timedelta(days=3), NOW - timedelta(days=1)),
    )
    await c.execute(
        skill,
        ("org-b", "DCF", "b summary", "u-b", "dcf", "sha256:b", None, b"zipb", 4, NOW, NOW),
    )


async def _check_moved(c) -> None:
    items = await (
        await c.execute(
            "SELECT org_id, name, kind, live_version, last_version, draft_version, audience_org,"
            " created_by, item_id FROM org_catalog_items ORDER BY org_id"
        )
    ).fetchall()
    assert [(r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7]) for r in items] == [
        ("org-a", "dcf", "skill", 1, 1, None, True, "u-new"),
        ("org-b", "dcf", "skill", 1, 1, None, True, "u-b"),
    ]
    ids = {r[0]: r[8] for r in items}

    versions = await (
        await c.execute(
            "SELECT item_id, version, note, publisher_id, description, source_kind,"
            " content_hash, archive_key, archive_blob, archive_bytes, went_live_at"
            " FROM org_catalog_versions"
        )
    ).fetchall()
    by_item = {r[0]: r for r in versions}
    assert len(versions) == 2
    a = by_item[ids["org-a"]]
    assert a[1:8] == (1, "Moved from the organization library", "u-new", "new summary",
                      "library", "sha256:new", "skills/org-a/dcf.zip")
    assert a[8] is None and a[9] == 99
    assert a[10] == NOW - timedelta(days=1), "a moved version was live as of its library row"
    b = by_item[ids["org-b"]]
    assert b[3] == "u-b" and b[4] == "b summary" and b[6] == "sha256:b"
    assert b[7] is None and bytes(b[8]) == b"zipb" and b[9] == 4 and b[10] == NOW

    maintainers = await (
        await c.execute("SELECT item_id, user_id, added_by FROM org_catalog_maintainers")
    ).fetchall()
    assert sorted(maintainers, key=lambda r: r[1]) == sorted(
        [(ids["org-a"], "u-new", "u-new"), (ids["org-b"], "u-b", "u-b")], key=lambda r: r[1]
    )

    events = await (
        await c.execute("SELECT item_id, org_id, action, actor_id, version FROM org_catalog_events")
    ).fetchall()
    assert sorted(events, key=lambda r: r[1]) == [
        (ids["org-a"], "org-a", "moved", "u-new", 1),
        (ids["org-b"], "org-b", "moved", "u-b", 1),
    ]


async def _check_library_untouched(c) -> None:
    rows = await (
        await c.execute(
            "SELECT kind, count(*) FROM org_library_items GROUP BY kind ORDER BY kind"
        )
    ).fetchall()
    assert rows == [("skill", 3)]


async def _guard_exists(c) -> bool:
    row = await (
        await c.execute(
            "SELECT count(*) FROM pg_trigger WHERE tgname = 'org_library_skills_read_only'"
        )
    ).fetchone()
    return row[0] == 1


async def _check_library_guarded(c) -> None:
    """A skill row refuses every write; a row of another kind does not, so
    a thread's or share link's cascade still deletes its row. 167's kind
    check admits only skill rows, so it is lifted to seed one."""
    for sql in (
        "DELETE FROM org_library_items WHERE kind = 'skill'",
        "UPDATE org_library_items SET title = 'x' WHERE kind = 'skill'",
        "INSERT INTO org_library_items (org_id, kind, title, publisher_id, skill_name,"
        " content_hash, archive_blob, archive_bytes) VALUES ('org-a', 'skill', 't', 'u-b',"
        " 'new', 'sha256:n', 'z', 1)",
    ):
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction, match="migration 174"):
            await c.execute(sql)
    await c.execute("ALTER TABLE org_library_items DROP CONSTRAINT org_library_items_kind")
    await c.execute(
        "INSERT INTO org_library_items (org_id, kind, title, publisher_id)"
        " VALUES ('org-a', 'file', 'f', 'u-b')"
    )
    deleted = await c.execute("DELETE FROM org_library_items WHERE kind = 'file'")
    assert deleted.rowcount == 1


async def test_174_move_down_and_up_again(scratch):
    await _alembic(scratch, "upgrade", "173")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        await _seed(c)

    await _alembic(scratch, "upgrade", "174")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        assert CATALOG_TABLES <= await _tables(c)
        await _check_moved(c)
        await _check_library_untouched(c)
        await _check_library_guarded(c)
        await _check_library_untouched(c)

    await _alembic(scratch, "downgrade", "173")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        assert not CATALOG_TABLES & await _tables(c)
        assert not await _guard_exists(c)
        await _check_library_untouched(c)

    await _alembic(scratch, "upgrade", "174")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        await _check_moved(c)
        await _check_library_untouched(c)
        assert await _guard_exists(c)


async def _seed_reach(c) -> dict[str, str]:
    """Items of org-a as ``u-me`` (in team t1) stands with them, by name."""
    for user in ("u-me", "u-other"):
        await c.execute("INSERT INTO users (user_id, email) VALUES (%s, %s)", (user, f"{user}@x.test"))
    items = {
        # name: (live, draft, last, audience_org, audience_teams, maintained by u-me);
        # u-me publishes the last version of the items they maintain but their-draft
        "org-wide": (1, None, 1, True, [], False),
        "team-t1": (1, None, 1, False, ["t1"], False),
        "team-t2": (1, None, 1, False, ["t2"], False),
        "down": (None, None, 1, True, [], False),
        "my-draft": (1, 2, 2, False, [], True),
        "mine-live": (1, None, 1, False, ["t2"], True),
        "their-draft": (1, 2, 2, False, [], True),
    }
    ids = {}
    for name, (live, draft, last, org, teams, mine) in items.items():
        row = await (
            await c.execute(
                "INSERT INTO org_catalog_items (org_id, kind, name, created_by, live_version,"
                " draft_version, last_version, audience_org, audience_team_ids)"
                " VALUES ('org-a', 'skill', %s, 'u-other', NULL, NULL, 0, %s, %s)"
                " RETURNING item_id::text",
                (name, org, teams),
            )
        ).fetchone()
        ids[name] = row[0]
        for v in range(1, last + 1):
            mine_last = mine and v == last and name != "their-draft"
            await c.execute(
                "INSERT INTO org_catalog_versions (item_id, version, note, publisher_id,"
                " content_hash, archive_bytes, source_kind, archive_blob)"
                " VALUES (%s, %s, 'n', %s, %s, 3, 'upload', 'zip')",
                (row[0], v, "u-me" if mine_last else "u-other", f"sha256:{name}-{v}"),
            )
        await c.execute(
            "UPDATE org_catalog_items SET live_version = %s, draft_version = %s, last_version = %s"
            " WHERE item_id = %s",
            (live, draft, last, row[0]),
        )
        await c.execute(
            "INSERT INTO org_catalog_maintainers (item_id, user_id, added_by) VALUES (%s, 'u-other', 'u-other')",
            (row[0],),
        )
        if mine:
            await c.execute(
                "INSERT INTO org_catalog_maintainers (item_id, user_id, added_by) VALUES (%s, 'u-me', 'u-me')",
                (row[0],),
            )
    await c.execute(
        "INSERT INTO user_skills (user_id, name, content_hash, archive_blob)"
        " VALUES ('u-me', 'team-t1', 'sha256:own', 'zip')"
    )
    return ids


async def test_174_tables_answer_the_catalogs_reads_and_writes(scratch, monkeypatch):
    from src.server.database import org_catalog as db

    await _alembic(scratch, "upgrade", "174")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        ids = await _seed_reach(c)

        @asynccontextmanager
        async def on_scratch(conn=None):
            yield conn if conn is not None else c

        monkeypatch.setattr(db, "get_db_connection", on_scratch)
        me = {"user_id": "u-me", "team_ids": {"t1"}}

        listed = {r["name"]: r for r in await db.list_items("org-a", **me)}
        reached = {n for n, r in listed.items() if r["reaches_me"]}
        assert reached == {"org-wide", "team-t1", "my-draft"}
        assert {n for n, r in listed.items() if r["maintainer"]} == {"my-draft", "mine-live", "their-draft"}
        assert {n for n, r in listed.items() if r["shadows_own"]} == {"team-t1"}
        assert listed["my-draft"]["last_hash"] == "sha256:my-draft-2"

        delivered = {r["name"]: r for r in await db.delivered_versions("org-a", "u-me", {"t1"})}
        assert set(delivered) == reached, "a listing and the agent agree on what reaches"
        assert (delivered["my-draft"]["catalog_version"], delivered["my-draft"]["catalog_draft"]) == (2, True)
        assert delivered["org-wide"]["catalog_draft"] is False

        async with db.write_item(ids["my-draft"], "org-a", user_id="u-me") as tx:
            assert tx is not None
            assert (tx.item["maintainer"], tx.item["last_hash"]) == (True, "sha256:my-draft-2")
            maintainers = await db.list_maintainers(tx.item_id, conn=tx.conn)
            assert {m["user_id"] for m in maintainers} == {"u-me", "u-other"}
            assert (await db.get_version(tx.item_id, 2, conn=tx.conn))["content_hash"] == "sha256:my-draft-2"
            await tx.remove_maintainer("u-me")
            assert tx.item["maintainer"] is False
            await tx.set_pointers(live=2, draft=None)
        assert (await db.get_item(ids["my-draft"]))["live_version"] == 2
        went_live = {v["version"]: v["went_live_at"] for v in await db.list_versions(ids["my-draft"])}
        assert went_live[2] is not None and went_live[1] is None, "only a version made live is marked"

        async with db.write_item(ids["team-t2"], "org-a", user_id="u-other") as tx:
            team = await tx.add_request(
                org=False, team_ids=["t1"], team_names={}, note="", requested_by="u-other"
            )
            org = await tx.add_request(
                org=True, team_ids=[], team_names={}, note="", requested_by="u-other"
            )
            await tx.set_audience(org=False, team_ids=["t2", "t3"], team_names={})
            assert await tx.settle_covered("adm") == []
            await tx.set_audience(org=True, team_ids=[], team_names={})
            assert set(await tx.settle_covered("adm")) == {team, org}, "the whole org covers any team"

        async with db.write_item_by_name("org-a", "fresh", "u-me", create=True) as tx:
            assert tx is not None and tx.created and tx.item["last_hash"] is None
            await tx.add_maintainer("u-me", "u-me")
            assert tx.item["maintainer"] is True
            await tx.add_version(
                note="n", publisher_id="u-me", description="d", content_hash="sha256:fresh",
                archive_key=None, archive_blob=b"zip", archive_bytes=3, file_count=1,
                source_kind="upload", source_workspace_id=None,
            )
            assert tx.item["last_hash"] == "sha256:fresh"
        async with db.write_item_by_name("org-a", "nothing", "u-me", create=False) as tx:
            assert tx is None


async def test_a_draft_and_its_description_stay_with_whoever_may_maintain_the_item(scratch, monkeypatch):
    """A draft reaches its publisher only while they maintain the item or
    admin the organization, and a version never live lends its description
    to no one else."""
    from src.server.database import org_catalog as db

    await _alembic(scratch, "upgrade", "174")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as c:
        ids = await _seed_reach(c)
        await c.execute("UPDATE org_catalog_versions SET description = 'v' || version")

        @asynccontextmanager
        async def on_scratch(conn=None):
            yield conn if conn is not None else c

        monkeypatch.setattr(db, "get_db_connection", on_scratch)

        async def seen(admin: bool) -> tuple[dict, dict]:
            listed = {r["name"]: r for r in await db.list_items("org-a", user_id="u-me", team_ids={"t1"}, admin=admin)}
            delivered = {r["name"]: r for r in await db.delivered_versions("org-a", "u-me", {"t1"}, admin=admin)}
            return listed, delivered

        await c.execute(
            "DELETE FROM org_catalog_maintainers WHERE item_id = %s AND user_id = 'u-me'",
            (ids["my-draft"],),
        )
        listed, delivered = await seen(admin=False)
        assert "my-draft" not in delivered and listed["my-draft"]["reaches_me"] is False
        listed, delivered = await seen(admin=True)
        assert delivered["my-draft"]["catalog_version"] == 2 and listed["my-draft"]["reaches_me"]

        # "down": nothing live, its one version never was.
        listed, _ = await seen(admin=False)
        assert (listed["my-draft"]["description"], listed["down"]["description"]) == ("v1", "")
        listed, _ = await seen(admin=True)
        assert listed["down"]["description"] == "v1"
        await c.execute(
            "UPDATE org_catalog_versions SET went_live_at = now() WHERE item_id = %s",
            (ids["down"],),
        )
        listed, _ = await seen(admin=False)
        assert listed["down"]["description"] == "v1"


async def test_a_write_that_waited_for_the_lock_sees_a_maintainer_removed_meanwhile(scratch, monkeypatch):
    """Under READ COMMITTED a statement that waited for a row lock reads
    other tables as they were before the wait; the item's lock and the
    writer's standing are read in two statements so the removal counts."""
    from src.server.database import org_catalog as db

    await _alembic(scratch, "upgrade", "174")
    async with (
        await psycopg.AsyncConnection.connect(scratch, autocommit=True) as remover,
        await psycopg.AsyncConnection.connect(scratch, autocommit=True) as writer,
    ):
        ids = await _seed_reach(remover)
        item_id = ids["mine-live"]

        @asynccontextmanager
        async def on_writer(conn=None):
            yield conn if conn is not None else writer

        monkeypatch.setattr(db, "get_db_connection", on_writer)

        async def write() -> bool:
            async with db.write_item(item_id, "org-a", user_id="u-me") as tx:
                return tx.item["maintainer"]

        async with remover.transaction():
            await remover.execute(
                "SELECT 1 FROM org_catalog_items WHERE item_id = %s FOR UPDATE", (item_id,)
            )
            await remover.execute(
                "DELETE FROM org_catalog_maintainers WHERE item_id = %s AND user_id = 'u-me'",
                (item_id,),
            )
            waiting = asyncio.create_task(write())
            await asyncio.sleep(0.5)
            assert not waiting.done(), "the write waits for the item's lock"
        assert await asyncio.wait_for(waiting, 5) is False
