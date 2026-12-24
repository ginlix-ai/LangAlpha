"""Former memos moved into a Drive on real PostgreSQL: what each lands as,
the names two of them or a person's own file leave it, and a pass run again
after it finished or stopped partway."""

# The ``space`` fixture comes from drive_helpers; each test takes it by name.
# ruff: noqa: F811

from __future__ import annotations

import base64

import uuid

import pytest
import pytest_asyncio
from langgraph.store.memory import InMemoryStore
from langgraph.store.postgres.aio import AsyncPostgresStore
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from src.server.database.drive.records import DriveError
from src.server.services.drive import content_bytes, extract, former_memos
from src.server.services.drive import service as drive
from tests.integration.drive_helpers import person_of, save_text, space  # noqa: F401

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

PDF = b"%PDF-1.4\n\x00\xff not text \x00"


class Redis:
    """The locks and marks a pass keeps, held in the test."""

    def __init__(self):
        self.kept: dict[str, object] = {}
        self.ttl: dict[str, int | None] = {}

    async def acquire_lock(self, key, token, ttl_ms):
        return self.kept.setdefault(key, token) == token

    async def release_lock(self, key, token):
        if self.kept.get(key) == token:
            del self.kept[key]

    async def get(self, key):
        return self.kept.get(key)

    async def set(self, key, value, ttl=None):
        self.kept[key], self.ttl[key] = value, ttl
        return True


@pytest.fixture(autouse=True)
def redis(monkeypatch) -> Redis:
    held = Redis()
    monkeypatch.setattr(former_memos, "get_cache_client", lambda: held)
    return held


@pytest.fixture(autouse=True)
def database_only(monkeypatch):
    """The database holds every byte, and no reader starts on a saved PDF."""
    monkeypatch.setattr(drive, "is_storage_enabled", lambda: False)
    monkeypatch.setattr(content_bytes, "is_storage_enabled", lambda: False)
    monkeypatch.setattr(extract, "after_write", lambda space, entry: None)


async def former(space, **memos) -> InMemoryStore:
    """A store holding ``memos`` (key to row) and the catalog row beside them."""
    store, namespace = InMemoryStore(), former_memos.namespace(space.user_id)
    await store.aput(namespace, "memo.md", {"content": "- catalog", "memo_count": len(memos)})
    for key, value in memos.items():
        row = {"created_at": "2026-03-12T09:30:00+00:00", "source_kind": "upload"}
        await store.aput(namespace, key, row | {"key": key} | value)
    return store


def text(name: str, content: str, **more) -> dict:
    return {"original_filename": name, "content": content, "mime_type": "text/markdown"} | more


async def names(space, folder: str = "Memos") -> list[str]:
    return sorted(e.name for e in await drive.list_dir(space, folder))


async def moved_to(store, space, key: str) -> dict | None:
    return (await store.aget(former_memos.namespace(space.user_id), key)).value.get("moved_to")


async def test_a_memo_lands_as_the_file_that_was_uploaded(space):
    store = await former(
        space,
        **{
            "q3-notes.md": text("Q3 notes.md", "# Q3\n"),
            "valuation.pdf": {
                "original_filename": "Valuation framework.pdf",
                "mime_type": "application/pdf",
                "content": "--- Page 1 ---\nextracted",
                "original_bytes_b64": base64.b64encode(PDF).decode(),
                "source_kind": "sandbox",
            },
        },
    )
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass(moved=2)
    assert await names(space) == ["Q3 notes.md", "Valuation framework.pdf"]

    entry, versions, *_ = await drive.versions(space, "Memos/Valuation framework.pdf")
    assert entry.is_memo and entry.memo.status is None and not entry.memo.tickers
    assert entry.size == len(PDF) and entry.is_text is False
    [first] = versions
    assert (first.actor.kind, first.actor.via) == ("system", "import")
    assert first.note == "Moved from your memos. Saved from a workspace file 12 Mar 2026."

    entry, [first], *_ = await drive.versions(space, "Memos/Q3 notes.md")
    assert entry.is_memo and entry.is_text
    assert first.note == "Moved from your memos. Uploaded 12 Mar 2026."
    assert await moved_to(store, space, "q3-notes.md") == {
        "entry_id": entry.entry_id,
        "path": "Memos/Q3 notes.md",
        "at": (await moved_to(store, space, "q3-notes.md"))["at"],
        # The row's own digest as it moved; this one carries none.
        "sha256": None,
    }
    # The row is kept as it was, and the catalog is not a memo.
    assert (await store.aget(former_memos.namespace(space.user_id), "q3-notes.md")).value["content"] == "# Q3\n"
    assert await moved_to(store, space, "memo.md") is None


async def test_a_second_pass_moves_nothing(space):
    store = await former(space, **{"a.md": text("a.md", "one")})
    await former_memos.move_in(space.user_id, store)
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass()
    assert await names(space) == ["a.md"]


async def test_a_moved_memo_the_person_deleted_stays_deleted(space):
    store = await former(space, **{"a.md": text("a.md", "one")})
    await former_memos.move_in(space.user_id, store)
    await drive.trash(space, "Memos/a.md", actor=person_of(space))
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass()
    assert await names(space) == []


async def test_two_memos_of_one_name_sit_side_by_side(space):
    store = await former(
        space,
        **{"notes.md": text("Notes.md", "first"), "notes-2.md": text("notes.md", "second")},
    )
    assert (await former_memos.move_in(space.user_id, store)).moved == 2
    # The Drive holds one name per folder whatever its case.
    assert sorted(n.casefold() for n in await names(space)) == ["notes (2).md", "notes.md"]


async def test_a_file_of_the_persons_own_keeps_its_name(space):
    await save_text(space, "Memos/thesis.md", "mine")
    store = await former(space, **{"thesis.md": text("thesis.md", "uploaded")})
    assert (await former_memos.move_in(space.user_id, store)).moved == 1
    assert await names(space) == ["thesis (2).md", "thesis.md"]
    assert not (await drive.stat(space, "Memos/thesis.md")).is_memo
    assert (await drive.stat(space, "Memos/thesis (2).md")).is_memo


async def test_a_pass_that_stopped_after_saving_does_not_save_again(space):
    store = await former(space, **{"a.md": text("a.md", "one")})
    await former_memos.move_in(space.user_id, store)
    namespace = former_memos.namespace(space.user_id)
    row = dict((await store.aget(namespace, "a.md")).value)
    del row["moved_to"]
    await store.aput(namespace, "a.md", row)
    # The person has revised it since: it is still the file the move made.
    entry = await drive.stat(space, "Memos/a.md")
    await drive.write(
        space, "Memos/a.md", b"revised", actor=person_of(space), if_match=entry.sha256
    )

    assert (await former_memos.move_in(space.user_id, store)).moved == 1
    assert await names(space) == ["a.md"]
    assert (await moved_to(store, space, "a.md"))["entry_id"] == entry.entry_id


async def test_a_file_named_memos_sends_them_to_a_folder_beside_it(space):
    await save_text(space, "Memos", "a file, not a folder")
    store = await former(space, **{"a.md": text("a.md", "one")})
    assert (await former_memos.move_in(space.user_id, store)).moved == 1
    assert await names(space, "Memos (2)") == ["a.md"]


async def test_a_full_drive_still_takes_them(space, monkeypatch):
    async def none_left(found):
        return 0

    monkeypatch.setattr(drive, "allowance", none_left)
    with pytest.raises(DriveError) as refused:
        await drive.write(space, "own.bin", PDF, actor=person_of(space))
    assert refused.value.code == "over_quota"

    store = await former(space, **{"a.md": text("a.md", "one")})
    assert (await former_memos.move_in(space.user_id, store)).moved == 1


async def test_a_memo_whose_original_cannot_be_read_waits_for_the_next_pass(space):
    store = await former(
        space,
        **{
            "gone.pdf": {
                "original_filename": "gone.pdf",
                "mime_type": "application/pdf",
                "binary_ref": {"storage": "r2", "content_type": "application/pdf"},
            },
            "a.md": text("a.md", "one"),
        },
    )
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass(moved=1, left=1)
    assert await names(space) == ["a.md"]
    assert await moved_to(store, space, "gone.pdf") is None


async def test_a_pass_another_worker_holds_is_left_to_it(space, redis):
    store = await former(space, **{"a.md": text("a.md", "one")})
    redis.kept[f"drive:former-memos:{space.user_id}"] = "another worker"
    assert await former_memos.move_in(space.user_id, store) is None
    assert await drive.list_dir(space, "") == []


async def test_a_settled_person_is_not_listed_again(space):
    store = await former(space, **{"a.md": text("a.md", "one")})
    await former_memos.settle(space.user_id, store)
    assert await names(space) == ["a.md"]

    class Unread:
        async def asearch(self, *args, **kwargs):
            raise AssertionError("the store was listed again")

    await former_memos.settle(space.user_id, Unread())


async def test_nothing_moves_where_the_drive_is_off(space, redis, monkeypatch):
    async def off(user_id):
        return False

    monkeypatch.setattr(drive, "enabled", off)
    await former_memos.settle(space.user_id, await former(space, **{"a.md": text("a.md", "one")}))
    assert await drive.list_dir(space, "") == []
    assert redis.kept == {}


async def test_a_pass_stands_for_long_only_once_another_confirms_it(space, redis):
    settled = f"drive:former-memos:settled:{space.user_id}"
    store = await former(space, **{"a.md": text("a.md", "one")})

    async def waits() -> int:
        await former_memos.settle(space.user_id, store)
        del redis.kept[settled]
        return redis.ttl.pop(settled)

    # A server from before the move can still add a row after the first pass.
    assert await waits() == former_memos._RECHECK_S
    assert await waits() == former_memos._SETTLED_S

    unreadable = {"original_filename": "gone.pdf", "binary_ref": {"storage": "r2"}}
    await store.aput(former_memos.namespace(space.user_id), "gone.pdf", unreadable)
    assert await waits() == former_memos._RETRY_S


async def test_a_pass_that_fails_is_not_run_again_at_every_reach(space, redis, monkeypatch):
    async def down(user_id, name):
        raise RuntimeError("the database is away")

    monkeypatch.setattr(drive, "reach", down)
    with pytest.raises(RuntimeError):
        await former_memos.settle(space.user_id, await former(space, **{"a.md": text("a.md", "one")}))
    settled = f"drive:former-memos:settled:{space.user_id}"
    assert redis.ttl[settled] == former_memos._FAILED_S
    assert f"drive:former-memos:{space.user_id}" not in redis.kept


async def test_two_memos_of_one_name_and_the_same_bytes_stay_two_files(space):
    store = await former(
        space, **{"x.md": text("x.md", "same"), "x-2.md": text("x.md", "same")}
    )
    assert (await former_memos.move_in(space.user_id, store)).moved == 2
    assert await names(space) == ["x (2).md", "x.md"]
    went = {(await moved_to(store, space, key))["entry_id"] for key in ("x.md", "x-2.md")}
    assert len(went) == 2
    # A pass that saved both and wrote neither down finds each its own file.
    namespace = former_memos.namespace(space.user_id)
    for key in ("x.md", "x-2.md"):
        row = dict((await store.aget(namespace, key)).value)
        del row["moved_to"]
        await store.aput(namespace, key, row)
    assert (await former_memos.move_in(space.user_id, store)).moved == 2
    assert await names(space) == ["x (2).md", "x.md"]
    assert {(await moved_to(store, space, key))["entry_id"] for key in ("x.md", "x-2.md")} == went


async def test_a_memo_moved_by_a_pass_beside_this_one_keeps_its_file_to_itself(space, monkeypatch):
    store = await former(space, **{"x.md": text("x.md", "same")})
    assert (await former_memos.move_in(space.user_id, store)).moved == 1
    namespace = former_memos.namespace(space.user_id)
    await store.aput(namespace, "x-2.md", text("x.md", "same"))

    # This pass listed before the other wrote on the first row where it went.
    async def listed_before(store, namespace):
        return ["x.md", "x-2.md"], set()

    monkeypatch.setattr(former_memos, "_waiting", listed_before)
    assert (await former_memos.move_in(space.user_id, store)).moved == 1
    assert await names(space) == ["x (2).md", "x.md"]
    went = {(await moved_to(store, space, key))["entry_id"] for key in ("x.md", "x-2.md")}
    assert len(went) == 2


async def test_a_folder_of_the_memos_name_leaves_it_a_name_beside(space):
    await drive.mkdir(space, "Memos/notes.md")
    store = await former(space, **{"notes.md": text("notes.md", "one")})
    assert (await former_memos.move_in(space.user_id, store)).moved == 1
    assert await names(space) == ["notes (2).md", "notes.md"]


async def test_a_small_allowance_does_not_hold_a_memo_back(space, monkeypatch):
    async def none_left(found):
        return 0

    # Where uploads go in parts, the allowance is also the largest file.
    monkeypatch.setattr(drive, "allowance", none_left)
    monkeypatch.setattr(drive, "is_storage_enabled", lambda: True)
    monkeypatch.setattr(drive, "multipart_enabled", lambda: True)
    assert (await drive.limits(space)).max_request_bytes == 0

    store = await former(space, **{"a.md": text("a.md", "one")})
    assert (await former_memos.move_in(space.user_id, store)).moved == 1


async def test_an_original_gone_for_good_leaves_the_text_read_from_it(space, monkeypatch):
    monkeypatch.setattr(former_memos, "is_storage_enabled", lambda: False)
    store = await former(
        space,
        **{
            "gone.pdf": {
                "original_filename": "Gone.pdf",
                "mime_type": "application/pdf",
                "content": "--- Page 1 ---\n\nextracted",
                # With no object storage, nothing can read it again.
                "binary_ref": {"storage": "r2", "key": "memo/u/1"},
            }
        },
    )
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass(moved=1)
    assert await names(space) == ["Gone.pdf.txt"]
    entry, [first], *_ = await drive.versions(space, "Memos/Gone.pdf.txt")
    assert entry.is_memo and entry.is_text
    assert first.note == (
        "Moved from your memos. The original file could not be read, so this is "
        "its text. Uploaded 12 Mar 2026."
    )


async def test_a_pdf_filed_under_its_key_is_still_read_as_a_pdf(space):
    row = {
        # No name the Drive takes, so the file is named by the row's key.
        "original_filename": "",
        "mime_type": "application/pdf",
        "content": "--- Page 1 ---\nextracted",
        "original_bytes_b64": base64.b64encode(PDF).decode(),
    }
    store = await former(space, **{"scan": row})
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass(moved=1)
    assert await names(space) == ["scan"]
    entry, held = await drive.content(space, "Memos/scan")
    assert extract.reader(entry.name, held.content_type, held.is_text) == "pdf"


async def test_the_text_of_a_gone_original_keeps_the_longest_name_the_drive_takes(
    space, monkeypatch
):
    monkeypatch.setattr(former_memos, "is_storage_enabled", lambda: False)
    longest = "备" * 83 + "ab.pdf"
    assert len(longest.encode()) == 255
    row = {
        "original_filename": longest,
        "mime_type": "application/pdf",
        "content": "extracted",
        "binary_ref": {"storage": "r2", "key": "memo/u/1"},
    }
    store = await former(space, **{"long.pdf": row})
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass(moved=1)
    assert await names(space) == ["备" * 83 + "ab.txt"]


async def test_a_memo_saved_again_while_it_moves_waits_and_keeps_what_was_saved(space, monkeypatch):
    store = await former(space, **{"a.md": text("a.md", "one")})
    namespace = former_memos.namespace(space.user_id)
    file = former_memos._file

    async def file_then_an_edit_lands(*args):
        entry = await file(*args)
        row = (await store.aget(namespace, "a.md")).value
        await store.aput(namespace, "a.md", row | {"content": "two"})
        return entry

    monkeypatch.setattr(former_memos, "_file", file_then_an_edit_lands)
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass(left=1)
    assert (await store.aget(namespace, "a.md")).value["content"] == "two"

    monkeypatch.setattr(former_memos, "_file", file)
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass(moved=1)
    assert await names(space) == ["a (2).md", "a.md"]
    assert (await moved_to(store, space, "a.md"))["path"] == "Memos/a (2).md"


async def test_a_memo_edited_after_it_moved_is_filed_again_beside_the_first(space):
    store = await former(space, **{"a.md": text("a.md", "one", sha256="1")})
    namespace = former_memos.namespace(space.user_id)
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass(moved=1)
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass()

    # A server from before the move saves the row whole, the mark with it.
    row = (await store.aget(namespace, "a.md")).value
    await store.aput(namespace, "a.md", row | {"description": "regenerated"})
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass()
    await store.aput(namespace, "a.md", row | {"content": "two", "sha256": "2"})
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass(moved=1)

    assert await names(space) == ["a (2).md", "a.md"]
    assert (await moved_to(store, space, "a.md"))["path"] == "Memos/a (2).md"
    for path, held in (("Memos/a.md", b"one"), ("Memos/a (2).md", b"two")):
        assert (await drive.stat(space, path)).sha256 == await content_bytes.digest(held)
    assert await former_memos.move_in(space.user_id, store) == former_memos.Pass()


@pytest_asyncio.fixture(loop_scope="session")
async def kept(test_db_uri):
    """The kind of store the server keeps them in, on the test database."""
    async with AsyncPostgresStore.from_conn_string(test_db_uri) as store:
        await store.setup()
        yield store


@pytest_asyncio.fixture(loop_scope="session")
async def pooled(test_db_uri, kept):
    """That store on a pool, as the server builds it."""
    async with AsyncConnectionPool(
        test_db_uri, min_size=1, max_size=2, kwargs={"autocommit": True, "row_factory": dict_row}
    ) as pool:
        yield AsyncPostgresStore(conn=pool)


async def test_a_row_is_marked_only_as_it_was_read(space, pooled):
    namespace = former_memos.namespace(space.user_id)
    went = {"entry_id": "e", "path": "Memos/a.md", "at": "2026-12-06T00:00:00+00:00"}
    await pooled.aput(namespace, "a.md", text("a.md", "one"))
    seen = await pooled.aget(namespace, "a.md")

    # A server from before the move saves the memo again, then deletes one.
    await pooled.aput(namespace, "a.md", text("a.md", "two"))
    assert not await former_memos._stamp(pooled, seen, went)
    assert (await pooled.aget(namespace, "a.md")).value == text("a.md", "two")

    await pooled.aput(namespace, "b.md", text("b.md", "one"))
    gone = await pooled.aget(namespace, "b.md")
    await pooled.adelete(namespace, "b.md")
    assert not await former_memos._stamp(pooled, gone, went)
    assert await pooled.aget(namespace, "b.md") is None

    assert await former_memos._stamp(pooled, await pooled.aget(namespace, "a.md"), went)
    assert (await pooled.aget(namespace, "a.md")).value == text("a.md", "two") | {"moved_to": went}


async def test_a_memo_saved_again_on_the_servers_store_waits_for_the_next_pass(
    space, pooled, monkeypatch
):
    namespace = former_memos.namespace(space.user_id)
    await pooled.aput(namespace, "a.md", text("a.md", "one") | {"key": "a.md"})
    file = former_memos._file

    async def file_then_an_edit_lands(*args):
        entry = await file(*args)
        await pooled.aput(namespace, "a.md", text("a.md", "two") | {"key": "a.md"})
        return entry

    monkeypatch.setattr(former_memos, "_file", file_then_an_edit_lands)
    assert await former_memos.move_in(space.user_id, pooled) == former_memos.Pass(left=1)
    assert (await pooled.aget(namespace, "a.md")).value == text("a.md", "two") | {"key": "a.md"}

    monkeypatch.setattr(former_memos, "_file", file)
    assert await former_memos.move_in(space.user_id, pooled) == former_memos.Pass(moved=1)
    assert (await pooled.aget(namespace, "a.md")).value["moved_to"]["path"] == "Memos/a (2).md"


async def test_the_servers_store_is_listed_past_a_page_and_for_one_person(space, kept):
    mine, theirs = former_memos.namespace(space.user_id), former_memos.namespace(str(uuid.uuid4()))
    await kept.aput(mine, "memo.md", {"content": "- catalog"})
    for n in range(23):
        await kept.aput(mine, f"n{n}.md", text(f"n{n}.md", str(n)) | {"key": f"n{n}.md"})
    await kept.aput(theirs, "theirs.md", text("theirs.md", "not mine"))
    # A namespace that only starts with this one is another folder of rows.
    await kept.aput((mine[0], "memos-kept"), "beside.md", text("beside.md", "not a memo"))

    assert await former_memos.move_in(space.user_id, kept) == former_memos.Pass(moved=23)
    assert await names(space) == sorted(f"n{n}.md" for n in range(23))
    assert (await kept.aget(mine, "n7.md")).value["moved_to"]["path"] == "Memos/n7.md"
    assert "moved_to" not in (await kept.aget(theirs, "theirs.md")).value
    assert await former_memos.move_in(space.user_id, kept) == former_memos.Pass()
