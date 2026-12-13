"""Moving a person's former memos into their Drive.

Before the Drive, a memo was an upload kept in the long-term store, one row
per document. A pass files each as a memo in the Drive's ``Memos`` folder,
under the name it was uploaded with and as the file that was uploaded (a
PDF's original, not its extracted text, unless the original is gone for
good), and writes on the row where it went. The rows are copied, never
deleted, so a pass that stops partway loses nothing.

A pass may run again, and on two workers at once: a row that says where it
went is skipped, and a file an earlier pass saved without getting to say so
is found by its first version rather than saved again.

A pass is asked for wherever a person's Drive is reached (``settle``): the
Drive's page for them, a turn's start for their agent. So they find their
memos there the first time they look, and nothing here moves the memos of
people who do not come back.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import dataclasses
import logging
import unicodedata
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from langgraph.store.base import BaseStore, Item
from langgraph.store.postgres import AsyncPostgresStore
from psycopg_pool import AsyncConnectionPool

from harness.agent.wire import store_label
from src.server.database import store_rows
from src.server.database.shared_workspaces import is_holder
from src.server.database.drive import keys
from src.server.database.drive import trash as trash_rows
from src.server.database.drive.records import Actor, DriveError, Entry, Limits, Space
from src.server.services.drive import content_bytes
from src.server.services.drive import service as drive
from src.utils.cache.redis_cache import get_cache_client
from src.utils.storage import get_bytes, is_storage_enabled

logger = logging.getLogger(__name__)

FOLDER = "Memos"

# Beside the documents the former store kept a listing of them under this key.
_CATALOG = "memo.md"

# On a row, where its memo went and the row's digest then:
# ``{entry_id, path, at, sha256}``.
_MOVED = "moved_to"

_PDF = "application/pdf"

# A row carries its whole document, so a page of them is kept small.
_PAGE = 10
# Names tried for one memo before the pass gives it up.
_NAMES = 100
# A pass that outlives its lock only lets a second one start beside it.
_LOCK_TTL_MS = 10 * 60_000
# The largest upload the former store took, which a memo's file is held to
# here whatever the person's Drive takes today.
_LARGEST = 5 * 1024 * 1024
# How long a pass is taken at its word. A server from before the move, still
# running beside this one through a deploy, can add a row after a pass, so a
# pass that moved something, or the person's first, is checked by another
# after ``_RECHECK_S``; one that confirms an earlier pass stands for
# ``_SETTLED_S``. A pass that left rows it could not read is run again after
# ``_RETRY_S``, and one that failed outright after ``_FAILED_S``.
_SETTLED_S = 30 * 24 * 3600
_RECHECK_S = 3600
_RETRY_S = 6 * 3600
_FAILED_S = 15 * 60


@dataclass(frozen=True)
class Pass:
    #: Memos filed in the Drive by this pass.
    moved: int = 0
    #: Rows it could not read or save, which the next pass tries again.
    left: int = 0


def namespace(user_id: str) -> tuple[str, ...]:
    """Where the former store kept the user's memos."""
    return (store_label(user_id), "memos")


async def settle(user_id: str, store: BaseStore | None) -> None:
    """Run a pass for the user unless one has already left nothing waiting.

    Once their memos are in, this costs one Redis read. A pass that could
    not finish is run again after a wait, not at every reach. Where the
    person has no Drive, the memos stay where they are; a shared workspace's
    holder has neither.
    """
    if store is None or is_holder(user_id):
        return
    cache = get_cache_client()
    settled = f"drive:former-memos:settled:{user_id}"
    if await cache.get(settled) or not await drive.enabled(user_id):
        return
    try:
        done = await move_in(user_id, store)
    except Exception:
        # Unmarked, every reach would list all the person's rows again.
        await cache.set(settled, True, ttl=_FAILED_S)
        raise
    if done is None:
        return
    if done.moved or done.left:
        logger.info(
            "former memos: %d moved, %d left", done.moved, done.left, extra={"user_id": user_id}
        )
    checked = f"drive:former-memos:checked:{user_id}"
    if done.left:
        wait = _RETRY_S
    elif done.moved or not await cache.get(checked):
        wait = _RECHECK_S
    else:
        wait = _SETTLED_S
    await cache.set(checked, True, ttl=_SETTLED_S)
    await cache.set(settled, True, ttl=wait)


async def move_in(user_id: str, store: BaseStore) -> Pass | None:
    """File every former memo of the user's that has not been moved yet.

    None when another worker is doing so now, or when Redis cannot say: a
    pass lists every document the user kept, and without Redis nothing would
    record that one had finished. The lock only saves a second worker the
    work: two passes at once still file each memo once.
    """
    cache = get_cache_client()
    lock, token = f"drive:former-memos:{user_id}", uuid.uuid4().hex
    if not await cache.acquire_lock(lock, token, _LOCK_TTL_MS):
        return None
    try:
        return await _pass(user_id, store)
    finally:
        await cache.release_lock(lock, token)


async def _pass(user_id: str, store: BaseStore) -> Pass:
    rows = namespace(user_id)
    waiting, filed = await _waiting(store, rows)
    if not waiting:
        return Pass()
    space = await drive.reach(user_id, "personal")
    # These are files the person already keeps, so neither the allowance nor
    # a file size it sets holds them back; both bound what they save next.
    limits = await drive.limits(space)
    bounds = dataclasses.replace(
        limits,
        max_space_bytes=None,
        max_file_bytes=max(limits.max_file_bytes, _LARGEST),
        max_request_bytes=max(limits.max_request_bytes, _LARGEST),
    )
    folder = await _folder(space)
    actor = Actor(kind="system", user_id=user_id, via="import")
    moved = left = 0
    for key in waiting:
        try:
            moved += await _move_one(store, rows, key, space, folder, actor, bounds, filed)
        except (DriveError, ValueError) as exc:
            logger.warning(
                "former memo not moved: %s", exc, extra={"user_id": user_id, "key": key}
            )
            left += 1
    return Pass(moved=moved, left=left)


async def _waiting(store: BaseStore, namespace: tuple[str, ...]) -> tuple[list[str], set[str]]:
    """The keys of the rows not moved yet, and the files the moved ones
    went to. Listed whole before any is written, since a write reorders the
    listing a page is cut from, and as keys alone, since a row carries its
    whole document."""
    found: list[str] = []
    filed: set[str] = set()
    offset = 0
    while True:
        page = await store.asearch(namespace, limit=_PAGE, offset=offset)
        if not page:
            return found, filed
        offset += len(page)
        for item in page:
            # The store matches a namespace as a string prefix, so a sibling
            # whose name starts with this one would be listed too.
            if tuple(item.namespace) != namespace or item.key == _CATALOG:
                continue
            if not isinstance(item.value, dict):
                continue
            went = item.value.get(_MOVED)
            if not _moved(item.value):
                found.append(item.key)
            if isinstance(went, dict) and went.get("entry_id"):
                filed.add(went["entry_id"])


async def _move_one(
    store: BaseStore,
    namespace: tuple[str, ...],
    key: str,
    space: Space,
    folder: str,
    actor: Actor,
    bounds: Limits,
    filed: set[str],
) -> bool:
    """Whether this pass filed the row: not one another pass got to first.
    ``filed`` are the files other rows went to, which this one joins."""
    item = await store.aget(namespace, key)
    value = item.value if item is not None else None
    if not isinstance(value, dict):
        return False
    if _moved(value):
        # Moved by a pass that ran beside this one, after this one listed.
        went = value[_MOVED]
        if isinstance(went, dict) and went.get("entry_id"):
            filed.add(went["entry_id"])
        return False
    name, data, note = file_name(key, value), await _original(value), _note(value)
    kind = None
    if data is None:
        name, data, note = _text_name(name), value["content"].encode("utf-8"), _note(value, text=True)
    elif value.get("mime_type") == _PDF and (
        value.get("binary_ref") or value.get("original_bytes_b64")
    ):
        # Said with the bytes: a name the Drive refuses leaves the row's key,
        # which need not end in ``.pdf``, and the text is read by the type.
        kind = _PDF
    entry = await _file(space, f"{folder}/{name}", data, note, kind, actor, bounds, filed)
    filed.add(entry.entry_id)
    went = {
        "entry_id": entry.entry_id,
        "path": entry.path,
        "at": datetime.now(UTC).isoformat(),
        "sha256": value.get("sha256"),
    }
    if await _stamp(store, item, went):
        return True
    latest = await store.aget(namespace, key)
    if latest is not None and isinstance(latest.value, dict) and _moved(latest.value):
        return False
    # A server from before the move saved or deleted the memo meanwhile.
    # What it wrote stays on the row, which then waits for the next pass.
    raise ValueError("the memo changed while it was moved")


def _moved(value: dict[str, Any]) -> bool:
    """Whether the row says where its memo went, and still holds what went
    there. A server from before the move keeps the mark on a memo it edits,
    whose ``sha256`` it writes anew, so that row waits again and its text
    is filed beside the file the earlier text went to."""
    went = value.get(_MOVED)
    if isinstance(went, dict) and "sha256" in went:
        return went["sha256"] == value.get("sha256")
    return bool(went)


async def _stamp(store: BaseStore, seen: Item, went: dict[str, Any]) -> bool:
    """Write on the row where its memo went, unless the row has changed
    since ``seen`` was read or is gone.

    One guarded statement on the server's store: a server from before the
    move saves and deletes these rows under no lock a pass could take, so a
    read and a write of the whole row would put back what it just replaced.
    """
    pool = store.conn if isinstance(store, AsyncPostgresStore) else None
    if isinstance(pool, AsyncConnectionPool):
        return await store_rows.merge_if_unchanged(pool, seen, {_MOVED: went})
    # A store of one process, which no other server writes.
    now = await store.aget(seen.namespace, seen.key)
    if now is None or now.value != seen.value:
        return False
    await store.aput(seen.namespace, seen.key, now.value | {_MOVED: went})
    return True


async def _original(value: dict[str, Any]) -> bytes | None:
    """The file as it was uploaded: a PDF's own bytes, else the text.

    None when the original is gone for good (it was kept in object storage
    and the deployment has none now, or it does not decode) and the row
    still holds the text read from it, which is then what is filed. An
    original that only could not be read this time raises, and waits."""
    text = value.get("content")
    stands_in = isinstance(text, str) and bool(text.strip())
    ref = value.get("binary_ref")
    if isinstance(ref, dict):
        if not is_storage_enabled() and stands_in:
            return None
        return await _stored(ref.get("key"))
    encoded = value.get("original_bytes_b64")
    if isinstance(encoded, str) and encoded:
        try:
            return base64.b64decode(encoded)
        except binascii.Error as exc:
            if stands_in:
                return None
            raise ValueError("the stored original does not decode") from exc
    return text.encode("utf-8") if isinstance(text, str) else b""


async def _stored(key: Any) -> bytes:
    """An original the former store put in object storage under ``key``."""
    held = isinstance(key, str) and key and is_storage_enabled()
    data = await asyncio.to_thread(get_bytes, key) if held else None
    if data is None:
        raise ValueError(f"the stored original at {key!r} cannot be read")
    return data


def file_name(key: str, value: dict[str, Any]) -> str:
    """The name the memo was uploaded with, as a Drive name; its store key,
    always a plain slug, when that name is not one the Drive takes."""
    given = value.get("original_filename")
    name = given.replace("\\", "/").rsplit("/", 1)[-1] if isinstance(given, str) else ""
    name = "".join(
        ch for ch in unicodedata.normalize("NFC", name) if unicodedata.category(ch) != "Cc"
    ).strip(" ")
    if name and value.get("mime_type") == _PDF and not name.casefold().endswith(".pdf"):
        # The Drive reads a file's kind from its name.
        name += ".pdf"
    try:
        keys.check(name)
    except DriveError:
        return key
    return name


def _text_name(name: str) -> str:
    """``name.txt``, the name cut on a character where the two together
    would pass the longest name the Drive takes."""
    room = keys.MAX_SEGMENT_BYTES - len(".txt")
    return name.encode("utf-8")[:room].decode("utf-8", "ignore").rstrip(" ") + ".txt"


def _note(value: dict[str, Any], *, text: bool = False) -> str:
    """What the memo's first version says of where it came from; ``text``
    when the file is the text read from an original that is gone."""
    note = "Moved from your memos."
    if text:
        note += " The original file could not be read, so this is its text."
    try:
        made = datetime.fromisoformat(str(value.get("created_at")))
    except ValueError:
        return note
    verb = "Saved from a workspace file" if value.get("source_kind") == "sandbox" else "Uploaded"
    return f"{note} {verb} {made.day} {made:%b %Y}."


async def _folder(space: Space) -> str:
    """``Memos``, or the first name beside it that no file has."""
    for n in range(1, _NAMES):
        path = FOLDER if n == 1 else trash_rows.beside(FOLDER, n, folder=True)
        try:
            there = await drive.stat(space, path)
        except DriveError as exc:
            if exc.code != "not_found":
                raise
            return path
        if there.kind == "folder":
            return path
    raise DriveError("invalid_path", f"No folder beside {FOLDER} is free")


async def _file(
    space: Space,
    path: str,
    data: bytes,
    note: str,
    content_type: str | None,
    actor: Actor,
    bounds: Limits,
    filed: set[str],
) -> Entry:
    """Save ``data`` as a new memo at ``path``, or beside it as ``name
    (n).ext`` when the name is taken by anything but this very move."""
    sha = await content_bytes.digest(data)
    for n in range(1, _NAMES):
        at = path if n == 1 else trash_rows.beside(path, n, folder=False)
        try:
            return await drive.write(
                space,
                at,
                data,
                actor=actor,
                if_none_match=True,
                note=note,
                content_type=content_type,
                bounds=bounds,
                mark={"memo": True},
            )
        except DriveError as exc:
            if exc.code not in ("exists", "is_folder"):
                raise
        saved = await _saved_before(space, at, sha)
        if saved is not None and saved.entry_id not in filed:
            return saved
    raise DriveError("exists", f"No name beside {path} is free")


async def _saved_before(space: Space, path: str, sha: str) -> Entry | None:
    """The file at ``path`` when a move made it from these bytes: a pass
    that saved a memo and stopped before writing so on its row. Read from
    the first version, so one the person has since revised still counts.
    The caller leaves out a file another row went to, so two memos of one
    name and the same bytes stay two files."""
    try:
        entry, versions, *_ = await drive.versions(space, path)
    except DriveError:
        return None
    first = versions[-1] if versions else None
    if first is None or first.seq != 1 or first.sha256 != sha or first.actor.via != "import":
        return None
    return entry
