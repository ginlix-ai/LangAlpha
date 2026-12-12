"""The knowledge base: an organization's and each team's shelf of published
entries, a Drive space whose ``purpose`` is ``knowledge`` (``kb-org``,
``kb-team-<slug>``).

Members read it as any space they reach, through the Drive's own reads. It
changes only by publishing: every other change is refused ``read_only``
(``Space.writable``), and the functions here are the one place a knowledge
base is opened for a change (``drive.changing(..., publishing=True)``). An
entry is a copy of a Drive file, folder or memo, or a thread's text
(``thread_page``), kept with every version it was published at
(``policy.HISTORY_SQL``), and ``publications`` records each publish with
where it came from.

Who publishes: to a team's knowledge base any member of the team; to the
organization's, whoever the ``org_library.publish`` rule allows. Who updates
or unpublishes an entry: whoever published it first, or a manager of the
space (a team's admins; the organization's knowledge base has none in
langalpha, so its owners and admins act from the console). What an unpublish
takes down stays in the knowledge base's trash for its days, seen and
purged only by its managers (``service.trashed``, ``service.purge``); a
takedown (``take_down_entry``, from the console or by the system,
``knowledge_takedown``) is deleted for good at once.

An entry is named by its id or by its path in the knowledge base, wherever
one is taken. Its entries are read as the caller sees them in
``knowledge_reads``; a thread's page is made in ``thread_page``.
"""

from __future__ import annotations

import functools
import uuid
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import Any

from src.server.database.drive import publications, publishing, reads
from src.server.database.drive import trash as trash_rows
from src.server.database.drive.keys import normalize, path_key
from src.server.database.drive.records import Actor, DriveError, Entry, Space
from src.server.database.drive.writes import ContentRef, Tx
from src.server.database.shared_workspaces import is_holder
from src.server.services import activity
from src.server.services.activity import Action
from src.server.services.drive import content_bytes as _bytes
from src.server.services.drive import service as drive
from src.server.services.drive import thread_page
from src.server.services.drive.access import knows
from src.server.services.features import Member, org_member
from src.server.services.policy import ORG_LIBRARY_PUBLISH
from src.server.services.shared_workspaces import share_out
from src.utils.storage import is_storage_enabled

TITLE_MAX = publications.TITLE_MAX
SUMMARY_MAX = publications.SUMMARY_MAX

_NO_SUCH_ENTRY = "No such knowledge base entry"


def not_found() -> DriveError:
    return DriveError("not_found", _NO_SUCH_ENTRY)


# --- who ---------------------------------------------------------------------------


async def member(user_id: str) -> Member:
    """The caller, when the knowledge base is on for them: an active member
    of an organization granting it, with the Drive on (``access.knows``).
    ``not_found`` otherwise, as an off route answers; a shared workspace's
    holder is no member."""
    found = None if is_holder(user_id) else await org_member(user_id)
    if found is None or not await knows(user_id, found):
        raise DriveError("not_found", "No such space")
    return found


async def open_space(user_id: str, space_ref: str) -> tuple[Space, Member]:
    """The knowledge base ``space_ref`` names as the caller reaches it, and
    the caller as a ``member``. A files space is no knowledge base
    (``not_found``)."""
    found = await member(user_id)
    space = await drive.reach(user_id, space_ref)
    if space.purpose != "knowledge":
        raise DriveError("not_found", "No such space")
    return space, found


def can_publish(space: Space, member: Member) -> bool:
    """A team's knowledge base takes any of its members' publishes (reaching
    it says they are one); the organization's follows its publish rule."""
    return space.kind == "team" or member.policy.allows(ORG_LIBRARY_PUBLISH)


def require_publish(space: Space, member: Member) -> None:
    if not can_publish(space, member):
        member.policy.require(ORG_LIBRARY_PUBLISH)


async def publishable(user_id: str, spaces: Iterable[Space]) -> set[str]:
    """The ids of the knowledge bases among ``spaces`` (as the caller
    reaches them) the caller publishes to. Reaching one says the knowledge
    base is on for them, so only their organization's rules are read."""
    bases = [s for s in spaces if s.purpose == "knowledge"]
    if not bases or is_holder(user_id):
        return set()
    member = await org_member(user_id)
    if member is None:
        return set()
    return {s.space_id for s in bases if can_publish(s, member)}


def may_change(space: Space, user_id: str, first_publisher: str) -> bool:
    """Whether ``user_id`` may update or unpublish an entry: who published
    it first, or a manager of the space."""
    return user_id == first_publisher or space.manager


def named(root: str) -> dict[str, str]:
    """How ``root`` names an entry, as ``publications.entry`` and
    ``publications.versions`` take it: its id when it reads as one, else its
    path in the knowledge base. Never both, so a path shaped like an id
    names no other entry."""
    try:
        return {"root": str(uuid.UUID(root))}
    except (ValueError, TypeError, AttributeError):
        return {"path": normalize(root)}


async def live_rows(space: Space, root: str) -> list[dict[str, Any]]:
    """Every publish of the live entry ``root`` names (``named``), oldest
    first; ``not_found`` for none."""
    rows = await publications.versions(space.space_id, **named(root))
    if not rows:
        raise not_found()
    return rows


def _require_change(space: Space, user_id: str, rows: list[dict[str, Any]], verb: str) -> None:
    if not may_change(space, user_id, rows[0]["publisher_id"]):
        raise DriveError(
            "forbidden",
            f"Only whoever published this entry, or a manager of this knowledge base, {verb} "
            "it. Tell the user; its publisher or a manager can.",
        )


async def to_change(space: Space, user_id: str, root: str, verb: str) -> list[dict[str, Any]]:
    """Every publish of a live entry the caller may update or unpublish
    (``verb``, as the refusal says it), oldest first: what a route checks,
    and shows, before it asks the user's OK for either, then hands to
    ``publish`` or ``unpublish``."""
    rows = await live_rows(space, root)
    _require_change(space, user_id, rows, verb)
    return rows


# --- sources -------------------------------------------------------------------------


@dataclass(frozen=True)
class DriveSource:
    """A Drive file, folder or memo: its space, as the caller reaches it,
    and its path there."""

    space: Space
    path: str


@dataclass(frozen=True)
class ThreadSource:
    """A thread the caller reaches, with its row (its title and lineage)."""

    thread_id: str
    thread: dict[str, Any]


Source = DriveSource | ThreadSource


async def stored_drive_source(user_id: str, last: dict[str, Any]) -> DriveSource:
    """The Drive source an entry's newest row ``last`` records, for an update
    that names none: where its source entry is now, or, gone, the path it
    was published from, which a file saved in its place took."""
    try:
        space = await drive.reach(user_id, last["source_space_id"] or "")
    except DriveError as e:
        if e.code != "not_found":
            raise
        raise DriveError(
            "not_found",
            "This entry was published from a space you do not reach: name the source to publish "
            "the update from.",
        ) from None
    recorded = last["source_entry_id"]
    found = await reads.live_entry(space.space_id, entry_id=recorded) if recorded else None
    return DriveSource(space, found.path if found is not None else last["source_path"])


def _recorded_source(last: dict[str, Any] | None, source: Space, path: str) -> str | None:
    """The Drive entry ``path`` in ``source`` was last published from, by the
    entry's newest row ``last``, when it was."""
    if (
        last is not None
        and last["source_kind"] == "drive"
        and last["source_space_id"] == source.space_id
        and path_key(last["source_path"] or "") == path_key(path)
    ):
        return last["source_entry_id"]
    return None


def new_entry_path(to: str | None, source_path: str) -> str:
    """Where a new entry published from ``source_path`` goes: ``to``, or the
    source's name, one name at the knowledge base's top (``invalid``)."""
    name = normalize(to or normalize(source_path).rsplit("/", 1)[-1])
    if "/" in name:
        raise DriveError(
            "invalid",
            "A new entry's path is one name at the top of the knowledge base, with no '/'.",
        )
    return name


# --- refusals ------------------------------------------------------------------------

#: Looks up a live entry of one space by ``path`` or ``entry_id``:
#: ``reads.live_entry`` for a space, or a locked ``Tx.live``.
Look = Callable[..., Awaitable[Entry | None]]


def _looking(space: Space) -> Look:
    return functools.partial(reads.live_entry, space.space_id)


def _taken(name: str) -> DriveError:
    return DriveError(
        "exists", f"{name} is already an entry in this knowledge base.", {"path": name}
    )


def _drive_refusal(
    source: Space,
    path: str,
    top: Entry | None,
    found: Entry | None,
    moved: Entry | None,
    dest: str | None,
    dest_taken: bool,
) -> DriveError | None:
    """What refuses publishing ``path`` in ``source`` to an entry whose top is
    ``top`` (None for a new one at ``dest``): nothing there (``found``), the
    name taken, a source of the other kind than the entry, or a path its
    recorded source left for ``moved``. Pure, so the check before the user's
    OK and the publish under the locks refuse alike."""
    if found is None:
        return DriveError(
            "not_found",
            f"Nothing at {path} in {source.folder}: name a Drive file, folder or memo; "
            "a workspace file goes in first with `la drive put`.",
        )
    if top is None:
        return _taken(dest) if dest is not None and dest_taken else None
    if top.kind != found.kind:
        return publishing.other_kind(found, top)
    if moved is not None:
        return DriveError(
            "source_moved",
            f"{path} is no longer the file this entry was published from, which is at "
            f"{moved.path} now: publish the update from there.",
            {"current_path": moved.path},
        )
    return None


async def _drive_check(
    kb: Look, src: Look, source: Space, path: str, root: str | None, recorded: str | None,
    dest: str | None,
) -> DriveError | None:
    """``_drive_refusal`` from the reads it needs, through ``kb`` and ``src``."""
    top = await kb(entry_id=root) if root is not None else None
    if root is not None and top is None:
        return not_found()
    found = await src(path=path)
    moved = None
    if found is not None and recorded is not None and recorded != found.entry_id:
        # A deleted or replaced source gives way to the file at its path.
        moved = await src(entry_id=recorded)
    taken = dest is not None and await kb(path=dest) is not None
    return _drive_refusal(source, path, top, found, moved, dest, taken)


async def _thread_check(kb: Look, root: str | None, name: str | None) -> DriveError | None:
    """What refuses a thread's page as the entry ``root`` (a file), or as a
    new one named ``name`` where that is known."""
    if root is not None:
        top = await kb(entry_id=root)
        if top is None:
            return not_found()
        if top.kind != "file":
            return DriveError(
                "invalid",
                "A thread publishes as a file and the entry is a folder: publish it as a new entry",
            )
        return None
    if name is not None and await kb(path=name) is not None:
        return _taken(name)
    return None


async def check(
    space: Space,
    last: dict[str, Any] | None,
    source: Source,
    *,
    to: str | None = None,
    title: str | None = None,
) -> None:
    """Refuse, before the user is asked to approve it, a publish its own
    checks would refuse once it runs (``_drive_refusal``, ``_thread_check``),
    and a thread with no finished turn (``not_ready``). ``last`` is the
    newest row of the entry an update changes (``to_change``). Reads without
    the locks, so the publish checks each again; a thread's page is weighed
    (``too_large``) and a thread with no title named only once rendered."""
    root = last["root_entry_id"] if last is not None else None
    kb = _looking(space)
    if isinstance(source, ThreadSource):
        named = title or thread_page.page_title(source.thread.get("title") or "")
        name = thread_page.thread_file_name(named) if named.strip() else None
        refusal = await _thread_check(kb, root, name)
        if refusal is None and not await thread_page.finished_turn(source.thread_id, source.thread):
            refusal = DriveError("not_ready", thread_page.NO_FINISHED_TURN)
    else:
        path = normalize(source.path)
        recorded = _recorded_source(last, source.space, path)
        dest = new_entry_path(to, path) if root is None else None
        refusal = await _drive_check(
            kb, _looking(source.space), source.space, path, root, recorded, dest
        )
    if refusal is not None:
        raise refusal


# --- publishing ----------------------------------------------------------------------


@dataclass(frozen=True)
class Outcome:
    """A publish as it landed: the entry's top and its new row."""

    root_entry_id: str
    publication: dict[str, Any]
    created: bool


def _titles(
    last: dict[str, Any] | None, title: str | None, summary: str | None, default: str
) -> tuple[str, str]:
    cleaned = " ".join((title or "").split())[:TITLE_MAX]
    return (
        cleaned or (last["title"] if last else default[:TITLE_MAX]),
        summary.strip()[:SUMMARY_MAX] if summary is not None else (last["summary"] if last else ""),
    )


async def publish(
    space: Space,
    actor: Actor,
    source: Source,
    *,
    to: str | None = None,
    title: str | None = None,
    summary: str | None = None,
    note: str | None = None,
    update: list[dict[str, Any]] | None = None,
) -> Outcome:
    """Publish ``source`` to the knowledge base ``space`` as ``actor``: a new
    entry named ``to`` at the knowledge base's top (the source's name, or a
    thread's title, by default; ``exists`` where taken), or, with ``update``
    (the entry's publishes, as ``to_change`` read them), an update of that
    entry where it is, once the caller may change it. Every refusal
    ``check`` answers is checked again under the locks, where the entry is
    read again."""
    rows = update or []
    if rows:
        _require_change(space, actor.user_id, rows, "changes")
        if to is not None:
            raise DriveError("invalid", "An update stays where the entry is; leave out its path.")
    if isinstance(source, ThreadSource):
        done = await _publish_thread(space, actor, source, rows, title, summary, note)
    else:
        done = await _publish_drive(space, actor, source, rows, to, title, summary, note)
    activity.record(
        actor.user_id,
        Action.KNOWLEDGE_PUBLISHED if done.created else Action.KNOWLEDGE_UPDATED,
        resource=("knowledge_entry", done.root_entry_id),
        detail={
            "scope": space.kind,
            "team_id": space.team_id,
            "title": done.publication["title"][:256],
        },
    )
    return done


async def _publish_drive(
    space: Space,
    actor: Actor,
    source: DriveSource,
    rows: list[dict[str, Any]],
    to: str | None,
    title: str | None,
    summary: str | None,
    note: str | None,
) -> Outcome:
    """A Drive source's publish: one transaction under both spaces' locks
    writes the versions and the record, and runs again while the store's
    bytes the knowledge base lacks are copied (``drive.landing``)."""
    path = normalize(source.path)
    last = rows[-1] if rows else None
    root_id = rows[0]["root_entry_id"] if rows else None
    dest = new_entry_path(to, path) if root_id is None else None
    title_, summary_ = _titles(last, title, summary, path.rsplit("/", 1)[-1])
    recorded = _recorded_source(last, source.space, path)
    row: dict[str, Any] = {}

    async def land(src, dst):
        refusal = await _drive_check(dst.live, src.live, source.space, path, root_id, recorded, dest)
        if refusal is not None:
            raise refusal  # Rolled back with the rest of the transaction.
        published = await publishing.publish(
            src, dst, path, dest or "", actor, owner=space.bytes_owner, root_id=root_id
        )
        row.update(
            await publications.record(
                dst,
                root_entry_id=published.root.entry_id,
                title=title_,
                summary=summary_,
                publisher_id=actor.user_id,
                note=drive.note_of(note),
                source={
                    "source_kind": "drive",
                    "source_space_id": source.space.space_id,
                    "source_entry_id": published.source_id,
                    "source_path": path,
                },
                produced=published.produced,
            )
        )
        return published

    published = await drive.landing(source.space, space, land, publishing=True)
    return Outcome(published.root.entry_id, row, root_id is None)


async def _publish_thread(
    space: Space,
    actor: Actor,
    source: ThreadSource,
    rows: list[dict[str, Any]],
    title: str | None,
    summary: str | None,
    note: str | None,
) -> Outcome:
    """A thread's publish: its page (``thread_page``) as one file,
    ``<title>.md``, up to what one request carries (``max_request_bytes``),
    its bytes held before the knowledge base's lock is taken."""
    bounds = await drive.limits(space)
    page = await thread_page.thread_markdown(
        source.thread_id, actor.user_id, max_bytes=bounds.max_request_bytes
    )
    path = normalize(thread_page.thread_file_name(title or page.title))
    data = page.markdown.encode()
    is_text = _bytes.kept_as_text(path, data)
    stored = is_storage_enabled() and not is_text
    bounds.too_large(len(data), bounds.max_request_bytes)
    ref = ContentRef(
        sha256=await _bytes.digest(data),
        size=len(data),
        is_text=is_text,
        content_type=_bytes.content_type(path.rsplit("/", 1)[-1], is_text, None),
    )
    owner = space.bytes_owner if stored else None
    if owner is not None and not await _bytes.registered(owner, ref.sha256):
        await _bytes.upload(owner, ref.sha256, data)
    root_id = rows[0]["root_entry_id"] if rows else None
    title_, summary_ = _titles(
        rows[-1] if rows else None, title or page.title, summary, path.removesuffix(".md")
    )
    async with drive.changing(space, bounds, publishing=True) as tx:
        await _hold_threads(tx, source.thread_id, page.threads, actor.user_id)
        refusal = await _thread_check(tx.live, root_id, path if root_id is None else None)
        if refusal is not None:
            raise refusal
        await tx.retain(ref, data=None if stored else data, blob_user_id=owner)
        published = await publishing.publish_bytes(tx, path, ref, actor, root_id=root_id)
        row = await publications.record(
            tx,
            root_entry_id=published.root.entry_id,
            title=title_,
            summary=summary_,
            publisher_id=actor.user_id,
            note=drive.note_of(note),
            source={
                "source_kind": "thread",
                "source_thread_id": source.thread_id,
                "source_thread_ids": page.threads,
            },
            produced=published.produced,
        )
    return Outcome(published.root.entry_id, row, root_id is None)


async def _hold_threads(tx: Tx, thread_id: str, threads: list[str], publisher: str) -> None:
    """The route checked the thread before its page was rendered, and its
    takedowns (``knowledge_takedown``) look only for what was recorded: under
    ``tx`` to its commit (``publications.hold_threads``), refuse the page once
    a thread it shows was made private, deleted with its workspace or kept
    inside it since, as the route would have."""
    found = await publications.hold_threads(tx, [thread_id, *threads], publisher)
    for shown in dict.fromkeys([thread_id, *threads]):
        state = found.get(shown)
        if state is not None and state["kept_in"]:
            raise share_out.kept_in()
        if state is None or not state["live"] or not state["reached"]:
            if shown == thread_id:
                raise DriveError("not_found", "No such thread")
            raise DriveError(
                "changed",
                "A conversation this page shows earlier turns from was made private or "
                "deleted while it was being published: publish it again.",
            )


# --- unpublishing --------------------------------------------------------------------


async def unpublish(space: Space, rows: list[dict[str, Any]], actor: Actor) -> str:
    """Take an entry the caller may change, whose publishes are ``rows`` (as
    ``to_change`` read them), out of the knowledge base: its top, and every
    file withdrawn from it, into the trash (purged after the trash's days),
    its row marked unpublished. The trash id it went through."""
    _require_change(space, actor.user_id, rows, "unpublishes")
    return await _end(space, rows, actor, purge=False, detail={})


async def take_down_entry(
    space: Space, rows: list[dict[str, Any]], actor: Actor, detail: dict[str, Any]
) -> str:
    """``unpublish``, unchecked, for a takedown (``knowledge_takedown``): the
    entry whose publishes are ``rows`` deleted for good in the same
    transaction, so no one reads it from the trash. ``detail`` says whose
    takedown it is in the activity log."""
    detail = {"publisher_id": rows[0]["publisher_id"], **detail}
    return await _end(space, rows, actor, purge=True, detail=detail)


async def _end(
    space: Space, rows: list[dict[str, Any]], actor: Actor, *, purge: bool, detail: dict[str, Any]
) -> str:
    root = str(rows[0]["root_entry_id"])
    trash_id = str(uuid.uuid4())
    async with drive.changing(space, publishing=True) as tx:
        top = await tx.live(entry_id=root)
        if top is None:
            raise not_found()
        await publishing.unpublish(tx, top, actor, trash_id)
        if purge:
            await trash_rows.purge(tx, trash_id, None)
    activity.record(
        actor.user_id,
        Action.KNOWLEDGE_UNPUBLISHED,
        resource=("knowledge_entry", root),
        detail={
            "scope": space.kind,
            "team_id": space.team_id,
            "title": rows[-1]["title"][:256],
            **detail,
        },
    )
    return trash_id
