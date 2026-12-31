"""The knowledge base API: an organization's and each team's knowledge base,
its entries and their publishes.

Every route answers 404 unless the knowledge base (``org_library`` and the
Drive, ``knows_kb``) is on for the caller, and 404 for a space the caller does
not reach or that is no knowledge base. The knowledge bases are listed with
the Drive's spaces (``/api/v1/drive/spaces``, each saying ``can_publish``),
and their files read through the Drive's own routes (``/api/v1/drive/{space}/...``
with its id or ``kb-org`` / ``kb-team-<slug>``); every change there is
refused ``read_only``: the knowledge base changes only by the publishes
here. An entry is named by its id or its path in the knowledge base.

A publish or an unpublish from a computer's token (the agent, through ``la
knowledge``) waits for the user's OK in the app (``cli_approval``); a
person's own are unchanged. Organization owners and admins take any entry
down from the console, through the service route at the end.
"""

from __future__ import annotations

import logging
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from src.server.app.drive_http import Errors, actor
from src.server.models.bot import conversation_bot_id
from src.server.database.conversation import thread_reach
from src.server.database.conversation.threads_read import get_thread_by_id
from src.server.database.drive import publications
from src.server.dependencies import cli_approval
from src.server.dependencies.principal import Principal, require_scopes
from src.server.models.knowledge import (
    KnowledgeEntriesOut,
    KnowledgeEntryOut,
    KnowledgeHistoryOut,
    PublicationOut,
    PublishedAsOut,
    PublishedInOut,
    PublishIn,
    PublishOut,
    ThreadSourceIn,
    UnpublishedOut,
)
from src.server.services.drive import knowledge, knowledge_reads, knowledge_takedown, thread_page
from src.server.services.drive import service as drive
from src.server.services.drive.access import canonical_id
from src.server.services.drive.service import DriveError
from src.server.services.shared_workspaces import share_out
from src.server.services.shared_workspaces.access import thread_access
from src.server.utils.api import ServiceCaller

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/knowledge", tags=["Knowledge base"])

ReadPrincipal = Annotated[Principal, Depends(require_scopes("drive:read"))]
WritePrincipal = Annotated[Principal, Depends(require_scopes("drive:write"))]


async def _thread(
    principal: Principal, thread_id: str, *, publishing: bool = False
) -> knowledge.ThreadSource:
    """A thread a request's body names, as a source: refused a computer's
    token in a shared workspace before anything of it is read, then a thread
    the caller does not reach, or one whose shared workspace keeps its work
    inside. ``publishing`` refuses a bot's own conversation, and reads when
    each thread a fork's page may borrow from was shared, which the
    publish's commit asks again; a lookup of what it was published as finds
    nothing for it instead. The caller's say as the workspace's manager is
    read by the publish right before its commit (``knowledge.manager_say``),
    not here, where the render would leave it stale."""
    await cli_approval.refuse_shared(principal, thread_id=thread_id)
    # Read before the reach it authorizes, so a flip after it is seen at commit.
    shared_at = await thread_reach.shared_since([thread_id])
    try:
        reached = await thread_access(thread_id, principal.user_id)
    except HTTPException as e:
        if e.status_code == 404:
            raise DriveError("not_found", "No such thread") from None
        raise
    await share_out.refuse_publish(reached)
    thread = await get_thread_by_id(thread_id) or {}
    if not publishing:
        return knowledge.ThreadSource(thread_id, thread)
    if conversation_bot_id(thread) is not None:
        # Its page would hold none of its replies: they are send_message calls.
        raise DriveError(
            "forbidden",
            "A bot's own conversation cannot be published to the knowledge base. "
            "Publish a Drive file holding what should be kept instead.",
        )
    # Read before the page is rendered from them.
    borrowed = await thread_reach.shared_since(thread_page.borrowed_threads(thread))
    return knowledge.ThreadSource(thread_id, thread, {**borrowed, **shared_at})


async def _source(principal: Principal, body: PublishIn, last: dict[str, Any] | None) -> knowledge.Source:
    """What a publish reads: the source its body names, else the one the
    entry it updates was last published from (``last``, its newest row)."""
    if isinstance(body.source, ThreadSourceIn) or (
        body.source is None and last is not None and last["source_kind"] == "thread"
    ):
        thread_id = str(body.source.thread_id) if body.source else last["source_thread_id"]
        return await _thread(principal, thread_id, publishing=True)
    if body.source is not None:
        space = await drive.reach(principal.user_id, body.source.space)
        if body.source.entry_id is not None:
            return await knowledge.picked_drive_source(
                space, body.source.path, str(body.source.entry_id)
            )
        return knowledge.DriveSource(space, body.source.path)
    assert last is not None  # ``PublishIn`` sends a source or an entry.
    return await knowledge.stored_drive_source(principal.user_id, last)


def _label(source: knowledge.Source) -> str | None:
    """The source as the app's approval shows it."""
    if isinstance(source, knowledge.ThreadSource):
        return source.thread.get("title")
    return f"{source.space.folder}/{source.path}"


@router.get("/published-as", response_model=PublishedAsOut)
async def published_as(
    principal: ReadPrincipal,
    space: str | None = Query(default=None, min_length=1, max_length=300),
    entry_id: str | None = Query(default=None, min_length=1, max_length=64),
    thread_id: str | None = Query(default=None, min_length=1, max_length=64),
) -> PublishedAsOut:
    """What a source was last published as, in each knowledge base the caller
    reaches: a Drive file, folder or memo (``space``, as the Drive's routes
    name it, and its ``entry_id``) or a thread (``thread_id``) the caller
    reaches."""
    named = (thread_id is not None, space is not None, entry_id is not None)
    if named not in {(True, False, False), (False, True, True)}:
        raise HTTPException(
            status_code=422, detail="Send space and entry_id for a Drive source, or thread_id"
        )
    with Errors("look up what a source was published as"):
        await knowledge.member(principal.user_id)
        if thread_id is not None:
            thread_id = canonical_id(thread_id, "No such thread")
            await _thread(principal, thread_id)
            found = await knowledge_reads.published_as(principal.user_id, thread_id=thread_id)
        else:
            source = await drive.reach(principal.user_id, space or "")
            found = await knowledge_reads.published_as(
                principal.user_id, source, canonical_id(entry_id, "No such entry")
            )
    return PublishedAsOut(
        knowledge_bases=[
            PublishedInOut(
                space_id=sp.space_id,
                folder=sp.folder,
                name=sp.name,
                entries=[KnowledgeEntryOut(**e) for e in views],
            )
            for sp, views in found
        ]
    )


@router.get("/{space}/entries", response_model=KnowledgeEntriesOut)
async def list_entries(
    space: str,
    principal: ReadPrincipal,
    cursor: str | None = None,
    limit: int = Query(default=50, ge=1, le=publications.PAGE_MAX),
) -> KnowledgeEntriesOut:
    """The knowledge base's live entries, newest publish first."""
    with Errors("list knowledge base entries"):
        sp, _ = await knowledge.open_space(principal.user_id, space)
        found, next_cursor = await knowledge_reads.entries(
            sp, principal.user_id, limit=limit, cursor=cursor
        )
    return KnowledgeEntriesOut(
        entries=[KnowledgeEntryOut(**e) for e in found], next_cursor=next_cursor
    )


@router.get("/{space}/entries/{root}", response_model=KnowledgeEntryOut)
async def get_entry(space: str, root: str, principal: ReadPrincipal) -> KnowledgeEntryOut:
    """One live entry, by its id or its path in the knowledge base."""
    with Errors("read a knowledge base entry"):
        sp, _ = await knowledge.open_space(principal.user_id, space)
        return KnowledgeEntryOut(**await knowledge_reads.entry(sp, root, principal.user_id))


@router.get("/{space}/entries/{root}/history", response_model=KnowledgeHistoryOut)
async def entry_history(space: str, root: str, principal: ReadPrincipal) -> KnowledgeHistoryOut:
    """An entry's publishes, newest first."""
    with Errors("read a knowledge base entry's history"):
        sp, _ = await knowledge.open_space(principal.user_id, space)
        found = await knowledge_reads.history(sp, root, principal.user_id)
    return KnowledgeHistoryOut(publications=[PublicationOut(**p) for p in found])


@router.post("/{space}/publish", response_model=PublishOut)
async def publish(
    space: str, body: PublishIn, principal: WritePrincipal, request: Request
) -> PublishOut:
    """Publish a Drive file, folder or memo, or a thread, to the knowledge
    base as a new entry, or, with ``entry``, publish an update of one, from
    the source the body names or, with none, the one it was last published
    from: a new version of each file that changed, new files added, files
    the source no longer has withdrawn from the entry. ``exists`` (409)
    where a new entry's path is taken."""
    uid = principal.user_id

    async def checked() -> cli_approval.Checked[knowledge.Source]:
        """What would refuse the publish, checked before the user is asked,
        and again after their OK."""
        sp, member = await knowledge.open_space(uid, space)
        knowledge.require_publish(sp, member)
        rows = await knowledge.to_change(sp, uid, body.entry, "changes") if body.entry else None
        last = rows[-1] if rows else None
        source = await _source(principal, body, last)
        await knowledge.check(sp, last, source, to=body.path, title=body.title)
        return cli_approval.Checked(
            sp, rows, source,
            source_kind="thread" if isinstance(source, knowledge.ThreadSource) else "drive",
            source_label=_label(source),
            source_space_id=source.space.space_id if isinstance(source, knowledge.DriveSource) else None,
        )

    with Errors("publish to the knowledge base"):
        now = await cli_approval.knowledge_publish(
            request, principal, body, await checked(), checked
        )
        assert now.source is not None
        done = await knowledge.publish(
            now.space, actor(principal, request), now.source,
            to=body.path, title=body.title, summary=body.summary, note=body.note,
            update=now.rows,
        )
        view = await knowledge_reads.published(now.space, done, uid)
    return PublishOut(entry=KnowledgeEntryOut(**view), created=done.created)


@router.post("/{space}/entries/{root}/unpublish", response_model=UnpublishedOut)
async def unpublish(
    space: str, root: str, principal: WritePrincipal, request: Request
) -> UnpublishedOut:
    """Unpublish an entry the caller published, or any as a manager: it
    goes to the knowledge base's trash, which only its managers see, purged
    after the trash's days. From a computer's token it waits for the user's
    OK in the app."""

    async def checked() -> cli_approval.Checked[None]:
        sp, _ = await knowledge.open_space(principal.user_id, space)
        return cli_approval.Checked(
            sp, await knowledge.to_change(sp, principal.user_id, root, "unpublishes")
        )

    with Errors("unpublish a knowledge base entry"):
        now = await cli_approval.knowledge_unpublish(request, principal, await checked(), checked)
        assert now.rows is not None
        trash_id = await knowledge.unpublish(now.space, now.rows, actor(principal, request))
    return UnpublishedOut(trash_id=trash_id)


@router.delete("/{space}/entries/{root}", response_model=UnpublishedOut)
async def unpublish_by_delete(
    space: str, root: str, principal: WritePrincipal, request: Request
) -> UnpublishedOut:
    """``POST .../unpublish``, as the web app has sent it; a computer's token
    is refused a DELETE (``require_scopes``) and sends the POST."""
    return await unpublish(space, root, principal, request)


# --- the console ---------------------------------------------------------------


@router.delete(
    "/service/{publication_root}", response_model=UnpublishedOut, dependencies=[ServiceCaller]
)
async def unpublish_for_console(
    publication_root: UUID,
    org_id: str = Query(..., min_length=1),
    actor_id: str = Query(..., min_length=1, max_length=255),
) -> UnpublishedOut:
    """Take down any entry of one of the organization's knowledge bases, as
    the owner or admin ``actor_id`` asked in the console: unpublished and
    deleted for good at once, with every version, not left in the trash.
    The activity log records it as theirs. 404 for an entry of another
    organization."""
    with Errors("unpublish a knowledge base entry for the console"):
        trash_id = await knowledge_takedown.unpublish_for_console(
            str(publication_root), org_id=org_id, actor_id=actor_id
        )
    return UnpublishedOut(trash_id=trash_id)
