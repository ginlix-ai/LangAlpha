"""The organization library: skills members publish for every member of
their organization.

A skill item is a snapshot of the publisher's skill, which a member installs
into their own account; publishing the skill again replaces the snapshot,
and an installed copy whose hash differs from it has an update available.
Whose library an item is in is the organization the auth service names the
publisher's account a member of; an account never moves between
organizations, so the item stays there when the publisher is later suspended
or removed.

Threads and files are published to the knowledge base now
(``app/knowledge.py``). A publish of either answers 410 ``gone``, so a
client from before says why; the library holds skills alone.

The routes answer 404 unless the ``org_library`` flag resolves on for the
caller, which needs ``teams`` and the organization's grant. Who may publish
is the ``org_library.publish`` rule, which the auth service sends per account
(owners and admins always allowed). Owners and admins remove other members'
items from the console, through the two service routes at the end.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field, model_validator

from src.server.database import org_library as library_db
from src.server.services import org_library as library
from src.server.services.features import Member, org_member
from src.server.services.policy import ORG_LIBRARY_PUBLISH
from src.server.utils.api import CurrentUserId, ServiceCaller, handle_api_exceptions

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/org-library", tags=["Organization library"])

FEATURE = "org_library"
TITLE_MAX = library_db.TITLE_MAX
SUMMARY_MAX = library.SUMMARY_MAX

#: What a listing may name: the library holds skills alone.
Kind = Literal["skill"]

#: What the console's listing may name: it still filters by the kinds the
#: library held before the knowledge base, and a retired one lists nothing.
ConsoleKind = Literal["thread", "file", "skill"]


class LibraryItem(BaseModel):
    item_id: str
    kind: Literal["skill"]
    title: str
    summary: str
    publisher_name: str | None
    #: The caller published it, so may edit or remove it.
    mine: bool
    audience: Literal["organization"] = "organization"
    published_at: datetime
    updated_at: datetime
    #: The name it installs under.
    skill_name: str
    #: The caller installed this skill from the library.
    installed: bool = False
    #: The caller's installed copy is not the snapshot the library holds now.
    update_available: bool = False


class LibraryPage(BaseModel):
    items: list[LibraryItem]
    next_cursor: str | None
    #: Whether the caller may publish, so a client can grey out the action.
    can_publish: bool


class PublishedLookup(BaseModel):
    item: LibraryItem | None
    can_publish: bool


class PublishRequest(BaseModel):
    #: ``skill``; a thread or file, retired, is refused ``gone`` (410).
    kind: Literal["thread", "file", "skill"]
    #: The name of one of the caller's account-wide skills.
    skill_name: str | None = Field(default=None, min_length=1, max_length=64)
    #: None names it after the skill, or keeps the title an earlier publish
    #: gave it.
    title: str | None = Field(default=None, min_length=1, max_length=TITLE_MAX)
    summary: str | None = Field(default=None, max_length=SUMMARY_MAX)

    @model_validator(mode="after")
    def _skill_named(self) -> "PublishRequest":
        if self.kind == "skill" and self.skill_name is None:
            raise ValueError("send skill_name for a skill")
        return self


class EditRequest(BaseModel):
    title: str | None = Field(default=None, min_length=1, max_length=TITLE_MAX)
    summary: str | None = Field(default=None, max_length=SUMMARY_MAX)

    @model_validator(mode="after")
    def _something(self) -> "EditRequest":
        if self.title is None and self.summary is None:
            raise ValueError("send a title or a summary")
        return self


class ServiceLibraryItem(LibraryItem):
    publisher_id: str
    #: Whether a member can open it now; the console requires the field, and
    #: every skill item is.
    listed: bool = True


class ServiceLibraryPage(BaseModel):
    items: list[ServiceLibraryItem]
    next_cursor: str | None


def _item(row: dict[str, Any], user_id: str | None) -> dict[str, Any]:
    installed_hash = row.get("installed_hash")
    return {
        "item_id": row["item_id"],
        "kind": row["kind"],
        "title": row["title"],
        "summary": row["summary"],
        "publisher_name": row.get("publisher_name") or None,
        "mine": user_id is not None and row["publisher_id"] == user_id,
        "published_at": row["published_at"],
        "updated_at": row["updated_at"],
        "skill_name": row.get("skill_name"),
        "installed": installed_hash is not None,
        "update_available": installed_hash is not None
        and installed_hash != row.get("content_hash"),
    }


async def _member(user_id: str) -> Member:
    """The caller, when the library is on for them: an active member of an
    organization granted ``org_library``. 404 otherwise, as an off route; 503
    while the account cannot be read."""
    member = await org_member(user_id, FEATURE)
    if member is None:
        raise library.not_found()
    return member


async def _page(
    org_id: str, *, viewer: str | None, cursor: str | None, limit: int
) -> tuple[list[dict[str, Any]], str | None]:
    """One page of the organization's skills."""
    try:
        return await library_db.list_items(
            org_id, viewer=viewer, cursor=cursor, limit=limit
        )
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid cursor")


@router.get("", response_model=LibraryPage)
@handle_api_exceptions("list the library", logger)
async def list_library(
    user_id: CurrentUserId,
    kind: Kind | None = None,
    cursor: str | None = None,
    limit: int = Query(default=library_db.PAGE_SIZE, ge=1, le=100),
) -> LibraryPage:
    """The caller's organization's skills, newest first."""
    member = await _member(user_id)
    rows, next_cursor = await _page(member.org.id, viewer=user_id, cursor=cursor, limit=limit)
    return LibraryPage(
        items=[LibraryItem(**_item(row, user_id)) for row in rows],
        next_cursor=next_cursor,
        can_publish=member.policy.allows(ORG_LIBRARY_PUBLISH),
    )


@router.get("/published", response_model=PublishedLookup)
@handle_api_exceptions("look up a library item", logger)
async def find_published(
    user_id: CurrentUserId,
    skill_name: str = Query(..., min_length=1, max_length=64),
) -> PublishedLookup:
    """The item the caller's skill is published as, if any, for the skills
    list."""
    member = await _member(user_id)
    row = await library_db.find_skill_item(member.org.id, user_id, skill_name)
    return PublishedLookup(
        item=LibraryItem(**_item(row, user_id)) if row else None,
        can_publish=member.policy.allows(ORG_LIBRARY_PUBLISH),
    )


@router.post("", response_model=LibraryItem)
@handle_api_exceptions("publish to the library", logger)
async def publish_item(request: PublishRequest, user_id: CurrentUserId) -> LibraryItem:
    """Publish one of the caller's account-wide skills, or replace the
    snapshot of the item it is already published as. A thread or file is
    refused 410 ``gone``: the knowledge base publishes those now."""
    member = await _member(user_id)
    if request.kind != "skill":
        raise library.gone()
    # The rule's own act names the knowledge base, which it also gates.
    member.policy.require(ORG_LIBRARY_PUBLISH, "Publishing a skill to the organization")
    title, summary = library.cleaned(request.title, request.summary)
    row = await library.publish_skill(
        member.org.id, user_id, request.skill_name or "", title, summary
    )
    return LibraryItem(**_item(row, user_id))


@router.post("/{item_id}/install", response_model=LibraryItem)
@handle_api_exceptions("install a library skill", logger)
async def install_skill(item_id: UUID, user_id: CurrentUserId) -> LibraryItem:
    """Install a skill item into the caller's account, or update the copy an
    earlier install made to the snapshot the library holds now.

    A skill of the caller's own by that name is never replaced: 409
    ``name_taken``. Installing what is already installed is a no-op that
    answers the same.
    """
    member = await _member(user_id)
    row = await library.install_skill(member.org.id, user_id, str(item_id))
    return LibraryItem(**_item(row, user_id))


@router.patch("/{item_id}", response_model=LibraryItem)
@handle_api_exceptions("edit a library item", logger)
async def edit_item(
    item_id: UUID, request: EditRequest, user_id: CurrentUserId
) -> LibraryItem:
    """Change the title or summary of a skill item the caller published."""
    member = await _member(user_id)
    row = await library.edit_item(
        member.org.id, user_id, str(item_id), request.title, request.summary
    )
    return LibraryItem(**_item(row, user_id))


@router.delete("/{item_id}", status_code=204)
@handle_api_exceptions("remove a library item", logger)
async def remove_item(item_id: UUID, user_id: CurrentUserId) -> None:
    """Remove an item the caller published."""
    member = await _member(user_id)
    await library.remove_item(
        str(item_id), org_id=member.org.id, actor_id=user_id, publisher_id=user_id
    )


# --- the console ---------------------------------------------------------------


@router.get("/service", response_model=ServiceLibraryPage, dependencies=[ServiceCaller])
@handle_api_exceptions("list the library for the console", logger)
async def list_for_console(
    org_id: str = Query(..., min_length=1),
    kind: ConsoleKind | None = None,
    cursor: str | None = None,
    limit: int = Query(default=library_db.PAGE_SIZE, ge=1, le=100),
) -> ServiceLibraryPage:
    """Every skill of the organization, newest first, for its owners and
    admins to moderate. Read whatever the flags say now: the items are the
    organization's. A thread or file filter, retired, answers an empty page."""
    if kind not in (None, "skill"):
        return ServiceLibraryPage(items=[], next_cursor=None)
    rows, next_cursor = await _page(org_id, viewer=None, cursor=cursor, limit=limit)
    return ServiceLibraryPage(
        items=[
            ServiceLibraryItem(**_item(row, None), publisher_id=row["publisher_id"])
            for row in rows
        ],
        next_cursor=next_cursor,
    )


@router.delete("/service/{item_id}", status_code=204, dependencies=[ServiceCaller])
@handle_api_exceptions("remove a library item for the console", logger)
async def remove_for_console(
    item_id: UUID,
    org_id: str = Query(..., min_length=1),
    actor_id: str = Query(..., min_length=1, max_length=255),
) -> None:
    """Remove one of the organization's items, of any kind, as the owner or
    admin ``actor_id`` asked in the console; the activity log records it as
    theirs. 404 for an item of another organization."""
    await library.remove_item(str(item_id), org_id=org_id, actor_id=actor_id)
