"""The organization catalog: skills an organization publishes to its members.

Every route answers 404 unless the caller is an active member of an
organization with ``org_library`` on (``services/org_catalog/rights.py``
says who may do what). A computer's token reads the catalog and changes
none of it, since any code on the computer holds that token: the agent
changes it through tools the server runs for the turn's user, each asking
the user first (``src/tools/org_catalog``).

The platform console still lists and removes the organization's skills
through the two ``/api/v1/org-library/service`` routes at the end, answered
from the catalog in the shape it parses.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Awaitable, Callable
from typing import Annotated, ParamSpec, TypeVar
from uuid import UUID

from fastapi import APIRouter, Depends, File, Form, HTTPException, Path, Query, Response, UploadFile

from src.server.database.org_catalog import CONSOLE_PAGE
from src.server.dependencies.principal import ReadPrincipal, WorkspaceWritePrincipal, refuse_computer
from src.server.models.org_catalog import (
    NOTE_MAX,
    AudienceIn,
    ConsoleKind,
    DiffOut,
    EventsPage,
    FilesOut,
    ItemDetail,
    ItemsPage,
    LiveIn,
    MaintainerIn,
    Note,
    PublishIn,
    PublishOut,
    RequestIn,
    ServiceLibraryPage,
)
from src.server.services.org_catalog import (
    audience,
    diff,
    maintainers,
    publish,
    requests,
    rights,
    versions,
    views,
)
from src.server.services.org_catalog.errors import CatalogRefusal
from src.server.services.org_catalog.rights import Viewer
from src.server.services.user_skills.limits import MAX_SKILL_ARCHIVE_BYTES
from src.server.utils.api import ServiceCaller, handle_api_exceptions
from src.server.utils.uploads import read_capped

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/org-catalog", tags=["Organization catalog"])

_PERSON_ONLY = (
    "A computer cannot change the catalog. Ask the user to do it in the app, or use the "
    "catalog tools if you have them."
)

P = ParamSpec("P")
T = TypeVar("T")


def _answered(func: Callable[P, Awaitable[T]]) -> Callable[P, Awaitable[T]]:
    """``func`` with the catalog's refusals answered as the API's errors."""

    @functools.wraps(func)
    async def run(*args: P.args, **kwargs: P.kwargs) -> T:
        try:
            return await func(*args, **kwargs)
        except CatalogRefusal as e:
            detail = e.message if e.plain else {"type": e.kind, "message": e.message, **e.extra}
            raise HTTPException(status_code=e.status, detail=detail) from None

    return run


def _route(action: str) -> Callable[[Callable[P, Awaitable[T]]], Callable[P, Awaitable[T]]]:
    """Every route's errors: a refusal as the API answers it, anything else
    a logged 500."""

    def decorate(func: Callable[P, Awaitable[T]]) -> Callable[P, Awaitable[T]]:
        return handle_api_exceptions(action, logger)(_answered(func))

    return decorate


@_answered
async def _reader(principal: ReadPrincipal) -> Viewer:
    return await rights.viewer_for(principal.user_id)


@_answered
async def _editor(principal: WorkspaceWritePrincipal) -> Viewer:
    """A person changing the catalog, their rights read fresh."""
    refuse_computer(principal, _PERSON_ONLY)
    return await rights.viewer_for(principal.user_id, recheck=True)


CatalogViewer = Annotated[Viewer, Depends(_reader)]
CatalogEditor = Annotated[Viewer, Depends(_editor)]


# --- reads ------------------------------------------------------------------------


@router.get("/items", response_model=ItemsPage)
@_route("list the catalog")
async def list_items(viewer: CatalogViewer) -> ItemsPage:
    """Every item the caller sees, what they may publish and where they may
    deploy."""
    return await views.listing(viewer)


@router.get("/items/{item_id}", response_model=ItemDetail)
@_route("read a catalog item")
async def get_item(item_id: UUID, viewer: CatalogViewer) -> ItemDetail:
    return await views.detail(viewer, str(item_id))


@router.get("/items/{item_id}/events", response_model=EventsPage)
@_route("read a catalog item's history")
async def get_events(item_id: UUID, viewer: CatalogViewer) -> EventsPage:
    return await views.events(viewer, str(item_id))


@router.get("/items/{item_id}/versions/{version}/files", response_model=FilesOut)
@_route("list a catalog version's files")
async def get_files(item_id: UUID, version: int, viewer: CatalogViewer) -> FilesOut:
    return await diff.files(viewer, str(item_id), version)


@router.get(
    "/items/{item_id}/versions/{version}/archive",
    response_class=Response,
    responses={200: {"content": {"application/zip": {}}}},
)
@_route("download a catalog version")
async def get_archive(item_id: UUID, version: int, viewer: CatalogViewer) -> Response:
    """A version's folder as a zip: scripts, references and templates
    with its SKILL.md."""
    name, raw = await diff.archive(viewer, str(item_id), version)
    return Response(
        raw,
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{name}-v{version}.zip"'},
    )


@router.get("/items/{item_id}/diff", response_model=DiffOut)
@_route("compare catalog versions")
async def get_diff(
    item_id: UUID,
    viewer: CatalogViewer,
    from_: int = Query(..., alias="from", ge=1),
    to: int | None = Query(None, ge=1, description="The draft, else the live version, when absent."),
) -> DiffOut:
    return await diff.diff(viewer, str(item_id), from_, to)


# --- publishing ---------------------------------------------------------------------


@router.post("/publish", response_model=PublishOut)
@_route("publish to the catalog")
async def publish_skill(body: PublishIn, viewer: CatalogEditor) -> PublishOut:
    """Publish one of the caller's own skills as the next version of the
    item of its name, creating the item when the catalog has none."""
    content = await publish.from_skill(viewer.user_id, body.skill_name, body.workspace_id)
    published = await publish.publish(
        viewer, content, note=body.note, draft=body.draft,
        expected_last_version=body.expected_last_version,
    )
    return PublishOut(**published._asdict())


@router.post("/publish-archive", response_model=PublishOut)
@_route("publish an archive to the catalog")
async def publish_archive(
    viewer: CatalogEditor,
    note: Annotated[Note, Form(min_length=1, max_length=NOTE_MAX)],
    archive: UploadFile = File(...),
    draft: bool = Form(False),
    expected_last_version: int | None = Form(None),
) -> PublishOut:
    """Publish a zip of a skill folder, checked as a skill upload is."""
    content = await publish.from_archive(await read_capped(archive, MAX_SKILL_ARCHIVE_BYTES))
    published = await publish.publish(
        viewer, content, note=note, draft=draft, expected_last_version=expected_last_version
    )
    return PublishOut(**published._asdict())


# --- what is live -----------------------------------------------------------------


@router.post("/items/{item_id}/live", response_model=ItemDetail)
@_route("make a catalog version live")
async def make_live(item_id: UUID, body: LiveIn, viewer: CatalogEditor) -> ItemDetail:
    """Promote the draft, or roll back to an earlier version; 409 ``changed``
    when ``expected`` no longer is the item's live version and draft."""
    expected = body.expected.model_dump() if body.expected else None
    await versions.make_live(viewer, str(item_id), body.version, expected=expected)
    return await views.detail(viewer, str(item_id))


@router.post("/items/{item_id}/unpublish", response_model=ItemDetail)
@_route("unpublish a catalog item")
async def unpublish(
    item_id: UUID,
    viewer: CatalogEditor,
    version: int | None = Query(None, ge=1, description="The live version the user chose to take down."),
) -> ItemDetail:
    """Take the live version down; the draft and the audience stay. 409
    ``changed`` when ``version`` is no longer the live one."""
    expected = {"live_version": version} if version is not None else None
    await versions.unpublish(viewer, str(item_id), expected=expected)
    return await views.detail(viewer, str(item_id))


@router.delete("/items/{item_id}/draft", response_model=ItemDetail)
@_route("discard a catalog draft")
async def discard_draft(
    item_id: UUID,
    viewer: CatalogEditor,
    version: int | None = Query(None, ge=1, description="The draft the user chose to discard."),
) -> ItemDetail:
    """Drop the draft; 409 ``changed`` when ``version`` is no longer the draft."""
    expected = {"draft_version": version} if version is not None else None
    await versions.discard_draft(viewer, str(item_id), expected=expected)
    return await views.detail(viewer, str(item_id))


# --- audience, maintainers and requests ---------------------------------------------


@router.put("/items/{item_id}/audience", response_model=ItemDetail)
@_route("set a catalog item's audience")
async def set_audience(item_id: UUID, body: AudienceIn, viewer: CatalogEditor) -> ItemDetail:
    """409 ``audience_changed`` when ``expected`` no longer is the audience."""
    expected = body.expected
    await audience.set_audience(
        viewer, str(item_id), body.org, body.team_ids,
        expected=audience.as_expected(expected.org, expected.team_ids) if expected else None,
    )
    return await views.detail(viewer, str(item_id))


@router.post("/items/{item_id}/maintainers", response_model=ItemDetail)
@_route("add a catalog maintainer")
async def add_maintainer(item_id: UUID, body: MaintainerIn, viewer: CatalogEditor) -> ItemDetail:
    await maintainers.add(viewer, str(item_id), body.email)
    return await views.detail(viewer, str(item_id))


@router.delete(
    "/items/{item_id}/maintainers/{user_id}",
    response_model=ItemDetail,
    responses={204: {"description": "Removed; the caller can no longer see the item."}},
)
@_route("remove a catalog maintainer")
async def remove_maintainer(
    item_id: UUID,
    viewer: CatalogEditor,
    user_id: str = Path(..., min_length=1, max_length=255),
) -> ItemDetail | Response:
    """The item after the removal; 204 when a maintainer removing themselves
    can no longer see it (nothing live, and not a deployer)."""
    await maintainers.remove(viewer, str(item_id), user_id)
    try:
        return await views.detail(viewer, str(item_id))
    except CatalogRefusal as e:
        if e.status != 404:
            raise
        return Response(status_code=204)


@router.post("/items/{item_id}/requests", response_model=ItemDetail)
@_route("ask for a catalog audience")
async def ask_audience(item_id: UUID, body: RequestIn, viewer: CatalogEditor) -> ItemDetail:
    await requests.ask(viewer, str(item_id), body.org, body.team_ids, body.note)
    return await views.detail(viewer, str(item_id))


@router.delete("/requests/{request_id}", status_code=204)
@_route("dismiss a catalog request")
async def dismiss_request(request_id: UUID, viewer: CatalogEditor) -> None:
    await requests.dismiss(viewer, str(request_id))


# --- the console ---------------------------------------------------------------------

console_router = APIRouter(prefix="/api/v1/org-library", tags=["Organization catalog"])


@console_router.get("/service", response_model=ServiceLibraryPage, dependencies=[ServiceCaller])
@_route("list the catalog for the console")
async def list_for_console(
    org_id: str = Query(..., min_length=1),
    kind: ConsoleKind | None = None,
    cursor: str | None = None,
    limit: int = Query(default=CONSOLE_PAGE, ge=1, le=100),
) -> ServiceLibraryPage:
    """Every live skill of the organization, newest version first, for its
    owners and admins to moderate. A thread or file filter, retired,
    answers an empty page."""
    if kind not in (None, "skill"):
        return ServiceLibraryPage(items=[], next_cursor=None)
    return await views.console_page(org_id, cursor=cursor, limit=limit)


@console_router.delete("/service/{item_id}", status_code=204, dependencies=[ServiceCaller])
@_route("take a catalog item down for the console")
async def remove_for_console(
    item_id: UUID,
    org_id: str = Query(..., min_length=1),
    actor_id: str = Query(..., min_length=1, max_length=255),
) -> None:
    """Take one of the organization's skills down from everyone, as the
    owner or admin ``actor_id`` asked in the console: its live version comes
    down, its draft is discarded and its audience clears, recorded as their
    act. 404 for an item of
    another organization."""
    await versions.take_down(org_id, str(item_id), actor_id)
