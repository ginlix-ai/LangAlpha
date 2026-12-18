"""The organization catalog: skills an organization publishes to its members.

Every route answers 404 unless the caller is an active member of an
organization with ``org_library`` on (``services/org_catalog/rights.py``
says who may do what). A computer's token changes it only with the user's
OK in the app, since any code on the computer holds that token: each write
holds such a request for the user's answer (``la admin catalog``,
``cli_approval.catalog_change``).

The platform console still lists and removes the organization's skills
through the two ``/api/v1/org-library/service`` routes at the end, answered
from the catalog in the shape it parses.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Awaitable, Callable, Mapping
from typing import Annotated, Any, ParamSpec, TypeVar
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response
from pydantic import BaseModel

from src.server.database.org_catalog import CONSOLE_PAGE
from src.server.dependencies import cli_approval
from src.server.dependencies.principal import (
    Principal,
    ReadPrincipal,
    WorkspaceDeletePrincipal,
    WorkspaceWritePrincipal,
)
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
    changes,
    diff,
    maintainers,
    publish,
    requests,
    rights,
    versions,
    views,
)
from src.server.services.org_catalog.changes import Change
from src.server.services.org_catalog.errors import CatalogRefusal
from src.server.services.org_catalog.rights import Viewer
from src.server.services.user_skills.limits import MAX_SKILL_ARCHIVE_BYTES
from src.server.utils.api import ServiceCaller, handle_api_exceptions
from src.server.utils.uploads import read_body

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/org-catalog", tags=["Organization catalog"])

P = ParamSpec("P")
T = TypeVar("T")


def _answered(func: Callable[P, Awaitable[T]]) -> Callable[P, Awaitable[T]]:
    """``func`` with the catalog's refusals answered as the API's errors."""

    @functools.wraps(func)
    async def run(*args: P.args, **kwargs: P.kwargs) -> T:
        try:
            return await func(*args, **kwargs)
        except CatalogRefusal as e:
            raise _refusal(e) from None

    return run


def _refusal(e: CatalogRefusal) -> HTTPException:
    detail = e.message if e.plain else {"type": e.kind, "message": e.message, **e.extra}
    return HTTPException(status_code=e.status, detail=detail)


def _route(action: str) -> Callable[[Callable[P, Awaitable[T]]], Callable[P, Awaitable[T]]]:
    """Every route's errors: a refusal as the API answers it, anything else
    a logged 500."""

    def decorate(func: Callable[P, Awaitable[T]]) -> Callable[P, Awaitable[T]]:
        return handle_api_exceptions(action, logger)(_answered(func))

    return decorate


@_answered
async def _reader(principal: ReadPrincipal) -> Viewer:
    return await rights.viewer_for(principal.user_id)


class CatalogEdit:
    """A change to the catalog by the caller, whose rights were read fresh.

    A person changes it at once, expecting what their own request says. A
    computer's token waits for the user's OK in the app and then writes as
    its rights stand once the OK is given (``cli_approval.catalog_change``),
    expecting what the dialog showed as well."""

    def __init__(self, viewer: Viewer, principal: Principal, request: Request) -> None:
        self.viewer = viewer
        self.principal = principal
        self.request = request

    async def run(
        self,
        kind: str,
        plan: Callable[[Viewer, Mapping[str, Any]], Awaitable[Change]],
        write: Callable[[Viewer, Mapping[str, Any] | None, Change | None], Awaitable[T]],
        *,
        stated: Mapping[str, Any] | None = None,
        body: BaseModel | None = None,
    ) -> T:
        """``write`` the change ``plan`` reads, given the viewer to write as,
        what to expect of the item (None for nothing) and the approved
        change (None when no one was asked). ``stated`` is what the request
        says it expects of the item; ``body`` its parsed body, which the OK
        stands for with its path and query."""
        stated = dict(stated or {})
        approved = await cli_approval.catalog_change(
            self.request, self.principal, kind, lambda viewer: plan(viewer, stated),
            viewer=self.viewer, body=body,
        )
        if approved is None:
            return await write(self.viewer, stated or None, None)
        self.viewer = approved.viewer
        expected = {**stated, **approved.change.expected}
        return await write(self.viewer, expected or None, approved.change)


async def _edit(principal: Principal, request: Request) -> CatalogEdit:
    try:
        viewer = await rights.viewer_for(principal.user_id, recheck=True)
    except CatalogRefusal as e:
        raise _refusal(e) from None
    return CatalogEdit(viewer, principal, request)


async def _editor(principal: WorkspaceWritePrincipal, request: Request) -> CatalogEdit:
    return await _edit(principal, request)


async def _deleter(principal: WorkspaceDeletePrincipal, request: Request) -> CatalogEdit:
    """For a DELETE, which a computer's token may send only to a route that
    holds it for the user's OK, as each of these does."""
    return await _edit(principal, request)


CatalogViewer = Annotated[Viewer, Depends(_reader)]
CatalogEditor = Annotated[CatalogEdit, Depends(_editor)]
CatalogDeleter = Annotated[CatalogEdit, Depends(_deleter)]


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
# Each write below goes through ``CatalogEdit.run``: it asks the user first
# when a computer's token sends it, and expects what its request says.


@router.post("/publish", response_model=PublishOut)
@_route("publish to the catalog")
async def publish_skill(body: PublishIn, edit: CatalogEditor) -> PublishOut:
    """Publish one of the caller's own skills as the next version of the
    item of its name, creating the item when the catalog has none."""
    content = await publish.from_skill(edit.principal.user_id, body.skill_name, body.workspace_id)
    return await _publish(edit, content, body.note, body.draft, body.expected_last_version, body)


@router.post(
    "/publish-zip",
    response_model=PublishOut,
    openapi_extra={"requestBody": {"content": {"application/zip": {}}, "required": True}},
)
@_route("publish a skill folder to the catalog")
async def publish_zip(
    request: Request,
    edit: CatalogEditor,
    note: Annotated[Note, Query(min_length=1, max_length=NOTE_MAX)],
    draft: bool = False,
) -> PublishOut:
    """Publish a zip of a skill folder sent as the request body, as ``la
    admin catalog publish`` sends the folder it zipped; checked as a skill
    upload is."""
    content = await publish.from_archive(await read_body(request, MAX_SKILL_ARCHIVE_BYTES))
    return await _publish(edit, content, note, draft)


async def _publish(
    edit: CatalogEdit,
    content: publish.Content,
    note: str,
    draft: bool,
    last_version: int | None = None,
    body: PublishIn | None = None,
) -> PublishOut:
    async def write(viewer: Viewer, expected: Mapping[str, Any] | None, _: Any) -> PublishOut:
        published = await publish.publish(viewer, content, note=note, draft=draft, expected=expected)
        return PublishOut(**published._asdict())

    return await edit.run(
        "publish",
        lambda viewer, stated: changes.publish_change(viewer, content, note, draft, stated),
        write,
        stated={"last_version": last_version} if last_version is not None else None,
        body=body,
    )


# --- what is live -----------------------------------------------------------------


@router.post("/items/{item_id}/live", response_model=ItemDetail)
@_route("make a catalog version live")
async def make_live(item_id: UUID, body: LiveIn, edit: CatalogEditor) -> ItemDetail:
    """Promote the draft, or roll back to an earlier version; 409 ``changed``
    when ``expected`` no longer is the item's live version and draft."""
    item = str(item_id)
    await edit.run(
        "live",
        lambda viewer, stated: changes.live_change(viewer, item, body.version, stated),
        lambda viewer, expected, _: versions.make_live(viewer, item, body.version, expected=expected),
        stated=body.expected.model_dump() if body.expected else None,
        body=body,
    )
    return await views.detail(edit.viewer, item)


@router.post("/items/{item_id}/unpublish", response_model=ItemDetail)
@_route("unpublish a catalog item")
async def unpublish(
    item_id: UUID,
    edit: CatalogEditor,
    version: int | None = Query(None, ge=1, description="The live version the user chose to take down."),
) -> ItemDetail:
    """Take the live version down; the draft and the audience stay. 409
    ``changed`` when ``version`` is no longer the live one."""
    item = str(item_id)
    await edit.run(
        "unpublish",
        lambda viewer, stated: changes.unpublish_change(viewer, item, stated),
        lambda viewer, expected, _: versions.unpublish(viewer, item, expected=expected),
        stated=None if version is None else {"live_version": version},
    )
    return await views.detail(edit.viewer, item)


@router.delete("/items/{item_id}/draft", response_model=ItemDetail)
@_route("discard a catalog draft")
async def discard_draft(
    item_id: UUID,
    edit: CatalogDeleter,
    version: int | None = Query(None, ge=1, description="The draft the user chose to discard."),
) -> ItemDetail:
    """Drop the draft; 409 ``changed`` when ``version`` is no longer the draft."""
    item = str(item_id)
    await edit.run(
        "discard",
        lambda viewer, stated: changes.discard_change(viewer, item, stated),
        lambda viewer, expected, _: versions.discard_draft(viewer, item, expected=expected),
        stated=None if version is None else {"draft_version": version},
    )
    return await views.detail(edit.viewer, item)


# --- audience, maintainers and requests ---------------------------------------------


@router.put("/items/{item_id}/audience", response_model=ItemDetail)
@_route("set a catalog item's audience")
async def set_audience(item_id: UUID, body: AudienceIn, edit: CatalogEditor) -> ItemDetail:
    """409 ``audience_changed`` when ``expected`` no longer is the audience."""
    item = str(item_id)
    stated = body.expected
    await edit.run(
        "audience",
        lambda viewer, stated: changes.audience_change(viewer, item, body.org, body.team_ids, stated),
        lambda viewer, expected, _: audience.set_audience(
            viewer, item, body.org, body.team_ids, expected=expected
        ),
        stated=audience.as_expected(stated.org, stated.team_ids) if stated else None,
        body=body,
    )
    return await views.detail(edit.viewer, item)


@router.post("/items/{item_id}/maintainers", response_model=ItemDetail)
@_route("add a catalog maintainer")
async def add_maintainer(item_id: UUID, body: MaintainerIn, edit: CatalogEditor) -> ItemDetail:
    item = str(item_id)

    async def write(viewer: Viewer, _: Any, change: Change | None) -> None:
        if change is None:
            await maintainers.add(viewer, item, body.email)
        else:
            # The person the dialog named, never the address resolved again.
            await maintainers.change(viewer, item, add_ids=[change.pinned["person"]])

    await edit.run(
        "maintainer_add",
        lambda viewer, _: changes.maintainer_add_change(viewer, item, body.email),
        write,
        body=body,
    )
    return await views.detail(edit.viewer, item)


@router.delete(
    "/items/{item_id}/maintainers/{user_id}",
    response_model=ItemDetail,
    responses={204: {"description": "Removed; the caller can no longer see the item."}},
)
@_route("remove a catalog maintainer")
async def remove_maintainer(
    item_id: UUID,
    edit: CatalogDeleter,
    user_id: str = Path(..., min_length=1, max_length=255),
) -> ItemDetail | Response:
    """The item after the removal; 204 when a maintainer removing themselves
    can no longer see it (nothing live, and not a deployer)."""
    item = str(item_id)
    await edit.run(
        "maintainer_remove",
        lambda viewer, _: changes.maintainer_remove_change(viewer, item, user_id),
        lambda viewer, _, __: maintainers.remove(viewer, item, user_id),
    )
    try:
        return await views.detail(edit.viewer, item)
    except CatalogRefusal as e:
        if e.status != 404:
            raise
        return Response(status_code=204)


@router.post("/items/{item_id}/requests", response_model=ItemDetail)
@_route("ask for a catalog audience")
async def ask_audience(item_id: UUID, body: RequestIn, edit: CatalogEditor) -> ItemDetail:
    item = str(item_id)
    await edit.run(
        "ask",
        lambda viewer, _: changes.ask_change(viewer, item, body.org, body.team_ids, body.note),
        lambda viewer, _, __: requests.ask(viewer, item, body.org, body.team_ids, body.note),
        body=body,
    )
    return await views.detail(edit.viewer, item)


@router.delete("/requests/{request_id}", status_code=204)
@_route("dismiss a catalog request")
async def dismiss_request(request_id: UUID, edit: CatalogDeleter) -> None:
    request = str(request_id)
    await edit.run(
        "dismiss",
        lambda viewer, _: changes.dismiss_change(viewer, request),
        lambda viewer, _, __: requests.dismiss(viewer, request),
    )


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
