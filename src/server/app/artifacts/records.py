"""The owner's routes on a file's record: find or make it, where its comments
go, publishing and versions. A chart's or a Drive file's record takes the
first two and nothing else: every other route takes its record through
``reached_file``, which answers their ids as not found. A Drive file's record
is its owner's alone, in their Home, which is never shared, and answers as
not found while the ``drive`` feature is off for them.

A shared Drive file has a link of its own (``drive_link``), which the routes
that share, publish and version take too (``reached_link``), for anyone who
may change the file (``services/artifacts/drive_links``).

A shared workspace's members use them as its owner does: the record is the
holder's, read and written as the holder's rows (``Access.owner_id``), while
who acted is the member, and who a link may open to is judged by the
holder's organization, as the link's visitors are. Publishing, unsharing,
choosing the audience and keeping a shared file updated go as far as the
workspace's managers allow (``shared_workspaces.share_out``)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query

from src.server.app.artifacts.models import (
    ArtifactGrantResponse,
    ArtifactLookupResponse,
    ArtifactPathRequest,
    ArtifactResponse,
    ArtifactThreadResponse,
    AudienceRequest,
    ArtifactVersionResponse,
    AudienceTeam,
    BindRequest,
    CHART_ID_CHARS,
    ChartRecordsResponse,
    DefaultDestination,
    DestinationBotResponse,
    DestinationsResponse,
    DestinationThreadsResponse,
    DriftResponse,
    DrivePlace,
    KeepUpdatedRequest,
    KeptRequest,
    LeftOutRequest,
    PickableThreadResponse,
    PublishRequest,
    PublishResponse,
    ShareCapResponse,
    ShareFileEntryResponse,
    StatusRequest,
    StatusResponse,
)
from src.server.services.workspace_files import owner_work_dir
from src.server.database import artifacts as artifacts_db
from src.server.database.artifacts import Artifact, RecordKind, Shown
from src.server.database.conversation import thread_reach
from src.server.app.drive_http import http_error
from src.server.database.drive.reads import live_file
from src.server.database.drive.records import Space
from src.server.database.home_workspace import get_home_workspace_id
from src.server.database.share_codes import share_path
from src.server.models.bot import stored_look
from src.server.models.chart_layer import normalize_chart_id, normalize_chart_symbol
from src.server.services.drive import service as drive
from src.server.services.artifacts import drive_links, snapshot
from src.server.services.artifacts.events import publish_artifact_change
from src.server.services.artifacts.grants import (
    grant_prefix,
    mint_artifact_grant,
    mint_artifact_member_grant,
)
from src.server.services.features import user_feature_enabled
from src.server.services.file_grants import seconds_left
from src.server.services import activity
from src.server.services.activity import Action
from src.server.services.share_audience import (
    ORGANIZATION,
    PUBLIC,
    TEAM,
    link_audience,
    offered,
    refuse_public_link_of,
    require_members_audience,
    require_team_audience,
    shown_audience,
    teams_offered,
)
from src.server.services.preview_base import artifact_base
from src.server.services.served_paths import may_be_artifact
from src.server.services.workspace_file_containment import contained_relative_path
from src.server.services.account import AccountSuspended
from src.server.services.shared_workspaces.access import Access, NoAccess, workspace_access
from src.server.services.shared_workspaces.share_out import refuse_link_change
from src.server.services.workspace_files import (
    previous_dir_names_of,
    reached_workspace_on_computer,
)
from src.server.utils.api import CurrentUserId
from src.server.utils.pg_sanitize import normalize_uuid

router = APIRouter()

#: As many as a version may hold, the longest list an owner unticks from.
_MAX_LEFT_OUT = snapshot.MAX_VERSION_FILES
workspace_router = APIRouter(prefix="/api/v1/workspaces", tags=["Artifacts"])


# --- helpers -----------------------------------------------------------------


def not_found(what: str = "Artifact") -> HTTPException:
    return HTTPException(status_code=404, detail=f"{what} not found")


def conflict(code: str, **extra: Any) -> HTTPException:
    return HTTPException(status_code=409, detail={"code": code, **extra})


def path_id(value: str, what: str = "Artifact") -> str:
    """An id from the path, or the 404 a missing row gets."""
    normalized = normalize_uuid(value)
    if normalized is None:
        raise not_found(what)
    return normalized


@contextmanager
def db_errors() -> Iterator[None]:
    """The database's refusals as every owner route answers them."""
    try:
        yield
    except artifacts_db.ArtifactNotFound:
        raise not_found() from None
    except artifacts_db.CommentNotFound:
        raise not_found("Comment") from None
    except artifacts_db.DestinationUnavailable:
        raise conflict("destination_unavailable") from None
    except artifacts_db.SharingChanged:
        raise conflict("sharing_changed") from None
    except artifacts_db.VersionMoved:
        raise conflict("version_moved") from None
    except artifacts_db.CommentConflict as e:
        raise conflict(e.code, message=e.message) from None


@contextmanager
def _snapshot_errors() -> Iterator[None]:
    try:
        yield
    except snapshot.SnapshotRefused as e:
        if e.code == "file_missing":
            raise HTTPException(
                status_code=404, detail={"code": "file_missing"}
            ) from None
        if e.code == "files_changed":
            raise conflict(
                "files_changed", files=[entry.as_dict() for entry in e.files or ()]
            ) from None
        if e.code == "needs_computer":
            raise conflict("needs_computer") from None
        raise HTTPException(
            status_code=422, detail={"code": e.code, "limit": e.limit}
        ) from None
    except snapshot.SnapshotUnavailable:
        raise HTTPException(
            status_code=503,
            detail="The file cannot be read right now. Try again shortly.",
        ) from None


async def reached_link(
    artifact_id: str, caller: str
) -> tuple[Artifact, Access, Space | None]:
    """``reached_file`` for a route that shares, publishes or versions, which
    a Drive file's link takes too: with it the space the file is in, whose
    rows the link is (``Space.bytes_owner``)."""
    try:
        found = await drive_links.reached(path_id(artifact_id), caller)
    except drive.DriveError as e:
        raise http_error(e) from None
    if found is None:
        return *await reached_file(artifact_id, caller), None
    artifact, space = found
    return artifact, Access(space.bytes_owner), space


async def reached_file(artifact_id: str, caller: str) -> tuple[Artifact, Access]:
    """``reached`` for a route only a workspace file takes (keeping, a grant
    to its versions): a chart's id is not found there."""
    artifact, access = await reached(artifact_id, caller)
    if artifact.kind != "file":
        raise not_found()
    return artifact, access


async def reached(artifact_id: str, caller: str) -> tuple[Artifact, Access]:
    """The record, a file's or a chart's, and the caller's access to its
    workspace: its owner's, or a shared workspace member's. Anyone else's, or
    a deleted workspace's, is not found, as every owner route answers."""
    artifact_id = path_id(artifact_id)
    artifact = await artifacts_db.get_artifact(artifact_id, user_id=caller)
    if artifact is not None:
        if artifact.kind == "drive" and not await drive.enabled(caller):
            raise not_found()
        return artifact, Access(caller)
    from src.server.services.membership import teams_door_open

    # Only a shared workspace's records are reached by anyone but their
    # owner, and with the door shut there are none.
    if not teams_door_open():
        raise not_found()
    workspace_id = await artifacts_db.artifact_workspace_id(artifact_id)
    if workspace_id is None:
        raise not_found()
    from src.server.database.workspace import get_workspace

    try:
        access = await workspace_access(await get_workspace(workspace_id), caller)
    except (NoAccess, AccountSuspended):
        raise not_found() from None
    artifact = await artifacts_db.get_artifact(artifact_id, user_id=access.owner_id)
    # A Drive file's record is in its owner's Home, which no one else
    # reaches; refused here as well, should a Home ever be.
    if artifact is None or artifact.kind == "drive":
        raise not_found()
    return artifact, access


async def link_response(artifact: Artifact, space: Space, viewer: str) -> ArtifactResponse:
    return await _response(artifact, space.bytes_owner, viewer, space)


async def _response(
    artifact: Artifact, user_id: str, viewer: str, space: Space | None = None
) -> ArtifactResponse:
    """``user_id`` is the record's owner: the holder's for a shared
    workspace, whose comments and links they are, and ``space``'s for a Drive
    link, which has no comments. A thread it is bound to that ``viewer`` does
    not reach is left out, as is everything of it."""
    counts = (
        await artifacts_db.comment_counts(artifact.artifact_id, user_id=user_id)
        if space is None
        else artifacts_db.CommentCounts(0, 0, 0)
    )
    teams = await teams_offered(user_id, viewer) if artifact.kind in ("file", "drive_link") else []
    bound = artifact.bound_thread_id
    if bound and viewer != user_id and await thread_reach.hidden([bound], viewer):
        bound = None
    return ArtifactResponse(
        artifact_id=artifact.artifact_id,
        kind=artifact.kind,
        code=artifact.code,
        url=share_path(artifact.code),
        workspace_id=artifact.workspace_id,
        path=artifact.path,
        name=artifact.name,
        shared=artifact.shared,
        shared_at=artifact.shared_at,
        revision=artifact.revision,
        keep_updated=artifact.keep_updated,
        kept=artifact.kept,
        latest_seq=artifact.latest_seq,
        shared_seq=artifact.shared_seq,
        bound_thread_id=bound,
        open_comments=counts.open,
        unread=counts.unread,
        comment_count=counts.total,
        created_at=artifact.created_at,
        legacy_refused=artifact.legacy_refused,
        audience=shown_audience(artifact.audience, artifact.audience_team_id),
        team_id=artifact.audience_team_id,
        team_name=next((t.name for t in teams if t.id == artifact.audience_team_id), None),
        audiences=await offered(user_id, link_audience(artifact.audience)),
        teams=[AudienceTeam(id=t.id, name=t.name) for t in teams],
        drive=DrivePlace(
            space_id=space.space_id, space=space.folder, entry_id=artifact.entry_id or ""
        )
        if space
        else None,
    )


async def _changed(
    user_id: str, artifact: Artifact, viewer: str, space: Space | None = None
) -> ArtifactResponse:
    await publish_artifact_change(user_id, artifact)
    return await _response(artifact, user_id, viewer, space)


def artifact_path(workspace: dict[str, Any], path: str) -> tuple[str, str]:
    """The workspace's id and ``path`` as the canonical path of a file that
    may have a record, or 400. Any spelling the file routes accept."""
    relative = contained_relative_path(
        path, owner_work_dir(workspace), previous_dir_names_of(workspace)
    )
    if relative is None or not may_be_artifact(relative):
        raise HTTPException(status_code=400, detail="This file cannot be an artifact")
    return str(workspace["workspace_id"]), relative


async def _reached_workspace(
    workspace_id: str, user_id: str, *, on_computer: bool
) -> dict[str, Any]:
    """The workspace row, its owner's or a shared workspace's member's.
    Another user's workspace, or a deleted one, is not found, as every owner
    route answers. Only a file's routes need it on a computer: a chart is no
    file."""
    from src.server.database.workspace import get_workspace

    try:
        if on_computer:
            workspace, _ = await reached_workspace_on_computer(workspace_id, user_id)
        else:
            workspace = await get_workspace(workspace_id)
            await workspace_access(workspace, user_id)
    except HTTPException as e:
        if e.status_code == 403:
            raise not_found("Workspace") from None
        raise
    if workspace.get("status") == "deleted":
        raise not_found("Workspace")
    return workspace


async def _drive_record_key(
    workspace_id: str, entry_ref: str, user_id: str
) -> tuple[str, RecordKind, str, str]:
    """A Drive file's record key: only on the caller's own Home, for a live
    file of their personal space, with the Drive on for them (``drive.open``);
    anything else is not found."""
    home_id = get_home_workspace_id(user_id)
    if normalize_uuid(workspace_id) != home_id:
        raise not_found()
    try:
        space = await drive.open(user_id, "personal")
        entry = await live_file(space.space_id, entry_ref)
    except drive.DriveError as e:
        if e.code in ("not_found", "is_folder"):
            raise not_found() from None
        raise
    return home_id, "drive", entry.entry_id, user_id


async def _ensure_home(user_id: str) -> None:
    """Home's row, which a Drive file's record hangs off, made if the user
    has none yet; one that cannot be made leaves the record not found."""
    from src.server.database.workspace import (
        HomeWorkspaceTaken,
        get_or_create_home_workspace,
    )

    try:
        await get_or_create_home_workspace(user_id)
    except HomeWorkspaceTaken:
        raise not_found() from None


async def _record_key(
    workspace_id: str,
    place: ArtifactPathRequest,
    user_id: str,
) -> tuple[str, RecordKind, str, str]:
    """The workspace's id, the record's kind and key (a file's canonical path,
    a chart's one spelling, or a Drive file's entry id), and whose rows its
    records are, in a workspace the caller reaches. Another user's workspace,
    or a deleted one, is not found, as every owner route answers. A chart is
    no file, so its workspace need not be on a computer, nor need Home for a
    Drive file."""
    if place.drive is not None:
        return await _drive_record_key(workspace_id, place.drive, user_id)
    chart_id = None
    if place.chart is not None:
        chart_id = normalize_chart_id(place.chart)
        if chart_id is None:
            raise HTTPException(
                status_code=400, detail="A chart is named SYMBOL:timeframe"
            )
    workspace = await _reached_workspace(
        workspace_id, user_id, on_computer=chart_id is None
    )
    owner_id = str(workspace["user_id"])
    if chart_id is not None:
        return str(workspace["workspace_id"]), "chart", chart_id, owner_id
    ws_id, relative = artifact_path(workspace, place.path)
    return ws_id, "file", relative, owner_id


# --- records -----------------------------------------------------------------


@workspace_router.get(
    "/{workspace_id}/artifacts", response_model=ArtifactLookupResponse
)
async def find_artifact(
    workspace_id: str,
    place: Annotated[ArtifactPathRequest, Query()],
    x_user_id: CurrentUserId,
) -> ArtifactLookupResponse:
    """The file's, chart's or Drive file's record, or null for one never
    recorded. Never makes one."""
    ws_id, kind, key, owner_id = await _record_key(workspace_id, place, x_user_id)
    artifact = await artifacts_db.find_record(ws_id, kind, key)
    return ArtifactLookupResponse(
        artifact=await _response(artifact, owner_id, x_user_id) if artifact else None
    )


@workspace_router.get(
    "/{workspace_id}/artifacts/charts", response_model=ChartRecordsResponse
)
async def find_chart_records(
    workspace_id: str,
    x_user_id: CurrentUserId,
    symbol: str = Query(
        ..., min_length=1, max_length=CHART_ID_CHARS, description="A chart's symbol."
    ),
) -> ChartRecordsResponse:
    """Every chart record the workspace holds for the symbol, one per
    timeframe it has one for, by chart id. Never makes one."""
    normalized = normalize_chart_symbol(symbol)
    if normalized is None:
        raise HTTPException(status_code=400, detail="Not a chart's symbol")
    workspace = await _reached_workspace(workspace_id, x_user_id, on_computer=False)
    owner_id = str(workspace["user_id"])
    records = await artifacts_db.list_chart_records(
        str(workspace["workspace_id"]), normalized
    )
    return ChartRecordsResponse(
        charts=await asyncio.gather(
            *(_response(record, owner_id, x_user_id) for record in records)
        )
    )


@workspace_router.post("/{workspace_id}/artifacts", response_model=ArtifactResponse)
async def ensure_artifact(
    workspace_id: str, body: ArtifactPathRequest, x_user_id: CurrentUserId
) -> ArtifactResponse:
    """The file's, chart's or Drive file's record, made private if new."""
    ws_id, kind, key, owner_id = await _record_key(workspace_id, body, x_user_id)
    if kind == "drive":
        await _ensure_home(owner_id)
    with db_errors():
        artifact = await artifacts_db.ensure_record(ws_id, kind, key)
    return await _response(artifact, owner_id, x_user_id)


@router.get("/{artifact_id}", response_model=ArtifactResponse)
async def get_artifact(artifact_id: str, x_user_id: CurrentUserId) -> ArtifactResponse:
    artifact, access = await reached(artifact_id, x_user_id)
    return await _response(artifact, access.owner_id, x_user_id)


@router.patch("/{artifact_id}", response_model=ArtifactResponse)
async def update_artifact(
    artifact_id: str, body: KeepUpdatedRequest, x_user_id: CurrentUserId
) -> ArtifactResponse:
    current, access, space = await reached_link(artifact_id, x_user_id)
    if current.shared:
        # Each later version a kept-updated link cuts reaches its visitors.
        await refuse_link_change(access)
    with db_errors():
        artifact = await artifacts_db.set_keep_updated(
            user_id=access.owner_id,
            artifact_id=path_id(artifact_id),
            keep_updated=body.keep_updated,
            shown=body.shown.as_record() if body.shown and body.keep_updated else None,
        )
    if space is not None and body.keep_updated:
        # What changed while it was off goes out now, as a workspace file's
        # does at its next turn's end, which a Drive file may never have.
        drive_links.follow_change(space)
    return await _changed(access.owner_id, artifact, x_user_id, space)


@router.put("/{artifact_id}/kept", response_model=ArtifactResponse)
async def set_artifact_kept(
    artifact_id: str, body: KeptRequest, x_user_id: CurrentUserId
) -> ArtifactResponse:
    """Keep the file for the owner without sharing it, which is how a page
    becomes their dashboard: the server holds a version of it and the files it
    reads, so it opens while its computer is off, and the end of each turn in
    its workspace cuts another when they changed. The first version is cut
    now, from the files as they are (a stopped computer is started); the same
    409s and 503s as a publish's read. A shared file's visitors stay on their
    version (``shared_seq``). Stopping keeps the versions cut so far. A keep
    refused leaves the record as it was.
    """
    artifact, access = await reached_file(artifact_id, x_user_id)
    with db_errors(), _snapshot_errors():
        if body.kept:
            artifact = await snapshot.keep(
                artifact,
                user_id=access.owner_id,
                loaded=tuple(body.loaded),
                earlier=tuple(body.earlier),
                actor=x_user_id,
            )
        else:
            artifact = await artifacts_db.stop_keeping(
                user_id=access.owner_id, artifact_id=artifact.artifact_id
            )
    return await _changed(access.owner_id, artifact, x_user_id)


@router.post("/{artifact_id}/left-out", response_model=ArtifactResponse)
async def set_file_left_out(
    artifact_id: str, body: LeftOutRequest, x_user_id: CurrentUserId
) -> ArtifactResponse:
    """Take a file the page does not need to draw off what a publish carries, or
    put it back. A file the page loads goes along regardless, so naming one here
    changes nothing."""
    artifact, access, space = await reached_link(artifact_id, x_user_id)
    with db_errors():
        artifact = await artifacts_db.set_left_out(
            artifact,
            user_id=access.owner_id,
            path=body.path,
            left_out=body.left_out,
            cap=_MAX_LEFT_OUT,
        )
    if body.left_out and body.path not in artifact.left_out_files:
        raise HTTPException(status_code=422, detail="too_many_left_out")
    return await _changed(access.owner_id, artifact, x_user_id, space)


# --- where comments go -------------------------------------------------------


@router.put("/{artifact_id}/binding", response_model=ArtifactResponse)
async def bind_artifact(
    artifact_id: str, body: BindRequest, x_user_id: CurrentUserId
) -> ArtifactResponse:
    """Send the record's comments to a thread until unbound: one in its
    workspace, or for a file a Chief of Staff thread."""
    _, access = await reached(artifact_id, x_user_id)
    with db_errors():
        artifact = await artifacts_db.bind(
            user_id=access.owner_id,
            artifact_id=path_id(artifact_id),
            thread_id=body.thread_id,
            caller=x_user_id,
        )
    return await _changed(access.owner_id, artifact, x_user_id)


@router.delete("/{artifact_id}/binding", response_model=ArtifactResponse)
async def unbind_artifact(
    artifact_id: str, x_user_id: CurrentUserId
) -> ArtifactResponse:
    _, access = await reached(artifact_id, x_user_id)
    with db_errors():
        artifact = await artifacts_db.unbind(
            user_id=access.owner_id, artifact_id=path_id(artifact_id)
        )
    return await _changed(access.owner_id, artifact, x_user_id)


def _thread(
    thread: artifacts_db.DestinationThread | None,
) -> ArtifactThreadResponse | None:
    return ArtifactThreadResponse.model_validate(thread) if thread else None


@router.get("/{artifact_id}/destinations", response_model=DestinationsResponse)
async def get_destinations(
    artifact_id: str,
    x_user_id: CurrentUserId,
    beside: str | None = Query(None, description="The thread beside the panel."),
) -> DestinationsResponse:
    """The thread a comment goes to unless the owner picks another, and the
    candidates the composer's menu offers."""
    _, access = await reached(artifact_id, x_user_id)
    with db_errors():
        found = await artifacts_db.destinations(
            user_id=access.owner_id,
            artifact_id=path_id(artifact_id),
            beside_thread_id=normalize_uuid(beside) if beside else None,
            caller=x_user_id,
            with_bots=await user_feature_enabled(x_user_id, "bots"),
        )

    def goes_to(
        pick: tuple[artifacts_db.DestinationThread | None, artifacts_db.DestinationRule],
    ) -> DefaultDestination:
        thread, rule = pick
        return DefaultDestination(
            rule=rule, thread=_thread(thread), workspace_id=found.artifact.workspace_id
        )

    return DestinationsResponse(
        default=goes_to(found.default),
        automatic=goes_to(found.automatic),
        bound=_thread(found.bound),
        beside=_thread(found.beside),
        creator=_thread(found.creator),
        worked=_thread(found.worked),
        bots=[
            DestinationBotResponse(
                bot_id=bot.bot_id,
                name=bot.name,
                handle=bot.handle,
                avatar=stored_look(bot.settings),
                thread_id=bot.thread.thread_id,
                made=bot.made,
            )
            for bot in found.bots
        ],
        home_workspace_id=(
            get_home_workspace_id(access.owner_id)
            if found.artifact.kind in artifacts_db.HOME_KINDS and not access.is_shared
            else None
        ),
    )


@router.get(
    "/{artifact_id}/destination-threads", response_model=DestinationThreadsResponse
)
async def get_destination_threads(
    artifact_id: str,
    x_user_id: CurrentUserId,
    q: str | None = Query(None, max_length=200, description="Part of a title."),
    thread: str | None = Query(
        None, max_length=64, description="Only this thread, if it may take them."
    ),
    limit: int = Query(20, ge=1, le=50),
) -> DestinationThreadsResponse:
    """The threads a comment on the record may be sent to that the caller
    may see, most recently active first: what "Another chat" searches. With
    ``thread``, that one alone or none: whether a chat picked earlier (a kept
    draft's) still takes them."""
    artifact, access = await reached(artifact_id, x_user_id)
    only = None
    if thread is not None:
        only = normalize_uuid(thread)
        if only is None:
            return DestinationThreadsResponse(threads=[])
    found = await artifacts_db.destination_threads(
        user_id=access.owner_id,
        artifact_id=artifact.artifact_id,
        caller=x_user_id,
        query=(q or "").strip() or None,
        limit=limit,
        thread_id=only,
    )
    return DestinationThreadsResponse(
        threads=[PickableThreadResponse.model_validate(t) for t in found]
    )


# --- publish and versions ----------------------------------------------------


@router.post("/{artifact_id}/status", response_model=StatusResponse)
async def get_status(
    artifact_id: str, body: StatusRequest, x_user_id: CurrentUserId
) -> StatusResponse:
    """The live file against the shared version (the latest when not shared),
    and the files a publish now would carry, what the live page reported
    loading among them. Reads the
    computer, or the stored copy when it is stopped, which holds no library
    folder: a page loading from one is a 409 ``needs_computer``. Past a cap,
    the files listed before the walk stopped, with ``over_cap``, so the owner
    can leave out what puts it over; a publish is still refused. A POST
    because the report can outgrow a URL."""
    return await _status(
        artifact_id, x_user_id, tuple(body.loaded), tuple(body.earlier)
    )


# A tab still on the build before the POST reads status this way until it reloads.
@router.get("/{artifact_id}/status", response_model=StatusResponse)
async def get_status_unreported(
    artifact_id: str, x_user_id: CurrentUserId
) -> StatusResponse:
    return await _status(artifact_id, x_user_id, (), ())


async def _status(
    artifact_id: str, user_id: str, loaded: tuple[str, ...], earlier: tuple[str, ...]
) -> StatusResponse:
    artifact, access, space = await reached_link(artifact_id, user_id)
    with _snapshot_errors():
        found = await snapshot.status(
            artifact,
            user_id=access.owner_id,
            loaded=loaded,
            earlier=earlier,
            actor=user_id,
        )
    over, sealed = found.over_cap, found.snapshot
    entries = over.entries if over else sealed.entries
    left_out = over.left_out if over else sealed.left_out
    root_refs = [] if over else sealed.root_refs
    # Only a path warning or a cap offers a repair. Ordinary status reads
    # need no lookup of other links in the workspace.
    overlap = False
    if (over or root_refs) and space is None:
        overlap = await artifacts_db.shared_on_other_auto_link(
            artifact, [entry.path for entry in entries]
        )
    return StatusResponse(
        latest_seq=found.latest_seq,
        live_sha256=None if over else sealed.entry_sha256,
        page_sha256=None if over else sealed.page_sha256,
        files=[ShareFileEntryResponse.model_validate(e) for e in entries],
        left_out=[ShareFileEntryResponse.model_validate(e) for e in left_out],
        total_size=sum(e.size or 0 for e in entries),
        changed=found.changed,
        drift=DriftResponse.model_validate(found.drift) if found.drift else None,
        over_cap=ShareCapResponse(code=over.code, limit=over.limit) if over else None,
        root_refs=root_refs,
        shared_on_other_auto_link=overlap,
    )


@router.post("/{artifact_id}/publish", response_model=PublishResponse)
async def publish_artifact(
    artifact_id: str, body: PublishRequest, x_user_id: CurrentUserId
) -> PublishResponse:
    """Share the file and cut a version from the list the owner reviewed.

    The list is found again and must match, never widening on its own (409
    ``files_changed`` with the list as it is now, as for a file left out or
    put back during the read). A file equal to its latest version cuts nothing
    and is shared at that version. A version cut during the read is a 409
    ``version_moved``: publishing again reads the file anew. A stopped
    computer's page that loads from a library folder is a 409
    ``needs_computer``, as for status. A link that no longer stands as it was
    ``shown`` (another member of a shared Drive or workspace opened it to
    others, or stopped it) is a 409 ``sharing_changed``.
    """
    artifact, access, space = await reached_link(artifact_id, x_user_id)
    owner_id = access.owner_id
    await refuse_link_change(access)
    if body.shown is not None:
        with db_errors():
            body.shown.as_record().check(artifact)
    if link_audience(artifact.audience) == ORGANIZATION:
        await require_members_audience(owner_id)
    elif access.is_shared:
        # A shared workspace's link opens to members only, so its first
        # publish takes that audience rather than being refused the default.
        await require_members_audience(owner_id)
        with db_errors():
            artifact = await artifacts_db.set_audience(
                user_id=owner_id,
                artifact_id=artifact.artifact_id,
                audience=ORGANIZATION,
                shown=Shown.of(artifact),
            )
    else:
        await refuse_public_link_of(owner_id)
    with db_errors(), _snapshot_errors():
        result = await snapshot.publish(
            artifact,
            user_id=owner_id,
            actor=x_user_id,
            reviewed=body.files,
            label=body.label,
            keep_updated=body.keep_updated,
            loaded=tuple(body.loaded),
            earlier=tuple(body.earlier),
            reviewed_page=body.page_sha256,
        )
    if space is not None and result.artifact.keep_updated:
        # A save during the read may have run its pass before this was shared.
        drive_links.follow_change(space)
    version = await artifacts_db.get_version(artifact.artifact_id, result.seq)
    if version is None:
        raise not_found()
    return PublishResponse(
        artifact=await _response(result.artifact, owner_id, x_user_id, space),
        version=ArtifactVersionResponse.model_validate(version),
        cut=result.cut,
    )


@router.put("/{artifact_id}/audience", response_model=ArtifactResponse)
async def set_audience(
    artifact_id: str, body: AudienceRequest, x_user_id: CurrentUserId
) -> ArtifactResponse:
    """Who the link opens to. Members of the owner's organization only, which
    the owner must be an active member of to choose, members of one team of it
    the caller is in, or anyone, which on a shared link is turning on a public
    link (``public_links``). Holds on every visitor's next request; a member's
    grant opens nothing once the link opens to anyone, and an anonymous one
    nothing once it opens to members. A link that no longer stands as it was
    ``shown`` is a 409 ``sharing_changed``, as for a publish."""
    artifact, access, space = await reached_link(artifact_id, x_user_id)
    owner_id = access.owner_id
    await refuse_link_change(access)
    shown = body.shown.as_record() if body.shown else None
    if body.stored == (artifact.audience, artifact.audience_team_id) and shown in (
        None,
        Shown.of(artifact),
    ):
        return await _response(artifact, owner_id, x_user_id, space)
    if body.audience == PUBLIC:
        # A shared space's never opens to anyone, shared yet or not.
        if artifact.shared or space is not None:
            await refuse_public_link_of(owner_id)
    else:
        await require_members_audience(owner_id)
        if body.audience == TEAM:
            await require_team_audience(owner_id, x_user_id, body.team_id or "")
    with db_errors():
        artifact = await artifacts_db.set_audience(
            user_id=owner_id,
            artifact_id=artifact.artifact_id,
            audience=body.stored[0],
            team_id=body.team_id,
            shown=shown,
        )
    activity.record(
        x_user_id,
        Action.FILE_AUDIENCE_CHANGED,
        resource=("artifact", artifact.artifact_id),
        workspace_id=artifact.workspace_id,
        detail={
            "path": artifact.path,
            "audience": body.audience,
            "shared": artifact.shared,
            **({"team_id": body.team_id} if body.team_id else {}),
            **({"drive_space": space.space_id} if space else {}),
        },
    )
    return await _changed(owner_id, artifact, x_user_id, space)


@router.post("/{artifact_id}/unshare", response_model=ArtifactResponse)
async def unshare_artifact(
    artifact_id: str, x_user_id: CurrentUserId
) -> ArtifactResponse:
    """Stop sharing; the versions stay, and publishing again resumes at the
    same link."""
    _, access, space = await reached_link(artifact_id, x_user_id)
    await refuse_link_change(access)
    with db_errors():
        artifact = await artifacts_db.unshare(
            user_id=access.owner_id, artifact_id=path_id(artifact_id)
        )
    snapshot.record_unshared(x_user_id, artifact)
    return await _changed(access.owner_id, artifact, x_user_id, space)


@router.get("/{artifact_id}/versions")
async def list_versions(
    artifact_id: str, x_user_id: CurrentUserId
) -> dict[str, list[ArtifactVersionResponse]]:
    artifact, _, _ = await reached_link(artifact_id, x_user_id)
    versions = await artifacts_db.list_versions(artifact.artifact_id)
    return {"versions": [ArtifactVersionResponse.model_validate(v) for v in versions]}


@router.post("/{artifact_id}/grant", response_model=ArtifactGrantResponse)
async def mint_grant(
    artifact_id: str, x_user_id: CurrentUserId
) -> ArtifactGrantResponse:
    """Where the owner's viewer frames a published version from, read only;
    see ``services/artifacts/grants``. A shared workspace's member gets a
    grant bound to them, which ends when they stop reaching the workspace."""
    artifact, access = await reached_file(artifact_id, x_user_id)
    if access.is_shared:
        grant = await mint_artifact_member_grant(artifact.artifact_id, x_user_id)
    else:
        grant = await mint_artifact_grant(artifact.artifact_id)
    base = artifact_base()
    return ArtifactGrantResponse(
        base=base.artifact_url(grant.artifact_id, grant.token)
        if base
        else grant_prefix(grant),
        expires_in=seconds_left(grant.expires_at),
        isolated=base is not None,
    )
