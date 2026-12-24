"""The Mac File Provider's complete HTTP surface. Only the lease endpoint
uses the desktop login. File requests cannot act on behalf of a command.
"""

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response
from fastapi.responses import StreamingResponse

from harness.core.sandbox.livefs_runtime.protocol import (
    CALL_HEADER,
    MAX_FILE_BYTES,
    PREFIX,
    etag,
)
from src.server import runtime
from src.server.app import computers
from src.server.app.drive_http import Errors, etag_of, receive
from src.server.auth import computer_token_core as core
from src.server.database.shared_workspaces import is_holder
from src.server.services.drive import service as drive
from src.server.services.finder import leases
from src.server.services.finder.tree import FinderTree, workspace_folders
from src.server.services.livefs.routes import LivefsError
from src.server.services.livefs.tokens import LivefsIdentity
from src.server.services.ssh_computer_info import host_key_fingerprint
from src.server.services.ssh_computers import is_mac_under_remote_control
from src.server.services.ssh_tunnel_reach import tunnel_of
from src.server.utils.api import CurrentUserId, admit_caller
from src.server.utils.uploads import read_body

router = APIRouter(tags=["Finder"])
files = APIRouter(prefix=f"{PREFIX}/finder")
LEASE = "/api/v1/computers/{computer_id}/ssh/finder"


async def require_finder(user: str) -> None:
    with Errors("check Finder access"):
        if not await leases.allowed(user):
            raise HTTPException(403, "Finder sync is disabled")


@router.delete(LEASE)
@router.post(LEASE)
async def finder_session(
    computer_id: str,
    fingerprint: str,
    request: Request,
    response: Response,
    x_user_id: CurrentUserId,
) -> dict[str, Any]:
    try:
        computer = await computers.owned_computer(computer_id, x_user_id)
    except HTTPException as exc:
        if exc.status_code == 404:
            # A worker without Finder also answers 404. Only a confirmed
            # removal should retire the local domain during a rollout.
            raise HTTPException(410, "This computer no longer exists.") from None
        raise
    if request.method == "DELETE":
        try:
            await leases.revoke(computer_id)
        except core.RevocationPending:
            raise HTTPException(503, "Finder access revocation is still pending.") from None
        return {"disconnected": True}
    if (
        is_holder(x_user_id)
        or not is_mac_under_remote_control(computer)
        or not tunnel_of(computer)
        or not fingerprint
        or host_key_fingerprint(computer["provider_config"].get("host_key") or "")
        != fingerprint
    ):
        raise HTTPException(409, "Reconnect this Mac before enabling Finder.")
    await require_finder(x_user_id)
    lease = await leases.mint(computer_id, x_user_id)
    if lease is None:
        raise HTTPException(503, "This Mac is stopped or unavailable.")
    response.headers["Cache-Control"] = "no-store"
    return {"token": lease.token, "expires": int(lease.expires_at.timestamp())}


async def caller(request: Request, authorization: str = Header("")) -> LivefsIdentity:
    try:
        who = await leases.authenticate(authorization)
    except core.Refused:
        raise HTTPException(401, "Invalid or expired Finder lease") from None
    except core.Throttled as exc:
        raise HTTPException(
            429, "Too many requests", headers={"Retry-After": str(exc.retry_after)}
        ) from None
    await admit_caller(request, who.user_id)
    await require_finder(who.user_id)
    if request.headers.get(CALL_HEADER):
        raise HTTPException(403, "Finder does not accept command identities")
    return who


Caller = Annotated[LivefsIdentity, Depends(caller)]


@files.get("/workspaces")
async def workspaces(who: Caller):
    return {"entries": await workspace_folders(who)}


@files.get("/list")
async def list_dir(who: Caller, path: str = ""):
    try:
        listing = await FinderTree(who, runtime.store).list(path)
    except LivefsError as exc:
        raise HTTPException(exc.status, exc.message) from None
    return {
        "entries": listing.entries,
        "writable": listing.writable,
    }


@files.get("/read")
async def read_file(who: Caller, path: str):
    try:
        content, version, _ = await FinderTree(who, runtime.store).read(path)
    except LivefsError as exc:
        raise HTTPException(exc.status, exc.message) from None
    return Response(
        content.encode(),
        media_type="application/octet-stream",
        headers={"ETag": etag(version), "Cache-Control": "no-store, no-transform"},
    )


@files.put("/write")
async def write_file(who: Caller, request: Request, path: str):
    try:
        saved = await FinderTree(who, runtime.store).write(
            path,
            await read_body(request, MAX_FILE_BYTES),
            if_match=request.headers.get("if-match"),
            if_none_match=request.headers.get("if-none-match"),
        )
    except LivefsError as exc:
        raise HTTPException(exc.status, exc.message) from None
    if saved.removed:
        return {"removed": True}
    return {
        "version": saved.version,
        "size": saved.size,
        "as_sent": saved.as_sent,
        "content_hash": saved.content_hash,
    }


def wire(entry: drive.Entry):
    return {
        "id": entry.entry_id,
        "path": entry.path,
        "kind": entry.kind,
        "size": entry.size or 0,
        "sha256": entry.sha256 if entry.kind == "file" else None,
    }


@files.get("/drive/spaces")
async def spaces(who: Caller):
    with Errors("list Drive spaces"):
        limits: dict[bool, int] = {}
        rows = []
        try:
            accessible = await drive.open_spaces(who.user_id, "all")
        except drive.DriveError as exc:
            if exc.code != "not_found":
                raise
            return {"spaces": []}
        for space in accessible:
            personal = space.kind == "personal"
            if personal not in limits:
                limits[personal] = (await drive.limits(space)).max_request_bytes
            rows.append(
                {
                    "ref": "personal" if personal else space.space_id,
                    "name": space.folder,
                    "read_only": not space.writable,
                    "max_bytes": limits[personal],
                }
            )
        return {"spaces": rows}


async def open_space(who: Caller, request: Request, space: str) -> drive.Space:
    # Never follow a reused team name into another space.
    try:
        stable = space == "personal" or str(UUID(space)) == space
    except ValueError:
        stable = False
    if not stable or len(request.query_params.getlist("space")) != 1:
        raise HTTPException(403, "Expected one stable Drive space")
    with Errors("open Drive space"):
        return await drive.open(who.user_id, space)


Space = Annotated[drive.Space, Depends(open_space)]


def require_parent(nested: bool, parent_id: str | None) -> None:
    if nested:
        if not parent_id:
            raise HTTPException(428, "A nested Drive path requires its parent folder ID")
    elif parent_id is not None:
        raise HTTPException(400, "The Drive root has no folder ID")


@files.get("/drive/children")
async def children(space: Space, path: str = "", parent_id: str | None = None):
    with Errors("list Drive folder"):
        require_parent(bool(drive.normalize(path, root=True)), parent_id)
        entries = await drive.list_dir(space, path, expected_parent_id=parent_id)
        return {
            "entries": [wire(e) for e in entries],
            "writable": space.writable,
            "max_bytes": (await drive.limits(space)).max_request_bytes,
        }


@files.get("/drive/locations")
async def locations(space: Space, ids: str, response: Response):
    entry_ids = ids.split(",")
    if len(entry_ids) > 64:
        raise HTTPException(400, "Expected at most 64 Drive entry IDs")
    response.headers["Cache-Control"] = "no-store"
    with Errors("locate Drive entries"):
        return {"paths": await drive.live_paths(space, entry_ids)}


@files.get("/drive/content")
async def content(space: Space, sha256: str):
    with Errors("read Drive file"):
        found = await drive.content_by_sha(space, sha256)
        return StreamingResponse(
            drive.stream(found, 0, found.size),
            media_type="application/octet-stream",
            headers={
                "ETag": etag(found.sha256),
                "Content-Length": str(found.size),
                "Cache-Control": "no-store, no-transform",
            },
        )


@files.post("/drive/mkdir")
async def mkdir(space: Space, path: str, parent_id: str | None = None):
    with Errors("create Drive folder"):
        drive.refuse_read_only(space)
        require_parent("/" in drive.normalize(path), parent_id)
        return {"entry": wire(await drive.mkdir(space, path, expected_parent_id=parent_id))}


@files.put("/drive/write")
async def write(
    who: Caller,
    space: Space,
    request: Request,
    path: str,
    entry_id: str | None = None,
    parent_id: str | None = None,
):
    with Errors("save Drive file"):
        drive.refuse_read_only(space)
        match = etag_of(request.headers.get("if-match"))
        create = request.headers.get("if-none-match") == "*"
        if create:
            if entry_id is not None or match is not None:
                raise HTTPException(400, "Conflicting create and edit conditions")
            require_parent("/" in drive.normalize(path), parent_id)
        elif not entry_id or not match or match == "*":
            raise HTTPException(428, "Editing requires an entry ID and content version")
        bounds = await drive.limits(space)
        actor = drive.Actor(
            kind="person", user_id=who.user_id, via="mount", computer_id=who.computer_id
        )
        async with receive(request, bounds) as data:
            saved = await drive.write(
                space,
                path,
                data,
                actor=actor,
                expected_entry_id=entry_id,
                expected_parent_id=parent_id,
                if_match=match,
                if_none_match=create,
                bounds=bounds,
            )
        return {"entry": wire(saved)}


router.include_router(files)
