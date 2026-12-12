"""Path-style workspace file serving (`/api/v1/wsfiles/g/<grant>/...`)."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Annotated, Any
from urllib.parse import quote

from fastapi import APIRouter, Header, HTTPException, Query

from src.config.env import SERVER_LOOPBACK_URL
from src.config.product import get_product
from src.server.preview_proxy.page_bridge import (
    Variant,
    bridge_for,
    bridged,
    is_html,
    parse_inject,
)
from src.server.services.file_grants import (
    FileGrantError,
    grant_prefix,
    narrowed_file_grant,
    verify_grant_viewer,
)
from src.utils.error_text import single_line
from src.server.utils.html_policy import html_document_csp
from src.server.utils.http_headers import content_disposition
from fastapi.responses import Response

from src.server.database.home_workspace import is_unbound
from src.server.database.workspace import get_workspace as db_get_workspace
from src.server.ports.workspace_layout import WorkspaceLayoutUnavailable
from src.server.utils.secret_redactor import (
    get_redactor,
    get_vault_secrets_for_redaction,
)
from src.utils.mime import resolve_content_type

from src.server.services.workspace_file_containment import (
    contained_relative_path,
    FileTooLargeToServe,
)
from src.server.services.warm_files import (
    VisibilityGate,
    db_fallback_bytes,
    warm_sandbox,
    warm_sandbox_bytes,
)
from src.server.services.served_paths import (
    page_may_load,
    is_text_content_type,
    is_utf8,
)
from src.server.services.workspace_files import previous_dir_names_of, record_fs_bytes

from ._shared import (
    RoutePaths,
    folder_unmoved,
    work_dir_for,
)
from src.server.services.shared_workspaces.access import member_or_404, workspace_access


def _owner_visible(client_path: str) -> bool:
    return page_may_load(client_path)


logger = logging.getLogger(__name__)


def _served_work_dir(workspace: dict[str, Any], workspace_id: str) -> str:
    """The serve root, or this route's 404 for a workspace that names no folder.

    The URL is the only credential here, so every failed check answers the
    same way and none of them says which one failed. A row bound to a computer
    with no folder name is a workspace whose files cannot be placed, and the
    computer root is not a fallback: it holds the siblings.
    """
    try:
        return work_dir_for(workspace)
    except WorkspaceLayoutUnavailable as e:
        logger.warning(
            f"Refusing file access to workspace {workspace_id}: {single_line(str(e))}"
        )
        raise HTTPException(status_code=404, detail="Not found") from None


# ---------------------------------------------------------------------------
# Path-style file serving (`/api/v1/wsfiles/g/<grant>/...`)
# ---------------------------------------------------------------------------
#
# Gives `.html` deliverables true served semantics: a document served at
# `/wsfiles/g/<grant>/work/task/report.html` can reference `charts/foo.png`
# and the browser resolves it relatively under the same prefix. The grant is
# the credential: signed for the owner, expiring, and minted only by an
# authenticated route (``services/file_grants``). Uniform 404 for a bad grant,
# a missing file and an unauthorized path alike, and never wake a stopped
# sandbox (denial-of-wallet protection).
#
# This is the owner's own viewer mechanism, NOT a sharing primitive: a grant
# opens the whole workspace. User-facing sharing goes through share links and
# permission-scoped thread-share tokens.

wsfiles_router = APIRouter(prefix="/api/v1", tags=["Workspace File Serving"])

# Short private cache: HTML reports and their assets are effectively immutable
# for a turn, so up to 60s of staleness on reload (until the next agent update
# is picked up) is an acceptable trade for far fewer sandbox/DB reads. The
# grant is a bearer credential, so we never allow shared/public caches to
# retain the bytes.
_WSFILES_CACHE_CONTROL = "private, max-age=60"

# The sandbox directive forces an opaque origin even though the iframe loads via
# `src=`, so a document can never reach the app's cookies or storage. (The header
# intersects with the iframe's sandbox attribute; both carry the same tokens.)
# Otherwise a document loads what it likes (``utils/html_policy``): the route
# below decides what it can read.
_WSFILES_CSP = html_document_csp()

# What a browser says it fetches a document inside a page for
# (``Sec-Fetch-Dest``): a frame, or an <object> or <embed> showing HTML.
_FRAME_DESTS = ("iframe", "frame", "object", "embed")

#: How long the grant a PDF render goes under lasts: past the render's own
#: time limit, and over long before its PDF is likely to reach anyone else.
_PDF_GRANT_TTL_SECONDS = 5 * 60


def _guess_content_type(path: str) -> str:
    """Resolve a Content-Type for a served file via the canonical pinned map."""
    return resolve_content_type(path)


def _has_traversal(path: str) -> bool:
    """Reject `..` segments before they reach path resolution."""
    return ".." in (path or "").replace("\\", "/").split("/")


async def _resolve_serve_bytes(
    workspace: dict[str, Any],
    workspace_id: str,
    normalized_path: str,
    *,
    work_dir: str,
    visible: VisibilityGate,
) -> tuple[bytes, str] | None:
    """Resolve raw bytes + content type for a file, sandbox-first with DB fallback.

    Returns ``(content, content_type)`` or ``None`` when the file is missing.
    This is the one ordering every route that serves a workspace file uses:
    live bytes from an already-warm, binding-matched session, and the persisted
    record otherwise. Two routes answering the same token with different bytes
    is the defect the single rule removes.
    """
    extension_mime = _guess_content_type(normalized_path)

    sandbox = warm_sandbox(workspace, workspace_id)
    if sandbox is None:
        return await db_fallback_bytes(
            workspace, workspace_id, normalized_path, extension_mime
        )
    try:
        resolved = await warm_sandbox_bytes(
            sandbox, normalized_path, work_dir=work_dir, visible=visible
        )
    except FileTooLargeToServe:
        return await db_fallback_bytes(
            workspace, workspace_id, normalized_path, extension_mime
        )
    except RuntimeError as e:
        # Deliberate residual: an unreachable sandbox is indistinguishable from a
        # missing file on this route. The URL is the only credential, so
        # distinguishing them (503 vs 404) would confirm that a guessed
        # credential resolved to a real workspace.
        # Fall back to the persisted copy first so the common case still serves.
        # Warning, not debug: the response deliberately hides the cause, which
        # makes this line the only place it survives.
        logger.warning(
            f"Sandbox read failed for workspace {workspace_id}; "
            f"serving the persisted copy instead: {single_line(str(e))}"
        )
        return await db_fallback_bytes(
            workspace, workspace_id, normalized_path, extension_mime
        )
    if resolved is None:
        return None
    # Read without a folder hold, so the folder ``work_dir`` was built on is
    # checked after the fact: a sibling may have landed on its name.
    if not await folder_unmoved(workspace_id, workspace.get("dir_name")):
        return None
    return resolved[1], extension_mime


@dataclass(frozen=True)
class _ServedFile:
    workspace: dict[str, Any]
    path: str
    content: bytes
    content_type: str


async def _read_served_file(
    workspace_id: str,
    path: str,
    *,
    workspace: dict[str, Any] | None,
    visible: VisibilityGate,
) -> _ServedFile:
    """The file a route serves, under the workspace-relative path it folds to.

    Resolves the file (running sandbox first, DB fallback for stopped
    workspaces). Missing, unknown, traversal and escaping inputs all raise a
    uniform 404 so the endpoint never reveals which check failed, and a 404
    rather than a 403 so a denial never confirms that a path exists.

    ``workspace`` may be passed pre-resolved (e.g. by a share route) to reuse
    this core with a different credential resolver; otherwise the workspace is
    looked up by the id the caller's credential named. ``visible`` is that
    route's own reach: a share token scoped to one subtree or a share link
    frozen to a file list narrows it, and the gate runs again on whatever path
    the sandbox read actually resolved to.
    """
    if _has_traversal(path):
        raise HTTPException(status_code=404, detail="Not found")

    if workspace is None:
        try:
            workspace = await db_get_workspace(workspace_id)
        except Exception:
            raise HTTPException(status_code=404, detail="Not found") from None
    if not workspace or is_unbound(workspace):
        raise HTTPException(status_code=404, detail="Not found")

    work_dir = _served_work_dir(workspace, workspace_id)
    normalized_path = contained_relative_path(
        path, work_dir, previous_dir_names_of(workspace)
    )
    if normalized_path is None or not visible(normalized_path):
        raise HTTPException(status_code=404, detail="Not found")

    resolved = await _resolve_serve_bytes(
        workspace, workspace_id, normalized_path, work_dir=work_dir, visible=visible
    )
    if resolved is None:
        raise HTTPException(status_code=404, detail="Not found")
    content, content_type = resolved
    return _ServedFile(workspace, normalized_path, content, content_type)


async def serve_workspace_file(
    workspace_id: str,
    path: str,
    *,
    visible: VisibilityGate,
    inject: Variant | None = None,
    workspace: dict[str, Any] | None = None,
) -> Response:
    """Serve one workspace file inline with a sandboxed CSP, bridged if asked.

    Picks the Content-Type, redacts vault secrets from text bodies, and emits
    the sandboxed CSP on every response. With ``inject`` an HTML body carries
    the page bridge a viewer frames it with (``preview_proxy/page_bridge``);
    otherwise the bytes are served faithfully.
    """
    served = await _read_served_file(
        workspace_id, path, workspace=workspace, visible=visible
    )
    content, content_type = served.content, served.content_type

    # Redact vault secrets from any UTF-8-decodable body, not just declared
    # text MIME types — otherwise a secret written to a mis-named file (e.g.
    # secret.png) would bypass redaction on this unauthenticated, shareable
    # route. Genuine binary fails to decode and is served verbatim, so we also
    # skip the per-asset vault fetch for it.
    if is_text_content_type(content_type) or is_utf8(content):
        vault_secrets = await get_vault_secrets_for_redaction(
            served.workspace["user_id"]
        )
        content = get_redactor().redact_bytes(content, vault_secrets=vault_secrets)

    if inject is not None and is_html(content_type):
        content = await bridged(content, bridge_for(inject))

    headers = {
        "Content-Security-Policy": _WSFILES_CSP,
        # The frame's origin is opaque, so its fetches and module scripts reach
        # these files cross-origin, as Origin: null. The URL is the whole
        # credential, so any origin may read, and never with credentials
        # (``middleware._URL_CREDENTIAL_ROUTES`` keeps the app's CORS off).
        "Access-Control-Allow-Origin": "*",
        "Cache-Control": _WSFILES_CACHE_CONTROL,
        "Content-Disposition": content_disposition(
            served.path.rsplit("/", 1)[-1] or "file", disposition="inline"
        ),
        "X-Content-Type-Options": "nosniff",
    }
    record_fs_bytes("serve", len(content))
    return Response(content=content, media_type=content_type, headers=headers)


async def render_workspace_file_pdf(
    workspace_id: str,
    path: str,
    *,
    visible: VisibilityGate,
    serve_base: str,
    workspace: dict[str, Any] | None = None,
    scale: float | None = None,
    page_numbers: bool = False,
    branding: bool = True,
) -> Response:
    """Render a workspace HTML file to PDF via headless Chromium.

    Pre-validates the file exists and is HTML (same uniform 404 posture as the
    inline serve, so chromium never spins on garbage), then renders the byte-
    faithful loopback wsfiles URL (no bridge) under an SSRF-gated
    browser. Renderer failures map to 501/503/504/500 — intentionally NOT 404,
    since the file exists and only the converter failed; 503 is a render
    browser that cannot start on this server.

    ``serve_base`` is the route prefix the document and every subresource it
    pulls are fetched under, and it is the whole authorization story for those
    subresources: the browser fetches them with no token of its own, so
    whatever the prefix admits is what the PDF can contain. A document can
    print the address it was rendered from, so the prefix reaches no further
    than the caller and lasts no longer than it must: a share's own route, or
    for the owner a grant minted for the render that never outlives theirs.
    """
    # Cheap pre-validation: resolve bytes + content type and require HTML.
    served = await _read_served_file(
        workspace_id, path, workspace=workspace, visible=visible
    )
    if not is_html(served.content_type):
        raise HTTPException(status_code=404, detail="Not found")

    from src.server.services import pdf_render

    base = SERVER_LOOPBACK_URL
    if not serve_base.startswith(base):
        serve_base = f"{base}/{serve_base.lstrip('/')}"
    # Percent-encode the path (UTF-8) so metacharacters (#, ?, space) and
    # non-ASCII (CJK) survive into headless Chromium; keep `/` so the path
    # structure stays intact. The serving endpoint decodes it back to unicode.
    internal_url = f"{serve_base}{quote(served.path, safe='/')}"
    try:
        pdf_bytes = await pdf_render.render_workspace_pdf(
            internal_url,
            workspace_serve_prefix=serve_base,
            scale=scale,
            page_numbers=page_numbers,
            branding=branding,
        )
    except pdf_render.PdfRenderUnavailable:
        raise HTTPException(status_code=501, detail="PDF rendering not available")
    except pdf_render.PdfRenderTimeout:
        raise HTTPException(status_code=504, detail="PDF rendering timed out")
    except pdf_render.PdfRenderSandboxUnavailable:
        # The fix was logged once where the launch failed, not per export.
        raise HTTPException(
            status_code=503,
            detail="PDF export is unavailable: the render browser cannot start on "
            "this server. The server log says how to fix it.",
        )
    except pdf_render.PdfRenderError:
        logger.exception("PDF render failed for workspace file")
        raise HTTPException(status_code=500, detail="PDF rendering failed")

    stem = served.path.rsplit("/", 1)[-1].rsplit(".", 1)[0] or "document"
    headers = {
        "Content-Disposition": content_disposition(
            f"{stem}.pdf", disposition="attachment"
        ),
        "Cache-Control": _WSFILES_CACHE_CONTROL,
    }
    record_fs_bytes("pdf", len(pdf_bytes))
    return Response(content=pdf_bytes, media_type="application/pdf", headers=headers)


async def _unless_owner_suspended(workspace_id: str) -> dict[str, Any] | None:
    """The workspace an owner's grant opens, read ahead so the grant, which
    outlives the account's access, ends with it: the uniform 404 for a
    suspended owner. None with the ``teams`` flag off, where nothing more is
    read here and serving reads the workspace as before."""
    from src.server.services.account import read_standing
    from src.server.services.membership import teams_door_open

    if not teams_door_open():
        return None
    workspace = await db_get_workspace(workspace_id)
    if not workspace or (
        await read_standing(str(workspace["user_id"]), unknown_on_cache_error=True)
    ).suspended:
        raise HTTPException(status_code=404, detail="Not found")
    return workspace


@wsfiles_router.get("/wsfiles/g/{grant}/{path:path}")
async def serve_workspace_file_endpoint(
    grant: str,
    path: str,
    inject: str | None = Query(
        None,
        description=(
            "Set to 'view' to splice the page bridge into HTML (theme, scroll "
            "and links), or 'comments' for the bridge with comment mode (the "
            "owner's live view). 'theme' is accepted as 'view'."
        ),
    ),
    format: str | None = Query(
        None, description="Set to 'pdf' to render HTML as a PDF."
    ),
    scale: float | None = Query(
        None, ge=0.5, le=2.0, description="PDF only: render scale (0.5–2.0)."
    ),
    page_numbers: bool = Query(
        False, description="PDF only: draw an 'N / total' footer in the page margin."
    ),
    branding: bool = Query(
        True,
        description=f"PDF only: stamp '{get_product().name} · <date>' in the footer.",
    ),
    sec_fetch_dest: Annotated[str | None, Header(include_in_schema=False)] = None,
) -> Response:
    """Serve a workspace file by path with sandboxed CSP.

    The grant is the credential; uniform 404 for a bad or expired grant, an
    unknown workspace, a missing file, or traversal. ``?inject=view`` adds the
    page bridge to HTML only, ``?inject=comments`` the bridge with comment
    mode (``page_bridge.parse_inject``), and HTML a page frames with neither
    gets the ``nested`` bridge. ``?format=pdf`` renders HTML files to PDF
    server-side; other values serve normally. ``scale``, ``page_numbers``,
    and ``branding`` apply only with ``format=pdf``.
    """
    try:
        workspace_id, viewer_id = await verify_grant_viewer(grant)
        if format == "pdf":
            # Not the caller's own grant, which a PDF that prints its address
            # would carry out for the rest of a day.
            render_grant = await narrowed_file_grant(grant, ttl=_PDF_GRANT_TTL_SECONDS)
    except FileGrantError as e:
        logger.info(f"Refusing wsfiles request: {single_line(str(e))}")
        raise HTTPException(status_code=404, detail="Not found") from None
    if viewer_id is not None:
        # Judged on every request, so leaving the workspace or the
        # organization ends every grant the member holds at once.
        workspace = await db_get_workspace(workspace_id)
        await member_or_404(workspace_access(workspace, viewer_id))
        # Judged on the path the route reads as well as the one asked for: an
        # absolute spelling, a former folder name or a ``file:`` URL names a
        # thread folder only once folded into the workspace's.
        read_as = None
        if not is_unbound(workspace):
            read_as = contained_relative_path(
                path,
                _served_work_dir(workspace, workspace_id),
                previous_dir_names_of(workspace),
            )
        await RoutePaths.of(workspace, viewer_id).refuse(
            path, read_as or "", detail="Not found"
        )
    else:
        workspace = await _unless_owner_suspended(workspace_id)
    if format == "pdf":
        return await render_workspace_file_pdf(
            workspace_id,
            path,
            workspace=workspace,
            scale=scale,
            page_numbers=page_numbers,
            branding=branding,
            visible=_owner_visible,
            serve_base=grant_prefix(render_grant),
        )
    asked = parse_inject(inject)
    # A page framing another of the workspace's files (<iframe src="detail.html">)
    # asks for no bridge, and served as it is that file would run without the
    # stand-ins an opaque origin needs, its loads never reaching the page's list.
    framed = asked is None and (sec_fetch_dest or "").lower() in _FRAME_DESTS
    response = await serve_workspace_file(
        workspace_id,
        path,
        visible=_owner_visible,
        inject="nested" if framed else asked,
        workspace=workspace,
    )
    if asked is None and is_html(response.media_type or ""):
        # One URL with two bodies: a download, a fetch of the file or the PDF
        # render must never get the framed copy from the browser's cache, nor a
        # frame the bytes as they are.
        response.headers["Vary"] = "Sec-Fetch-Dest"
    return response
