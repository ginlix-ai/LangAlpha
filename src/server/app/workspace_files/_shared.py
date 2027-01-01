"""Path classification, decode, and serving helpers shared by the CRUD
(`crud.py`) and serving (`serve.py`) routers; the sandbox access they share is
in ``services/workspace_files``."""

from __future__ import annotations

import asyncio
import codecs
import hashlib
import logging
import re
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from functools import cached_property
from typing import Any

from charset_normalizer import from_bytes
from fastapi import HTTPException, Request
from fastapi.responses import Response


from src.server.agent_files.db_json_route import DbJsonRoute
from src.server.agent_files.routes import USER_DATA_ROUTES, route_for
from harness.core.paths import (
    USER_DATA_DIRS,
    SandboxLayout,
    logged_path,
)
from harness.core.sandbox.runtime import STREAM_CHUNK_BYTES
from src.server.database.shared_workspaces import is_holder
from src.server.database.blob_keys import RELAY_MAX_BYTES
from src.server.database.workspace import get_workspace as db_get_workspace
from src.server.database.workspace_folders import is_top_level
from src.server.services.persistence.transfer import ByteBudget
from src.server.services.persistence.resolve import (
    FileBytesUnavailable,
    resolve_file_byte_range,
    resolve_file_bytes,
    too_large_to_serve,
)
from src.server.services.workspace_file_containment import normalize_requested_path
from src.server.services.served_paths import SYSTEM_DIR_PREFIXES, is_always_hidden_path
from src.server.services.thread_folders import ThreadFolderGate
from src.server.services.workspace_files import (
    layout_for,
    owner_layout,
    owner_work_dir,
    previous_dir_names_of,
    to_client_path,
)
from src.utils.error_text import single_line
from src.server.utils.file_slices import RANGE_MAX_BYTES, slices_response
from src.server.utils.http_headers import INERT_FILE_HEADERS, content_disposition

logger = logging.getLogger(__name__)

TOO_LARGE_DETAIL = "This file is too large to open here. Download it instead."


async def http_file_bytes(file_record: dict[str, Any], *, user_id: str) -> bytes:
    """Resolve a persisted file's bytes for a route that authenticated its caller.

    ``user_id`` is the workspace owner's (the storage namespace), which the
    caller already holds from the ownership check.

    503 when the bytes exist but object storage can't serve them right now, 404
    when the row carries no content at all. The caller is already authorized for
    this workspace, so the distinction leaks nothing to them — and a storage
    outage must not be reported as "your file is gone". Routes whose only
    credential is the URL take the opposite policy: see
    ``resolve_file_bytes_or_none``.

    The underlying error is logged rather than returned; its message names the
    object key, which the client has no business seeing.
    """
    if too_large_to_serve(file_record):
        raise HTTPException(status_code=413, detail=TOO_LARGE_DETAIL)
    with _unavailable_as_503(file_record):
        content = await resolve_file_bytes(file_record, user_id=user_id)
    if content is None:
        raise HTTPException(status_code=404, detail="File content not available")
    return content


async def http_file_byte_range(
    file_record: dict[str, Any], offset: int, length: int, *, user_id: str
) -> tuple[bytes, int] | None:
    """``resolve_file_byte_range`` with :func:`http_file_bytes`'s 503.

    Not bound by the serving limit, since nothing holds the whole file. None
    is a row to answer whole, which is also where an empty row gets its 404.
    """
    with _unavailable_as_503(file_record):
        return await resolve_file_byte_range(
            file_record, offset, length, user_id=user_id
        )


@contextmanager
def _unavailable_as_503(file_record: dict[str, Any]) -> Iterator[None]:
    try:
        yield
    except FileBytesUnavailable as e:
        logger.warning(f"Blob unavailable for {file_record.get('file_path')!r}: {e}")
        raise HTTPException(
            status_code=503, detail="File content temporarily unavailable"
        ) from None


async def http_file_text(file_record: dict[str, Any], *, user_id: str) -> str:
    """:func:`http_file_bytes`, decoded. Caller must 415 binary rows first.

    ``replace`` is a guard, not a decoding strategy: the write path only leaves
    ``is_binary`` false after a strict UTF-8 decode of the whole file.
    """
    data = await http_file_bytes(file_record, user_id=user_id)
    return data.decode("utf-8", errors="replace")


# DB-backed virtual files: rows the agent reaches through a composite route
# (UserDataBackend, AutomationsBackend, SubagentsBackend), never files on the
# sandbox FS. These paths bypass the system-path filter and route to the DB
# layer. The panel serves them read-only: a write belongs to the owning surface
# or the agent's route, which make the schema and version checks this generic
# API cannot.
_VIRTUAL_DIRS = frozenset(USER_DATA_DIRS)


def _virtual_file(client_path: str) -> type[DbJsonRoute] | None:
    """The route a path would be a virtual file of, whether or not one is
    there (an automation's or a custom subagent's file exists only while its
    row does)."""
    return route_for(client_path)


def _is_virtual_dir(client_path: str) -> bool:
    """True when the path is a virtual file's directory itself."""
    return client_path.rstrip("/") in _VIRTUAL_DIRS


async def _virtual_files_in_scope(requested_path: str, user_id: str) -> list[str]:
    """The virtual files a listing rooted at ``requested_path`` covers.

    A root inside a virtual directory covers all of its files, so a listing of
    one of them still shows its siblings. A shared workspace has none: its
    owner is a holder, whose user data no one has.
    """
    if is_holder(user_id):
        return []
    paths: list[str] = []
    for route in USER_DATA_ROUTES:
        directory = route.directory
        if not (
            requested_path == ""
            or f"{directory}/".startswith(f"{requested_path}/")
            or requested_path.startswith(f"{directory}/")
        ):
            continue
        try:
            names = await route.names(user_id)
        except Exception:
            # The rest of the listing still serves; these files just don't show.
            logger.exception("virtual file listing failed", extra={"path": directory})
            continue
        paths += [f"{directory}/{name}" for name in names]
    return paths


async def _present_virtual_file(client_path: str, user_id: str) -> bool:
    """Whether ``client_path`` is a virtual file the user has."""
    route = _virtual_file(client_path)
    if route is None or is_holder(user_id):
        return False
    try:
        return client_path.rsplit("/", 1)[-1] in await route.names(user_id)
    except Exception:
        # Resolved as before; the read that follows reports the failure.
        logger.exception("virtual file listing failed", extra={"path": logged_path(client_path)})
        return True


# Generous but bounded defaults.
DEFAULT_READ_LIMIT_LINES = 20_000

# This route buffers the whole body in the server before handing it to the
# sandbox, which is the same constraint the relay transfer path has, so it
# takes the same number rather than restating one. It is a ceiling, not the
# limit: the route also asks what the next backup could store and takes
# whichever is tighter, so an upload is never accepted only to be dropped.
MAX_UPLOAD_BYTES = RELAY_MAX_BYTES

# A streamed download holds about one ranged read at a time, but it holds it
# for as long as its client takes to read, so it is bounded by count.
_STREAMS_AT_ONCE = 16
_stream_budgets: dict[asyncio.AbstractEventLoop, ByteBudget] = {}


def streamed_download_budget() -> ByteBudget:
    """This worker's allowance for downloads streamed from a sandbox at once.

    Apart from the held-bytes budget because a stream's memory does not grow
    with its file: sharing that one would let a few slow clients stall every
    upload. Per loop for the same reason as ``held_bytes_budget``.
    """
    loop = asyncio.get_running_loop()
    budget = _stream_budgets.get(loop)
    if budget is None:
        _stream_budgets.clear()
        budget = _stream_budgets[loop] = ByteBudget(
            _STREAMS_AT_ONCE * STREAM_CHUNK_BYTES, _STREAMS_AT_ONCE
        )
    return budget


# Known binary file extensions that cannot be read as text
_BINARY_EXTENSIONS = frozenset(
    {
        ".pdf",
        ".png",
        ".jpg",
        ".jpeg",
        ".gif",
        ".webp",
        ".bmp",
        ".ico",
        ".tiff",
        ".zip",
        ".tar",
        ".gz",
        ".bz2",
        ".7z",
        ".rar",
        ".exe",
        ".dll",
        ".so",
        ".dylib",
        ".mp3",
        ".mp4",
        ".wav",
        ".avi",
        ".mov",
        ".mkv",
        ".doc",
        ".docx",
        ".xls",
        ".xlsx",
        ".ppt",
        ".pptx",
        ".sqlite",
        ".db",
        ".pickle",
        ".pkl",
    }
)


def _is_binary(path: str) -> bool:
    """Check if file extension suggests binary content."""
    suffix = path.rsplit(".", 1)[-1].lower() if "." in path else ""
    return f".{suffix}" in _BINARY_EXTENSIONS


# charset-normalizer's `chaos` score: 0.0 = perfectly coherent text, ~0.1 is
# the practical "good match" cutoff. PNG/JPEG header bytes score ~0.14+; real
# CJK / Cyrillic / Japanese / Korean content scores well under 0.05. Above
# this we'd rather 415 than render Urdu-codepage gibberish to the user.
_CHARSET_DETECT_CHAOS_MAX = 0.1

# Detection on very short non-UTF-8 inputs is unreliable (the library will
# happily match a 3-byte sequence to ``cp1006`` with chaos=0.000). Real text
# files clear this floor easily; adversarial micro-payloads do not.
_CHARSET_DETECT_MIN_BYTES = 8


def _decode_file_text(raw_bytes: bytes) -> str | None:
    """Decode file bytes to text, with UTF-8 fast-path + charset detection.

    Agent-generated reports in non-UTF-8 locales (mainland Chinese GBK,
    Traditional Chinese Big5, Japanese Shift-JIS, etc.) routinely land on
    disk in the system's default codec, so UTF-8-only would 415 those files
    even though they're plain text. Falls back to charset-normalizer's
    confidence-scored detection across ~70 encodings, gated on a chaos
    threshold and a minimum-bytes floor so binary content with a text-like
    extension still surfaces as None (caller 415s).
    """
    try:
        return raw_bytes.decode("utf-8")
    except UnicodeDecodeError:
        pass
    if len(raw_bytes) < _CHARSET_DETECT_MIN_BYTES:
        return None
    match = from_bytes(raw_bytes).best()
    if match is None or match.chaos > _CHARSET_DETECT_CHAOS_MAX:
        return None
    return str(match)


def line_page(text: str, offset: int, limit: int, unlimited: bool) -> tuple[str, bool]:
    """The lines a read asked for, and whether more follow them."""
    if unlimited:
        return text, False
    lines = text.splitlines()
    return "\n".join(lines[offset : offset + limit]), len(lines) > offset + limit


async def folder_unmoved(workspace_id: str, dir_name: str | None) -> bool:
    """Whether the row still names ``dir_name`` as a settled folder.

    A URL-only route checks this after reading a warm sandbox, in place of the
    folder hold, through which a visitor's requests could keep the folder from
    ever moving. It is enough because a move stages the row before it touches
    the folder, and a sibling lands on the old name only once this row has left
    it. A failed lookup is False, which those routes answer like a missing file.
    """
    try:
        workspace = await db_get_workspace(workspace_id)
    except Exception as e:
        logger.warning(
            f"Folder recheck failed for workspace {workspace_id}: {single_line(str(e))}"
        )
        return False
    if not workspace:
        return False
    current = workspace.get("dir_name")
    return current == dir_name and (not current or is_top_level(current))


def _is_system_path(client_path: str) -> bool:
    # Virtual DB-backed files live under .agents/ but are first-class
    # user data, so never hide them from the file panel.
    if _virtual_file(client_path) or _is_virtual_dir(client_path):
        return False
    return any(client_path.startswith(prefix) for prefix in SYSTEM_DIR_PREFIXES)


class RoutePaths:
    """One request's paths in a workspace's folder, built from the row its
    access was checked against. A file route takes every path it serves
    through here, as the client asked it and as it resolved on the sandbox,
    and one the caller may not see (a private thread's folder in a shared
    workspace, ``ThreadFolderGate``) answers as a missing file, so no route
    serves it by judging one spelling and forgetting the other."""

    def __init__(self, workspace: Mapping[str, Any], gate: ThreadFolderGate) -> None:
        self.workspace = workspace
        self._gate = gate

    @classmethod
    def of(cls, workspace: Mapping[str, Any], caller: str) -> RoutePaths:
        return cls(workspace, ThreadFolderGate.of(workspace, caller))

    def at(self, workspace: Mapping[str, Any]) -> RoutePaths:
        """The same request against the row an acquisition left, whose folder
        may have moved."""
        return RoutePaths(workspace, self._gate)

    @cached_property
    def layout(self) -> Any:
        return owner_layout(self.workspace)

    @cached_property
    def work_dir(self) -> str:
        return owner_work_dir(self.workspace)

    @cached_property
    def previous_dirs(self) -> tuple[str, ...]:
        return previous_dir_names_of(self.workspace)

    def asked(self, path: str) -> str:
        """``path`` folded into the folder, not yet judged."""
        return normalize_requested_path(path, self.work_dir, self.previous_dirs)

    async def requested(self, path: str) -> str:
        """``path`` folded into the folder, as the client asked it."""
        asked = self.asked(path)
        await self.refuse(asked)
        return asked

    async def resolved(self, sandbox: Any, canonical: str, *, detail: str = "File not found") -> str:
        """The client path of ``canonical``, where a symlink led."""
        client_path = to_client_path(sandbox, canonical, self.work_dir)
        await self.refuse(client_path, detail=detail)
        return client_path

    async def served(self, sandbox: Any, canonical: str) -> str:
        """:meth:`resolved`, for a file a route sends: one always hidden is
        missing too."""
        client_path = to_client_path(sandbox, canonical, self.work_dir)
        if is_always_hidden_path(client_path):
            raise HTTPException(status_code=404, detail="File not found")
        await self.refuse(client_path)
        return client_path

    async def refuse(self, *paths: str, detail: str = "File not found") -> None:
        await self._gate.refuse(*paths, detail=detail)

    async def hidden(self, paths: Iterable[str]) -> set[str]:
        return await self._gate.hidden(paths)

    async def visible(self, paths: list[str]) -> list[str]:
        return await self._gate.keep(paths)


def work_dir_for(workspace: dict[str, Any], *, manager: Any = None) -> str:
    """The serve root as a path, for the routes that only need the string."""
    return layout_for(workspace, manager=manager).workspace


def previous_roots_of(workspace: Mapping[str, Any] | None) -> tuple[str, ...]:
    """The roots of the computers this workspace moved off, longest first.

    A turn from before a move spells its links under one of them. The longest
    goes first because one can sit inside another.
    """
    roots = (r.rstrip("/") for r in (workspace or {}).get("previous_root_dirs") or ())
    return tuple(sorted((r for r in roots if r), key=len, reverse=True))


def _requested_hidden_ok(
    path: str, work_dir: str, previous_dir_names: Sequence[str] = ()
) -> bool:
    """Return True if caller explicitly requested a hidden directory."""
    normalized = normalize_requested_path(path, work_dir, previous_dir_names)
    if not normalized:
        return False
    internal = SandboxLayout.INTERNAL_DIR
    return normalized == internal or normalized.startswith(f"{internal}/")


def _requested_system_ok(
    path: str, work_dir: str, previous_dir_names: Sequence[str] = ()
) -> bool:
    """Return True if caller explicitly requested a system directory."""
    normalized = normalize_requested_path(path, work_dir, previous_dir_names)
    if not normalized:
        return False
    return any(
        normalized == prefix.rstrip("/") or normalized.startswith(prefix)
        for prefix in SYSTEM_DIR_PREFIXES
    )


# One closed range. The digit bound keeps a position inside what the shell's
# integers can hold, and nothing longer than the longest such header is parsed.
_BYTE_RANGE = re.compile(r"bytes=(\d{1,18})-(\d{1,18})", re.ASCII | re.IGNORECASE)
_BYTE_RANGE_MAX_CHARS = 64
_PRECONDITIONS = (
    "if-range",
    "if-match",
    "if-none-match",
    "if-modified-since",
    "if-unmodified-since",
)


def requested_byte_range(headers: Mapping[str, str]) -> tuple[int, int] | None:
    """``(first, last)`` of a request asking for one closed byte range.

    Anything else goes whole, as without the header, which a server may always
    do: an open-ended range, since a client resuming a download with
    ``bytes=N-`` would keep a capped answer as the rest of the file; several
    ranges or a suffix, which no client of these routes sends; and any
    conditional request, since its validator belongs to the whole answer.
    """
    header = headers.get("range")
    if not header or len(header) > _BYTE_RANGE_MAX_CHARS:
        return None
    if any(name in headers for name in _PRECONDITIONS):
        return None
    match = _BYTE_RANGE.fullmatch(header.strip())
    if match is None:
        return None
    first, last = int(match[1]), int(match[2])
    if last < first:
        return None
    return first, last



def may_be_utf8(head: bytes, *, whole: bool) -> bool:
    """False once a file's first bytes already rule out :func:`_is_utf8` of the
    whole file, the test that decides whether a whole answer is redacted.

    A character the head cuts off is no error unless the head is the file.
    """
    try:
        codecs.getincrementaldecoder("utf-8")().decode(head, final=whole)
    except UnicodeDecodeError:
        return False
    return True


def _build_download_response(
    content: bytes,
    filename: str,
    mime: str,
    request: Request,
    disposition: str = "inline",
    etag: str | None = None,
) -> Response:
    """A download the browser revalidates on every read.

    The agent rewrites a file in place (a chart re-rendered at the same path),
    so a max-age would hand a later read the bytes it replaced; the ETag keeps
    an unchanged file to a bodiless 304. ``etag`` is the file's version when
    the bytes go as the file holds them; anything else is told by its bytes.
    """
    etag = etag or hashlib.md5(content).hexdigest()
    headers: dict[str, str] = {
        "Content-Disposition": content_disposition(filename, disposition=disposition),
        "ETag": f'"{etag}"',
        "Cache-Control": "private, no-cache",
        **INERT_FILE_HEADERS,
    }

    # Return 304 if client already has this version
    if_none_match = request.headers.get("if-none-match")
    if if_none_match and if_none_match.strip('" ') == etag:
        return Response(status_code=304, headers=headers)

    return Response(content=content, media_type=mime, headers=headers)


def _range_length(first: int, last: int) -> int:
    """The most a range is answered with; the file's end can cut it shorter."""
    return min(last - first + 1, RANGE_MAX_BYTES)


def _starts_as_text(head: bytes, size: int) -> bool:
    """Whether a file whose first bytes are ``head`` might be text, which goes
    whole so that it is redacted like any other text answer."""
    return may_be_utf8(head, whole=len(head) >= size)


def _ranges_response(
    parts: Sequence[tuple[int, bytes]],
    size: int,
    etag: str,
    filename: str,
    mime: str,
    disposition: str,
) -> Response:
    """A 206 carrying each ``(first, bytes)`` of a binary file.

    Unredacted, like a streamed download and the signed link: redaction needs
    the whole body, so only a file whose type and first bytes already rule out
    text takes a range, and its whole answer would not be redacted either.
    """
    headers = {
        "Accept-Ranges": "bytes",
        "ETag": f'"{etag}"',
        # The reader holds what it fetched. A slice the browser stored would
        # only be revalidated against a route that answers every range anew.
        # Each slice is held to the first's exact ETag; re-encoding weakens it.
        "Cache-Control": "private, no-store, no-transform",
        "Content-Disposition": content_disposition(filename, disposition=disposition),
        **INERT_FILE_HEADERS,
    }
    if len(parts) == 1:
        first, content = parts[0]
        headers["Content-Range"] = f"bytes {first}-{first + len(content) - 1}/{size}"
        return Response(content=content, status_code=206, media_type=mime, headers=headers)
    return slices_response(parts, size=size, mime=mime, headers=headers)


def _unsatisfiable(size: int) -> HTTPException:
    return HTTPException(
        status_code=416,
        detail="Requested range not satisfiable",
        headers={"Content-Range": f"bytes */{size}"},
    )
