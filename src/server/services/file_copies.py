"""Reading a workspace's or the Drive's files to keep a copy of them elsewhere:
on a group chat's post, or beside a record that must open them as they were.

A workspace's are read by the rules the file routes serve by: a path folded
into the folder and judged where it lands (no escape, no file always hidden,
no virtual file, no private thread's folder), text through the redaction of
saved secrets a download applies. A Drive file is read as the person reaches
it. ``copies_for`` takes both as an agent's file tools name them.
"""

from __future__ import annotations

import posixpath
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Literal, Optional

from fastapi import HTTPException

from harness.core.paths import SandboxLayout, WorkspaceLayout, lexical_path
from harness.core.sandbox.runtime import SandboxGoneError, SandboxTransientError
from src.server.agent_files.routes import route_for
from src.server.database.drive.records import DriveError
from src.server.database.shared_workspaces import is_holder
from src.server.database.workspace import get_workspace
from src.server.models.chat_attachment import declared_type
from src.server.services.artifacts.reader import (
    NotInStoredCopy,
    ReadMode,
    snapshot_reader,
)
from src.server.services.persistence.transfer import held_bytes_budget
from src.server.services.served_paths import (
    is_always_hidden_path,
    is_text_content_type,
    is_utf8,
)
from src.server.services.shared_workspaces.access import standing, workspace_access
from src.server.services.thread_folders import ThreadFolderGate
from src.server.services.workspace_file_containment import (
    FileTooLargeToServe,
    contained_relative_path,
)
from src.server.services.workspace_files import (
    owner_layout,
    reached_workspace_on_computer,
)
from src.server.utils.secret_redactor import (
    get_redactor,
    get_vault_secrets_for_redaction,
)
from src.utils.mime import resolve_content_type


@dataclass(frozen=True)
class ReadFile:
    #: The path in the workspace's folder, as the file routes give it.
    path: str
    name: str
    mime_type: str
    content: bytes


#: Why a file could not be read: not there (or not one to serve), past its
#: limit, or the workspace's files could not be read now.
Unread = Literal["missing", "too_large", "unavailable"]


class NotRead(Exception):
    """The file at ``path`` (as asked) may not go, for ``why``."""

    def __init__(self, path: str, why: Unread, size: int = 0) -> None:
        super().__init__(path, why)
        self.path = path
        self.why: Unread = why
        self.size = size


async def _redacted(content: bytes, name: str, owner_id: str) -> bytes:
    """The bytes as a download of the file gives them."""
    if is_text_content_type(resolve_content_type(name)) or is_utf8(content):
        secrets = await get_vault_secrets_for_redaction(owner_id)
        return get_redactor().redact_bytes(content, vault_secrets=secrets)
    return content


async def read_workspace(
    workspace: dict[str, Any],
    caller: str,
    paths: Sequence[str],
    mode: ReadMode,
    *,
    each_max: int,
    total_max: Optional[int] = None,
) -> list[ReadFile]:
    """``paths`` read from the workspace's folder for ``caller``, all of
    them or :class:`NotRead` for the first that may not go."""
    gate = ThreadFolderGate.of(workspace, caller)
    async with snapshot_reader(workspace, caller, mode) as reader:
        asked: list[tuple[str, Optional[str]]] = [
            (p, contained_relative_path(p, reader.work_dir, reader.previous_dirs))
            for p in paths
        ]
        named = [a for _, a in asked if a and not _refused(a)]
        hidden = await gate.hidden(named)
        try:
            found = await reader.files.stat([a for a in named if a not in hidden])
        except NotInStoredCopy as e:
            raise NotRead(e.path, "missing") from None
        landed = [client for client, _ in found.values()]
        hidden |= await gate.hidden(landed)
        total = 0
        for path, a in asked:
            hit = found.get(a) if a else None
            if hit is None or _refused(hit[0]) or hit[0] in hidden:
                raise NotRead(path, "missing")
            size = hit[1]
            total += size
            if size > each_max:
                raise NotRead(path, "too_large", size)
            if total_max is not None and total > total_max:
                raise NotRead(path, "too_large", total)
        async with held_bytes_budget().hold(total):
            out = []
            left = total_max
            for path, a in asked:
                assert a is not None
                try:
                    content = await reader.files.read(a)
                except FileTooLargeToServe as e:
                    raise NotRead(path, "too_large", e.size) from None
                except NotInStoredCopy:
                    content = None
                if content is None:
                    raise NotRead(path, "missing")
                if len(content) > each_max:
                    raise NotRead(path, "too_large", len(content))
                # Against what was read too: a file can grow after its stat.
                if left is not None:
                    left -= len(content)
                    if left < 0:
                        raise NotRead(path, "too_large", len(content))
                client = found[a][0]
                name = posixpath.basename(client) or "file"
                out.append(
                    ReadFile(
                        path=client,
                        name=name,
                        mime_type=declared_type(resolve_content_type(name), name),
                        content=await _redacted(
                            content, name, str(workspace["user_id"])
                        ),
                    )
                )
    return out


def _refused(path: str) -> bool:
    """A path no file route serves: always hidden, or a virtual file whose
    rows are its owner's alone."""
    return is_always_hidden_path(path) or route_for(path) is not None


@dataclass(frozen=True)
class DriveVersion:
    """The Drive version a copy was read from."""

    space_id: str
    #: The space's folder under ``.agents/drive/``.
    folder: str
    entry_id: str
    seq: int
    #: A memo whose version was kept, so its number still names these bytes
    #: later. A space that could only be read keeps none for this.
    memo: bool
    #: The shared workspace whose grant reached the space, None where the
    #: person did themselves.
    workspace_id: Optional[str] = None


@dataclass(frozen=True)
class FileCopy:
    file: ReadFile
    #: Whether others hold the original with the person: a team's Drive, or a
    #: shared workspace.
    shared: bool
    #: None for a workspace's file.
    drive: Optional[DriveVersion] = None


async def copies_for(
    user_id: str,
    workspace_id: str,
    paths: Sequence[str],
    *,
    each_max: int,
    total_max: int,
) -> list[FileCopy]:
    """``paths`` as an agent working in the workspace for ``user_id`` names
    them, a Drive's under ``.agents/drive/``, in the order given: all of them
    or :class:`NotRead` for the first that may not go. In a shared workspace
    the Drive is what the workspace was granted, as it is for the agent,
    never the person's own. A memo's version is kept in the Drive's own
    record too, so a later save never rewrites the version these bytes were
    read as."""
    with _reading(paths[0]):
        workspace, _ = await reached_workspace_on_computer(workspace_id, user_id)
        layout = owner_layout(workspace)
    owner_id = str(workspace["user_id"])
    in_drive = {p: at for p in paths if (at := _drive_path(p, layout))}
    in_folder = [p for p in paths if p not in in_drive]
    found: dict[str, FileCopy] = {}
    left = total_max
    for path, (folder, inside) in in_drive.items():
        copy = await _drive_copy(
            workspace, path, folder, inside, each_max=min(each_max, left)
        )
        left -= len(copy.file.content)
        found[path] = copy
    if in_folder:
        with _reading(in_folder[0]):
            read = await read_workspace(
                workspace,
                user_id,
                in_folder,
                ReadMode.OWNER,
                each_max=each_max,
                total_max=left,
            )
        found |= {
            p: FileCopy(f, is_holder(owner_id))
            for p, f in zip(in_folder, read, strict=True)
        }
    return [found[p] for p in paths]


@contextmanager
def _reading(path: str) -> Iterator[None]:
    """A workspace whose files cannot be reached now is a file not read, which
    the caller can say, rather than the end of its turn."""
    try:
        yield
    except (HTTPException, SandboxTransientError, SandboxGoneError):
        raise NotRead(path, "unavailable") from None


def _drive_path(path: str, layout: WorkspaceLayout) -> Optional[tuple[str, str]]:
    """The space's folder and the path in it that ``path`` names, None for one
    outside the Drive. The Drive hangs off the computer's root, and a relative
    path reaches it from the workspace's folder too."""
    at = lexical_path(path if path.startswith("/") else f"{layout.workspace}/{path}")
    for root in (layout.root, layout.workspace):
        drive = f"{root}/{SandboxLayout.DRIVE_DIR}"
        if at.startswith(f"{drive}/"):
            folder, _, inside = at.removeprefix(f"{drive}/").partition("/")
            return (folder, inside) if inside else None
    return None


async def _drive_copy(
    workspace: dict[str, Any], path: str, folder: str, inside: str, *, each_max: int
) -> FileCopy:
    from src.server.services.drive import service as drive
    from src.server.services.drive.content_bytes import read_range

    owner_id = str(workspace["user_id"])
    try:
        space = await drive.open(owner_id, folder)
        entry, content = await drive.kept_content(space, inside)
        if content.size > each_max:
            raise NotRead(path, "too_large", content.size)
        async with held_bytes_budget().hold(content.size):
            data = await read_range(content, 0, content.size)
    except DriveError as e:
        gone = e.code in ("not_found", "is_folder", "invalid")
        raise NotRead(path, "missing" if gone else "unavailable") from None
    assert entry.head_seq is not None
    return FileCopy(
        ReadFile(
            path=entry.path,
            name=entry.name,
            mime_type=declared_type(resolve_content_type(entry.name), entry.name),
            content=data,
        ),
        space.kind != "personal",
        DriveVersion(
            space.space_id,
            space.folder,
            entry.entry_id,
            entry.head_seq,
            memo=entry.is_memo and space.writable,
            workspace_id=str(workspace["workspace_id"]) if is_holder(owner_id) else None,
        ),
    )


async def still_reaches(
    user_id: str, *, space_id: Optional[str] = None, workspace_id: Optional[str] = None
) -> bool:
    """Whether the person can still open what a shared copy was read from: a
    workspace's file, which its deletion keeps from nobody who reached it
    until then, or a Drive space's.
    A space named with a workspace was reached by that workspace's grant, and
    opens by it or by the person's own membership."""
    if space_id is not None and await _in_space(user_id, space_id):
        return True
    if workspace_id is None:
        return False
    workspace = await get_workspace(workspace_id)
    if workspace is None:
        return space_id is None and await standing(workspace_id, user_id) != "gone"
    if not await _in_workspace(user_id, workspace):
        return False
    return space_id is None or await _in_space(str(workspace["user_id"]), space_id)


async def _in_space(user_id: str, space_id: str) -> bool:
    from src.server.services.drive import service as drive

    try:
        await drive.open(user_id, space_id)
    except DriveError as e:
        if e.code == "unavailable":
            raise HTTPException(
                status_code=503, detail="The Drive cannot be read now"
            ) from None
        return False
    return True


async def _in_workspace(user_id: str, workspace: dict[str, Any]) -> bool:
    try:
        await workspace_access(workspace, user_id)
    except HTTPException as e:
        if e.status_code >= 500:
            raise
        return False
    return True


@dataclass(frozen=True)
class DriveNow:
    """A Drive file since a copy was read from it."""

    #: Where it is, None once it was deleted.
    path: Optional[str]
    seq: Optional[int]


async def drive_now(user_id: str, space_id: str, entry_id: str) -> Optional[DriveNow]:
    """The file as it is now; None where the person cannot see, which says
    nothing of whether it was deleted."""
    from src.server.services.drive import service as drive

    try:
        space = await drive.open(user_id, space_id)
    except DriveError:
        return None
    try:
        entry = await drive.stat(space, entry_id=entry_id)
    except DriveError as e:
        return DriveNow(None, None) if e.code == "not_found" else None
    return DriveNow(entry.path, entry.head_seq)
