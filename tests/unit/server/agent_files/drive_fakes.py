"""The Drive service faked over a dict of files, and the file tools built
over it, for the Drive's tests in this folder (their fixtures are in
``conftest.py``)."""

from __future__ import annotations

import asyncio
import hashlib
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

from harness.agent.filesystem_routes import build_filesystem_backend, resolve_identity_gates
from harness.agent.tools.file_ops import create_filesystem_tools
from harness.core.path_fold import resolve_agent_path, virtual_agent_path
from harness.core.sandbox.drive_mount import DriveDisk
from harness.core.sandbox.livefs_mount import CallContext
from src.server.database.drive.records import (
    KB_ORG_FOLDER,
    KB_TEAM_FOLDER_PREFIX,
    ORG_FOLDER,
    TEAM_FOLDER_PREFIX,
    Content,
    DriveError,
    Entry,
    Space,
)

ROOT = "/home/workspace"
FOLDER = f"{ROOT}/Research"
USER = "user-1"
NOTE = ".agents/drive/personal/notes/a.md"

T0 = datetime(2026, 11, 1, tzinfo=UTC)


def _space(space_id: str, folder: str, purpose: str = "files") -> Space:
    """A space as the service reaches one, by the fields the route reads."""
    return Space(space_id, "personal", USER, T0, folder=folder, purpose=purpose)


def _entry(path: str, data: bytes | None, *, at: datetime = T0, seq: int = 1) -> Entry:
    folder = data is None
    text = not folder and b"\x00" not in data
    return Entry(
        entry_id=hashlib.md5(path.encode()).hexdigest(),
        space_id="space-1",
        path=path,
        parent=path.rpartition("/")[0],
        name=path.rpartition("/")[2],
        kind="folder" if folder else "file",
        head_seq=None if folder else seq,
        sha256=None if folder else hashlib.sha256(data).hexdigest(),
        size=None if folder else len(data),
        content_type=None if folder else ("text/markdown" if text else "application/octet-stream"),
        is_text=None if folder else text,
        created_at=at,
        modified_at=at,
        changed_seq=1,
        deleted_at=None,
        trash_id=None,
        deleted_by=None,
        modified_by=None,
    )


class FakeDrive:
    """The service, over a dict of files, recording what each call asked.

    A save yields between checking its condition and storing, as a save
    awaiting the database does, so two saves let run at once interleave."""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.writes: list[dict] = []
        self.trees: list[str] = []
        self.unders: list[str | None] = []
        # Set, a text read stops before its second file as a database fetch
        # that never answers would, and ``fetching`` counts the reads open.
        self.stalled: asyncio.Event | None = None
        self.fetching = 0
        self.page_size = 200
        #: The spaces the user reaches now, and each ``reach`` asked.
        self.space_list = [_space("space-1", "personal")]
        self.reached: list[str] = []

    async def spaces(self, user_id, listing="files"):
        return [s for s in self.space_list if listing == "all" or s.purpose == listing]

    async def reach(self, user_id, ref):
        self.reached.append(ref)
        for space in self.space_list:
            if space.folder == ref:
                return space
        raise DriveError("not_found", "No such space")

    async def reach_folder(self, user_id, folder):
        # As the service's: a name that is no space's folder is none.
        if not (
            folder in ("personal", ORG_FOLDER, KB_ORG_FOLDER)
            or folder.startswith((TEAM_FOLDER_PREFIX, KB_TEAM_FOLDER_PREFIX))
        ):
            raise DriveError("not_found", "No such space")
        return await self.reach(user_id, folder)

    async def stat(self, space, path):
        if path in self.files:
            return _entry(path, self.files[path])
        if any(p.startswith(path + "/") for p in self.files):
            return _entry(path, None)
        raise DriveError("not_found", f"Nothing at {path}")

    async def content(self, space, path):
        entry = await self.stat(space, path)
        if entry.kind == "folder":
            raise DriveError("is_folder", f"{path} is a folder")
        data = self.files[path]
        return entry, Content("space-1", entry.sha256, len(data), entry.is_text, entry.content_type, None)

    def _bytes(self, content) -> bytes:
        return next(d for d in self.files.values() if hashlib.sha256(d).hexdigest() == content.sha256)

    async def read_range(self, content, offset, length):
        return self._bytes(content)[offset : offset + length]

    async def stream(self, content, offset, length):
        yield self._bytes(content)[offset:]

    async def write(self, space, path, data, *, actor, if_match=None, **_):
        self.writes.append({"path": path, "actor": actor, "if_match": if_match})
        if if_match is not None:
            held = self.files.get(path)
            if held is None or hashlib.sha256(held).hexdigest() != if_match:
                raise DriveError("changed", "The file changed")
        await asyncio.sleep(0)
        self.files[path] = data
        return _entry(path, data, seq=len(self.writes))

    async def tree(self, space, path=""):
        self.trees.append(path)
        return [
            _entry(p, d)
            for p, d in sorted(self.files.items())
            if not path or p.startswith(path + "/")
        ]

    async def _texts(self, entry_ids, under):
        self.unders.append(under)
        self.fetching += 1
        try:
            sent = 0
            # In id order, as the service pages them, which is not path order.
            for path, data in sorted(self.files.items(), key=lambda f: _entry(*f).entry_id):
                entry = _entry(path, data)
                if under and not path.startswith(under + "/"):
                    continue
                if entry.is_text and (entry_ids is None or entry.entry_id in entry_ids):
                    if sent and self.stalled is not None:
                        self.stalled.set()
                        await asyncio.Event().wait()
                    sent += 1
                    yield entry, data
        finally:
            self.fetching -= 1

    async def text_pages(self, space, entry_ids=None, *, under=None):
        page = []
        async for found in self._texts(entry_ids, under):
            page.append(found)
            if len(page) >= self.page_size:
                yield page
                page = []
        if page:
            yield page


def _sandbox() -> MagicMock:
    sb = MagicMock()
    sb.computer_root = ROOT
    sb.workspace_dir = FOLDER
    sb.normalize_path.side_effect = lambda p: resolve_agent_path(
        p, workspace=FOLDER, root=ROOT, allowed=[ROOT]
    )
    sb.virtualize_path.side_effect = lambda p: virtual_agent_path(p, workspace=FOLDER, root=ROOT)
    sb.validate_path.return_value = True
    sb.filesystem_config.enable_path_validation = True
    sb.aglob_paths = AsyncMock(return_value=[])
    sb.agrep_rich = AsyncMock(return_value=[])
    sb.awrite_text = AsyncMock(return_value=True)
    sb.aread_text = AsyncMock(return_value=None)
    sb.sandbox.drive.on_disk = AsyncMock(return_value=DriveDisk.OFF)
    return sb


def _build(
    *, drive: bool = True, no_bash: tuple[str, ...] = (), own_data: bool = True, user_id: str = USER
):
    gates = resolve_identity_gates(
        store=None, user_id=user_id, own_data=own_data, workspace_id="ws-1",
        disable_subagents=False, drive=drive,
    )
    return build_filesystem_backend(
        backend=_sandbox(), gates=gates, store=None, user_id=user_id, workspace_id="ws-1",
        call=CallContext(workspace_id="ws-1", thread_id="thread-1", no_bash=no_bash),
    )


def _tools(
    *, drive: bool = True, no_bash: tuple[str, ...] = (), own_data: bool = True, user_id: str = USER
):
    backend, sources = _build(drive=drive, no_bash=no_bash, own_data=own_data, user_id=user_id)
    return backend, sources, create_filesystem_tools(backend)
