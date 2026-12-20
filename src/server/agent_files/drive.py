"""The Drive for the file tools: the user's server-held files at
``<computer root>/.agents/drive/<space>/``, read and written in process.

The Drive's own mount shows the same files at the same paths where a computer
runs it, but the file tools never go through it: this route answers on every
kind of computer, the user's own machine over SSH included, and records each
save with the agent that made it, as the mount records a save by Bash or
code, so one run's saves to a file are one version whichever way they came.
"""

from __future__ import annotations

import codecs
import contextlib
import re
import shlex
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass
from typing import Any, Literal, Protocol

import structlog

from harness.agent.backends.results import (
    EditTextResult,
    GrepAnswer,
    RouteRefused,
    RouteUnavailable,
    WriteTextResult,
    not_found,
    resolve_edit,
)
from harness.agent.backends.read_window import MAX_READ_CHARS
from harness.agent.backends.text_grep import PageGrep
from harness.agent.middleware.utils import run_ids
from harness.core.paths import DRIVE_COMMENTS, DRIVE_PERSONAL, lexical_path, name_fold
from harness.core.sandbox.drive_mount import DRIVE_NOT_HERE, DriveDisk
from harness.core.sandbox.files import FileOverCap
from harness.core.sandbox.livefs_mount import CallContext
from harness.core.sandbox.path_locks import path_write_lock
from src.server.database.drive.policy import checkout_refusal, la_drive, shared
from src.server.database.drive.records import (
    Actor,
    Content,
    DriveError,
    Entry,
    Space,
    kb_read_only,
    read_only,
)
from src.server.database.shared_workspaces import is_holder

logger = structlog.get_logger(__name__)


class DriveService(Protocol):
    """The calls the agent side makes of the Drive service. ``reach_folder``
    and ``spaces``, not ``open``: a build mounts the Drive only once the
    feature check passed."""

    async def reach_folder(self, user_id: str, folder: str) -> Space: ...

    async def spaces(self, user_id: str, listing: Literal["files", "knowledge", "all"] = "files") -> list[Space]: ...

    async def stat(self, space: Space, path: str | None = None) -> Entry: ...

    async def tree(self, space: Space, path: str = "") -> list[Entry]: ...

    async def content(self, space: Space, path: str | None = None) -> tuple[Entry, Content]: ...

    async def read_range(self, found: Content, offset: int, length: int) -> bytes: ...

    def stream(self, found: Content, start: int = 0, end: int | None = None) -> AsyncIterator[bytes]: ...

    def text_pages(
        self, space: Space, entry_ids: list[str] | None = None, *, under: str | None = None
    ) -> AsyncIterator[list[tuple[Entry, bytes]]]: ...

    async def write(
        self,
        space: Space,
        path: str,
        data: bytes,
        *,
        actor: Actor,
        if_match: str | None = None,
    ) -> Entry: ...


def drive_service() -> DriveService:
    """The service, imported on first use: it brings the server's database
    and storage modules, which a build that mounts no Drive does not need."""
    from src.server.services.drive import service as drive

    return drive


# A file that is not held as text is sniffed for this much before Read
# decides it is binary.
_SNIFF_BYTES = 8192

# The most of a Drive file a whole-file read (Edit, ``aread_text``) holds in
# the worker, shared by every turn on it, and how far from its start a Read
# scans for its window: each Read streams from byte 0, so paging deep into a
# file of gigabytes would fetch it again per page. A Read holds only its
# window, at most Read's own character cap.
_WHOLE_MAX_BYTES = 16 * 1024 * 1024

# Where a line ends, as ``str.splitlines`` ends it, so a streamed Read counts
# lines as one of a file held as text does.
_LINE_END = re.compile("\r\n|[\n\r\v\f\x1c\x1d\x1e\x85\u2028\u2029]")

# How much text a Grep with a ``head_limit`` fetches at once, the size of the
# service's own pages, to sort by path before searching it.
_GREP_CHUNK_BYTES = 16 * 1024 * 1024

# An Edit whose file changed between its read and its save is applied again
# to the new text, as often as this.
_EDIT_ATTEMPTS = 3

# What a save outside the knowledge bases is told where they are all the
# Drive a build reaches: a shared workspace's holder's.
KNOWLEDGE_ONLY = (
    "the Drive here holds only the knowledge bases, which are read-only. "
    "Keep the file in the workspace."
)

UNSEARCHED = (
    "[The Drive could not be searched just now, so nothing in it is listed "
    "here. Search it again shortly.]"
)
STOPPED = (
    "[Grep stopped partway through the Drive when it stopped answering: the "
    "matches above are only from the files it reached. Search again shortly "
    "for the rest.]"
)


class DriveRefused(RouteRefused):
    """A Drive call refused, worded for the agent."""

    def __init__(self, message: str, code: str | None = None) -> None:
        super().__init__(message)
        self.code = code


def refusal(
    error: DriveError,
    shown: str,
    ctx: CallContext | None = None,
    *,
    folder: str = DRIVE_PERSONAL,
    holder: bool = False,
) -> str:
    """What the agent is told of a save or read the Drive refused, ``shown``
    being the path as the agent spelled it, in the space shown as ``folder``;
    ``ctx`` is the call's, for the zone a date in it is in and whether the
    caller can run ``la``, and ``holder`` whether it is a shared workspace's
    holder's, whose ``la`` publishes nothing."""
    ctx = ctx or CallContext()
    code = error.code
    if code == "checkout_required":
        return checkout_refusal(
            shown,
            error.details.get("path") or shown,
            error.details.get("last_change"),
            ctx.timezone,
            folder=folder,
            bash=ctx.can_run_la,
        )
    if code == "read_only":
        return _read_only_refusal(error, shown, folder, ctx.can_run_la, holder)
    if code == "changed":
        return (
            f"{shown} changed in the Drive since you last read it, so it was "
            "not saved. Read it again and make your change on what it holds now."
        )
    if code == "too_large":
        # The limit is the server's, worded as its sentence: "A file is at most 50 MB".
        limit = error.message[:1].lower() + error.message[1:]
        return (
            f"{shown} was not saved: {limit} in one save. Write it in the workspace, "
            f"then copy it in with `cp` where Bash reaches the Drive, or `{la_drive(folder, 'put')}`."
        )
    if code == "over_quota" and shared(folder):
        # Where the organization's spaces share one allowance it is held by
        # spaces the user may not reach, and only a team's admins clear versions.
        return (
            f"{shown} was not saved: this space is full, and it may share its storage with "
            "the organization's other spaces. Tell the user; room comes back when files in "
            "it, or in the spaces it shares storage with, are deleted."
        )
    if code == "over_quota":
        return (
            f"{shown} was not saved: the Drive is full. Tell the user; they can "
            "delete files or clear a file's earlier versions."
        )
    if code == "too_many_entries" and shared(folder):
        # A member empties no trash there: a team's admins do, and nobody the
        # organization's.
        return (
            f"{shown} was not saved: this space holds as many files and folders as it may, "
            "counting its trash. Tell the user; a team's admins can empty a team space's "
            "trash, and items leave the organization's trash when their time there ends."
        )
    if code == "too_many_entries":
        return (
            f"{shown} was not saved: the Drive is full. Tell the user; they can "
            "empty its trash or remove files."
        )
    if code == "invalid_path":
        return f"{shown} was not saved: {error.message}. Pick another name."
    if code == "is_folder":
        return f"{shown} is a folder in the Drive. Name a file inside it."
    if code == "not_folder":
        return f"{shown} was not saved: part of its path is a file in the Drive, not a folder."
    if code == "exists":
        return f"{shown} already exists in the Drive."
    if code == "not_found":
        return f"File not found: {shown}"
    return f"The Drive did not answer for {shown}; try again shortly."


def _read_only_refusal(error: DriveError, shown: str, folder: str, bash: bool, holder: bool) -> str:
    """The server's refusal, which says how an entry is changed with ``la``,
    where the caller can run ``la`` and publish with it; else what it can do
    in its place."""
    if not folder.startswith("kb-") or (bash and not holder):
        return f"{shown} was not saved: {error.message}"
    said = f"{shown} was not saved: {kb_read_only(folder)}"
    if not bash:
        return (
            f"{said} Keep your version in the workspace and report its path to the agent that "
            "gave you the task."
        )
    return f"{said} Keep your version in the workspace; the user can publish it from their own Drive."


def _this_call(call: CallContext) -> tuple[CallContext, tuple[str | None, str]]:
    """``call`` as the file call being made runs it (its run and agent, as
    Bash and code read them for the mount), and which run of which agent it
    is: two runs of a subagent in one turn share the turn's run id, and only
    the task in the checkpoint namespace tells them apart."""
    try:
        from langgraph.config import get_config

        config = get_config()
    except RuntimeError:
        config = None
    ctx = call.for_call(config)
    return ctx, (ctx.run_id, run_ids()[1])


@dataclass(frozen=True)
class _Target:
    """A file a call names, resolved once: the space its folder reached, and
    ``path`` as the call gave it, for the agent's own words."""

    space: Space
    folder: str
    inner: str
    path: str

    @property
    def key(self) -> tuple[str, str]:
        """The file as the Drive tells files apart (``path_key``), so two
        spellings of one name share its lock and its remembered head, and a
        team's rename leaves both where they were."""
        return self.space.space_id, name_fold(self.inner)


class DriveRoute:
    """The file tools' Drive, mounted at ``root_prefix``.

    One per agent build, shared by the main agent and its subagents: who a
    save is recorded as made by is read from the run each call is made in,
    never fixed here. A shared workspace reaches its connected files and
    knowledge bases through its holder.
    """

    takes_walk = True
    # Its folder is a link on a computer the Drive's mount serves, which rg
    # follows only when given it, so a Grep from above never searches it.
    searched_only_inside = True

    def __init__(
        self,
        *,
        service: DriveService,
        user_id: str,
        sandbox_backend: Any,
        root_prefix: str,
        call: CallContext | None = None,
    ) -> None:
        if not root_prefix.endswith("/"):
            root_prefix += "/"
        self._drive = service
        self._user_id = user_id
        # A shared workspace's: it has no Drive of its own to save in or
        # publish from.
        self._holder = is_holder(user_id)
        self._sandbox = sandbox_backend
        self._root_prefix = root_prefix
        self._call = call or CallContext()
        # The head each agent run last read or saved, by file, which its next
        # Write of that file is conditional on.
        self._seen: dict[tuple[Any, ...], str] = {}

    @property
    def root_prefix(self) -> str:
        return self._root_prefix

    def normalize_path(self, path: str) -> str:
        return self._sandbox.normalize_path(path)

    def validate_path(self, path: str) -> bool:
        return self._sandbox.validate_path(path)

    @property
    def filesystem_config(self) -> Any:
        return self._sandbox.filesystem_config

    # -- paths ------------------------------------------------------------

    def _split(self, path: str) -> tuple[str | None, str]:
        """The space folder ``path`` is in and the path inside it; no space
        for the Drive's own folder, and ``''`` for a space's top."""
        rest = path[len(self._root_prefix) :] if path.startswith(self._root_prefix) else ""
        folder, _, inner = rest.strip("/").partition("/")
        return (folder or None), inner

    def _absolute(self, folder: str, inner: str) -> str:
        return f"{self._root_prefix}{folder}/{inner}" if inner else f"{self._root_prefix}{folder}"

    async def _space(self, folder: str) -> Space | None:
        """The space shown as ``folder``, if the user reaches it now; None
        for a folder that is none. Asked at every call, so a person taken off
        a team mid-turn loses its space at their next call, as on every other
        surface; their own space is reached without reading the account."""
        try:
            return await self._drive.reach_folder(self._user_id, folder)
        except DriveError as e:
            if e.code == "not_found":
                return None
            shown = lexical_path(self._absolute(folder, ""))
            raise DriveRefused(refusal(e, shown, folder=folder)) from None

    @staticmethod
    def _locked(target: _Target) -> Any:
        """One call at a time per file, so a call's read and its save are not
        interleaved with another's; other writers are held off by the save's
        condition. Per space, not per user: the members of a team write one."""
        space_id, name = target.key
        return path_write_lock(f"drive:{space_id}", name)

    async def _target(self, path: str) -> _Target | None:
        """The file ``path`` names for a read: None where its folder is no
        space the user reaches, a folder for the Drive's own or a space's top."""
        folder, inner = self._split(path)
        if folder is None:
            raise IsADirectoryError(path)
        space = await self._space(folder)
        if space is None:
            return None
        if not inner:
            raise IsADirectoryError(path)
        return _Target(space, folder, inner, path)

    async def _file_target(self, path: str) -> _Target:
        """The file ``path`` names for a save, or a refusal naming the
        folders Drive files go under."""
        folder, inner = self._split(path)
        if folder is not None and inner and (space := await self._space(folder)) is not None:
            return _Target(space, folder, inner, path)
        try:
            names = [s.folder for s in await self._drive.spaces(self._user_id)]
        except DriveError as e:
            if self._holder:
                raise DriveRefused(refusal(e, lexical_path(path), holder=True), e.code) from None
            names = [DRIVE_PERSONAL]
        if not names:
            raise DriveRefused(f"{lexical_path(path)} was not saved: {KNOWLEDGE_ONLY}")
        tops = [f"{lexical_path(self._absolute(name, '')).rstrip('/')}/" for name in names]
        listed = tops[0] if len(tops) == 1 else f"{', '.join(tops[:-1])} or {tops[-1]}"
        raise DriveRefused(
            f"{lexical_path(path)} is not a file in the Drive: its files go under {listed}."
        )

    # -- reads ------------------------------------------------------------

    async def _content(self, target: _Target) -> tuple[Entry, Content] | None:
        try:
            return await self._drive.content(target.space, target.inner)
        except DriveError as e:
            if e.code == "is_folder":
                raise IsADirectoryError(target.path) from None
            if e.code in ("not_found", "invalid_path"):
                return None
            raise DriveRefused(refusal(e, lexical_path(target.path), folder=target.folder)) from None

    def _few(self, paths: list[str]) -> str:
        names = ", ".join(lexical_path(p) for p in paths[:3])
        return names + (f" and {len(paths) - 3} more" if len(paths) > 3 else "")

    async def _on_disk(self) -> bool:
        return await self._sandbox.sandbox.drive.on_disk() is DriveDisk.ON

    async def _how(self, target: _Target, here: str, copied: str) -> str:
        """How to work on a file the file tools refuse: ``here`` where the
        Drive is on the computer's disk, else ``copied`` after the copy ``la
        drive`` makes, which names a space other than the user's own."""
        if await self._on_disk():
            return here
        get = la_drive(target.folder, "get", shlex.quote(target.inner))
        return f"Copy it into the workspace with `{get}`, {copied}"

    async def _binary(self, target: _Target, entry: Entry) -> DriveRefused:
        how = await self._how(
            target,
            "Open it with code at this same path, which reads it in place, so a large file needs no copy first.",
            "then open it with code.",
        )
        return DriveRefused(
            f"{lexical_path(target.path)} is not text ({entry.content_type or 'binary'}, "
            f"{byte_size(entry.size or 0)}), and Read shows only text, PDFs and images. {how}"
        )

    async def _long_line(self, target: _Target, line: int) -> DriveRefused:
        how = await self._how(
            target,
            "Read it in parts with code, which reads it at this same path.",
            "then read it in parts with code.",
        )
        return DriveRefused(
            f"Line {line} of {lexical_path(target.path)} is longer than Read shows at once "
            f"({MAX_READ_CHARS} characters). {how}"
        )

    async def _too_large(self, target: _Target, size: int) -> DriveRefused:
        how = await self._how(
            target,
            "Change it with code at this same path.",
            f"change it with code, and send it back with `{la_drive(target.folder, 'put')}`.",
        )
        bound = byte_size(_WHOLE_MAX_BYTES)
        return DriveRefused(
            f"{lexical_path(target.path)} is {byte_size(size)}, more than the file tools take whole "
            f"from the Drive ({bound}); Read pages through only its first {bound}. {how}"
        )

    async def _too_deep(self, target: _Target, line: int) -> DriveRefused:
        code = "read that part with code, such as DuckDB or a few lines of Python."
        how = await self._how(target, f"Open it at this same path and {code}", f"then {code}")
        return DriveRefused(
            f"Line {line} of {lexical_path(target.path)} is past the first "
            f"{byte_size(_WHOLE_MAX_BYTES)}, as far into a Drive file as Read goes. {how}"
        )

    async def _text(self, target: _Target, window: tuple[int, int] | None) -> tuple[str, str] | None:
        """The file's text, or only lines ``window`` (offset, limit), with the
        head it is; refuses a file that is not text.

        A file held as text is small and read whole. Anything else is streamed
        and held only from the window's first line, up to ``limit`` lines or
        just past Read's character cap, so Read clips it and says how to go
        on; a whole read refuses past ``_WHOLE_MAX_BYTES`` before reading."""
        found = await self._content(target)
        if found is None:
            return None
        entry, content = found
        if content.is_text:
            text = (await self._drive.read_range(content, 0, content.size)).decode("utf-8")
            if window is not None:
                start, limit = window
                text = "".join(text.splitlines(keepends=True)[start : start + limit])
            return text, content.sha256
        if window is None and content.size > _WHOLE_MAX_BYTES:
            raise await self._too_large(target, content.size)
        start, limit = window if window is not None else (0, None)
        if limit == 0:
            return "", content.sha256
        decoder = codecs.getincrementaldecoder("utf-8")()
        held: list[str] = []
        size = lines = scanned = 0
        skip = start
        first = True
        # A CR that ends a chunk waits for the next, which may open with its LF.
        carry = ""

        def take(part: str) -> bool:
            """Skip ``part`` up to the window, hold the rest; True once held is enough."""
            nonlocal skip, size, lines
            if skip:
                pos = 0
                for end in _LINE_END.finditer(part):
                    pos = end.end()
                    skip -= 1
                    if not skip:
                        break
                part = "" if skip else part[pos:]
            if not part:
                return False
            held.append(part)
            size += len(part)
            lines += sum(1 for _ in _LINE_END.finditer(part))
            return limit is not None and (lines >= limit or size > MAX_READ_CHARS)

        try:
            source = self._drive.stream(content, 0, None)
            async with contextlib.aclosing(source):
                async for chunk in source:
                    if first and b"\x00" in chunk[:_SNIFF_BYTES]:
                        raise await self._binary(target, entry)
                    first = False
                    scanned += len(chunk)
                    part = carry + decoder.decode(chunk)
                    carry = "\r" if part.endswith("\r") else ""
                    if take(part[: len(part) - len(carry)]):
                        break
                    if skip and scanned >= _WHOLE_MAX_BYTES:
                        raise await self._too_deep(target, start + 1)
                else:
                    take(carry + decoder.decode(b"", final=True))
        except UnicodeDecodeError:
            raise await self._binary(target, entry) from None
        except DriveError as e:
            raise DriveRefused(refusal(e, lexical_path(target.path), folder=target.folder)) from None
        text = "".join(held)
        if limit is not None:
            text = text[: MAX_READ_CHARS + 1]
            if len(text) > MAX_READ_CHARS and _LINE_END.search(text, 0, MAX_READ_CHARS) is None:
                raise await self._long_line(target, start + 1)
            text = "".join(text.splitlines(keepends=True)[:limit])
        return text, content.sha256

    async def _read(self, path: str, window: tuple[int, int] | None) -> str | None:
        target = await self._target(path)
        if target is None:
            return None
        # Not under ``_locked``, which keeps an Edit's read and save together:
        # a read saves nothing, and a stale ``_seen`` left by one that raced a
        # save only makes the next save of this file refuse as changed.
        _ctx, run = _this_call(self._call)
        key = (*run, *target.key)
        found = await self._text(target, window)
        if found is None:
            # Gone: a save made now is a new file, not one over what was read.
            self._seen.pop(key, None)
            return None
        text, sha = found
        self._seen[key] = sha
        return text

    async def aread_text(self, file_path: str) -> str | None:
        return await self._read(file_path, None)

    async def aread_range(self, file_path: str, offset: int = 0, limit: int = 2000) -> str | None:
        return await self._read(file_path, (max(0, offset), max(0, limit)))

    async def adownload_file_bytes_capped(
        self, filepath: str, cap: Callable[[bytes], int]
    ) -> bytes | None:
        """The file's bytes for a Read that attaches them (a PDF, an image),
        refusing past ``cap`` of its first bytes, as the sandbox's own
        download does; None where there is no file.

        A Drive comment's picture is read here too, at
        ``.comments/<comment id>/<name>``, and only here: it is no file of a
        space, so nothing lists, searches or writes that folder."""
        folder, inner = self._split(filepath)
        if folder == DRIVE_COMMENTS:
            return await self._comment_picture(filepath, inner, cap)
        target = await self._target(filepath)
        found = None if target is None else await self._content(target)
        if found is None:
            return None
        _entry, content = found
        try:
            head = await self._drive.read_range(content, 0, min(content.size, 8))
            limit = cap(head)
            if content.size > limit:
                raise FileOverCap(limit)
            return await self._drive.read_range(content, 0, content.size)
        except DriveError as e:
            # Bytes the store could not hand over now: a refusal the Read
            # tool words, as a text read's is, not an error that ends the turn.
            raise DriveRefused(refusal(e, lexical_path(filepath), folder=folder or DRIVE_PERSONAL)) from None

    async def _comment_picture(
        self, path: str, inner: str, cap: Callable[[bytes], int]
    ) -> bytes | None:
        # Imported on first use, as ``drive_service`` is.
        from src.server.database.artifacts.comments import comment_picture

        comment_id, _, name = inner.partition("/")
        if not comment_id or not name or "/" in name:
            return None
        try:
            data = await comment_picture(
                user_id=self._user_id, comment_id=comment_id, name=name
            )
        except Exception as e:  # noqa: BLE001 - a refusal the Read tool words
            logger.warning("Comment picture read failed", error_type=e.__class__.__name__)
            raise DriveRefused(
                refusal(DriveError("unavailable", "down"), lexical_path(path))
            ) from None
        if data is None:
            return None
        limit = cap(data[:8])
        if len(data) > limit:
            raise FileOverCap(limit)
        return data

    # -- writes -----------------------------------------------------------

    async def _save(
        self, target: _Target, data: bytes, ctx: CallContext, *, if_match: str | None
    ) -> Entry:
        try:
            return await self._drive.write(
                target.space,
                target.inner,
                data,
                actor=Actor.of_call(ctx, user_id=self._user_id, via="tool", sitting=ctx.sitting),
                if_match=if_match,
            )
        except DriveError as e:
            logger.info("Drive save refused", code=e.code)
            raise DriveRefused(
                refusal(
                    e,
                    lexical_path(target.path),
                    ctx,
                    folder=target.folder,
                    holder=self._holder,
                ),
                e.code,
            ) from None

    async def awrite_text(self, file_path: str, content: str) -> WriteTextResult:
        target = await self._file_target(file_path)
        ctx, run = _this_call(self._call)
        data = content.encode("utf-8")
        key = (*run, *target.key)
        async with self._locked(target):
            # A file this run read is saved only over what it read; one it
            # never read is written as asked, as a Write in a workspace is.
            entry = await self._save(target, data, ctx, if_match=self._seen.get(key))
            if entry.sha256:
                self._seen[key] = entry.sha256
        return {
            "success": True,
            "message": (
                f"Saved {len(data)} bytes to {lexical_path(file_path)} in the Drive "
                f"(version {entry.head_seq})."
            ),
        }

    async def aedit_text(
        self,
        file_path: str,
        old_string: str,
        new_string: str,
        *,
        replace_all: bool = False,
    ) -> EditTextResult:
        shown = lexical_path(file_path)
        if old_string == new_string:
            return {"success": False, "error": "old_string and new_string are identical"}
        try:
            target = await self._file_target(file_path)
            ctx, run = _this_call(self._call)
            if not target.space.writable:
                # Refused before the read: the save would be, and a file too
                # large to edit whole would be refused with advice for a
                # space that changes.
                raise DriveRefused(
                    refusal(read_only(target.space), shown, ctx, folder=target.folder, holder=self._holder),
                    "read_only",
                )
            async with self._locked(target):
                for _ in range(_EDIT_ATTEMPTS):
                    found = await self._text(target, None)
                    if found is None:
                        return {"success": False, "error": f"File not found: {shown}"}
                    text, read = found
                    # Resolved against this attempt's text: a save in between
                    # sends the loop round to read and resolve again.
                    resolution = resolve_edit(text, old_string)
                    occurrences = resolution.occurrences
                    if occurrences == 0:
                        return not_found(f"String not found: {old_string!r}", text=text)
                    if occurrences > 1 and not replace_all:
                        return {
                            "success": False,
                            "error": (
                                f"String appears {occurrences} times. Provide more "
                                "context or set replace_all=True."
                            ),
                        }
                    edited = resolution.apply(text, new_string)
                    try:
                        # Conditional on the text this edit was made to, so a
                        # save by anyone else in between is edited, never
                        # overwritten.
                        entry = await self._save(target, edited.encode("utf-8"), ctx, if_match=read)
                    except DriveRefused as e:
                        if e.code == "changed":
                            continue
                        raise
                    if entry.sha256:
                        self._seen[(*run, *target.key)] = entry.sha256
                    result: EditTextResult = {
                        "success": True,
                        "occurrences": occurrences if replace_all else 1,
                        "size": len(edited),
                        "message": (
                            f"Edited {shown} in the Drive ({occurrences} occurrences replaced)"
                            if replace_all
                            else f"Edited {shown} in the Drive"
                        ),
                    }
                    if resolution.folded:
                        result["folded"] = True
                    return result
        except DriveRefused as e:
            return {"success": False, "error": str(e)}
        except IsADirectoryError:
            return {"success": False, "error": f"{shown} is a folder in the Drive."}
        return {
            "success": False,
            "error": f"{shown} kept changing in the Drive while it was edited; try again.",
        }

    # -- listing and search ----------------------------------------------

    async def _entries(self, path: str) -> list[tuple[Space, str | None, Entry]]:
        """The files at or under ``path``, as (space, the folder they were
        listed under, entry): a file alone, under no folder; a folder's
        subtree; or every space for the Drive's own folder, knowledge bases
        included, under its top (``''``). Never more of the tree than that.

        The Drive's own folder lists the spaces the account shows now, which
        that one read has reached; a space's folder reaches its space alone,
        so a listing in ``personal/`` reads no account."""
        folder, inner = self._split(path.rstrip("/") + "/")
        if folder is None:
            spaces = await self._drive.spaces(self._user_id, "all")
        else:
            spaces = [space] if (space := await self._space(folder)) is not None else []

        async def listed(space: Space) -> list[tuple[Space, str | None, Entry]]:
            under: str | None = ""
            try:
                if inner:
                    entry = await self._drive.stat(space, inner)
                    if entry.kind == "file":
                        entries, under = [entry], None
                    else:
                        entries, under = await self._drive.tree(space, entry.path), entry.path
                else:
                    entries = await self._drive.tree(space)
            except DriveError as e:
                if e.code in ("not_found", "invalid_path", "not_folder"):
                    return []
                raise
            return [(space, under, e) for e in entries if e.kind == "file"]

        # One space at a time: each read holds a database connection, and a
        # Glob from the Drive's root would take one per space at once.
        return [found for space in spaces for found in await listed(space)]

    async def aglob_paths(self, pattern: str, path: str = ".") -> list[str]:
        """The files at or under ``path``, newest first: the composite
        matches the pattern."""
        del pattern
        try:
            found = await self._entries(self.normalize_path(path))
        except Exception as e:  # noqa: BLE001 - the rest of the Glob stands
            logger.warning("Drive listing failed", error_type=e.__class__.__name__)
            raise RouteUnavailable(UNSEARCHED) from e
        found.sort(key=lambda item: item[2].modified_at, reverse=True)
        return [self._absolute(space.folder, e.path) for space, _, e in found]

    async def agrep_rich(
        self,
        pattern: str,
        path: str = ".",
        output_mode: str = "files_with_matches",
        *,
        case_insensitive: bool = False,
        show_line_numbers: bool = True,
        head_limit: int | None = None,
        offset: int = 0,
        searches: Callable[[str], bool] | None = None,
        **_: Any,
    ) -> Any:
        """Search the Drive's text with RE2, as the service pages it.

        Only files the database holds as text are searched; a text file over
        that size is named in a note instead. Context lines and multiline are
        not supported here, as in the other server-held folders.
        """
        search = PageGrep(
            pattern,
            case_insensitive=case_insensitive,
            output_mode=output_mode,
            show_line_numbers=show_line_numbers,
            limit=None if head_limit is None else max(0, offset) + head_limit,
            utf8=True,
        )
        try:
            listed = await self._entries(self.normalize_path(path))
        except Exception as e:  # noqa: BLE001 - said in the answer, not raised
            logger.warning("Drive listing failed", error_type=e.__class__.__name__)
            raise RouteUnavailable(UNSEARCHED) from e
        kept = [
            (space, under, e)
            for space, under, e in listed
            if searches is None or searches(self._absolute(space.folder, e.path))
        ]
        from src.server.services.drive.data_files import is_data_file

        data = sorted(
            self._absolute(s.folder, e.path) for s, _, e in kept if not e.is_text and is_data_file(e.path)
        )
        unsearched = sorted(
            self._absolute(s.folder, e.path)
            for s, _, e in kept
            if not e.is_text and _texty(e) and not is_data_file(e.path)
        )
        # Each space's texts as the service pages them: everything under the
        # folder listed when the walk kept every text file in it, else by id.
        plans: list[tuple[Space, str | None, list[str] | None]] = []
        for name in dict.fromkeys(s.folder for s, _, _ in kept):
            space, under = next((s, u) for s, u, _ in kept if s.folder == name)
            ids = [e.entry_id for s, _, e in kept if s.folder == name and e.is_text]
            listed_texts = sum(1 for s, _, e in listed if s.folder == name and e.is_text)
            whole = under is not None and len(ids) == listed_texts
            plans.append((space, under, None if whole else ids))

        async def in_path_order() -> AsyncIterator[list[tuple[str, bytes]]]:
            # A search that stops at a count must meet files in the order the
            # answer lists them, or each page of results is cut from a
            # different set; the service sends them in id order. Files are
            # fetched a bounded chunk at a time, by path, and each chunk
            # sorted before it is searched. Spaces go by their folder as a
            # path has it, since `team-a-b/` sorts before `team-a/`.
            for space, _, _ in sorted(plans, key=lambda plan: plan[0].folder + "/"):
                texts = sorted(
                    (e for s, _, e in kept if s.folder == space.folder and e.is_text),
                    key=lambda e: e.path,
                )
                for chunk in _by_size(texts, _GREP_CHUNK_BYTES):
                    held: list[tuple[Entry, bytes]] = []
                    source = self._drive.text_pages(space, [e.entry_id for e in chunk])
                    async with contextlib.aclosing(source):
                        async for page in source:
                            held.extend(page)
                    held.sort(key=lambda found: found[0].path)
                    yield [(self._absolute(space.folder, entry.path), data) for entry, data in held]

        async def pages() -> AsyncIterator[list[tuple[str, bytes]]]:
            for space, under, ids in plans:
                if ids == []:
                    continue
                source = self._drive.text_pages(
                    space, ids, under=(under or None) if ids is None else None
                )
                async with contextlib.aclosing(source):
                    async for page in source:
                        yield [(self._absolute(space.folder, entry.path), data) for entry, data in page]

        notes: list[str] = []
        try:
            await search.search(pages() if head_limit is None else in_path_order(), read_ahead=True)
        except Exception as e:  # noqa: BLE001 - what it found stands, with a note
            logger.warning("Drive search stopped", error_type=e.__class__.__name__)
            if not search.found:
                raise RouteUnavailable(UNSEARCHED) from e
            notes.append(STOPPED)
        # The service pages in its own order; the answer reads in path order.
        page = sorted(search.found, key=_grep_path)[max(0, offset) :]
        if unsearched:
            notes.append(
                f"[Grep did not search {len(unsearched)} Drive text file(s) over "
                f"1 MB: {self._few(unsearched)}. Read them to see their contents.]"
            )
        if data:
            notes.append(
                f"[Grep does not search Drive data files ({self._few(data)}); "
                "query them with code if they may hold the match.]"
            )
        return GrepAnswer(page, notes) if notes else page


#: What a file call at the folder memos were read from before the Drive is
#: told. A thread from then can still hold that folder in its context.
MEMOS_ARE_DRIVE_FILES = (
    "The user's memos are files in the Drive, under `.agents/drive/personal/`: "
    "run `la drive memos` to list them."
)


class NothingHere:
    """A folder that holds no file and must not get one: every file call
    there is refused with ``why``, and no search reads it.

    ``.agents/drive/`` is one where the build has no Drive (the feature off,
    or a shared workspace's turn): a write would make a real folder where the
    Drive's link goes, which backups skip, so it is refused in the line
    Bash's guard gives a command there (``drive_refusal``), which ``why`` is
    unless a caller names another."""

    refuses_writes = True
    fixed_names: tuple[str, ...] = ()
    searched_only_inside = True

    def __init__(self, *, root_prefix: str, why: str = DRIVE_NOT_HERE) -> None:
        self._root_prefix = root_prefix if root_prefix.endswith("/") else root_prefix + "/"
        self._why = why

    @property
    def root_prefix(self) -> str:
        return self._root_prefix

    async def aread_text(self, file_path: str) -> str | None:
        raise DriveRefused(self._why)

    async def aread_range(self, file_path: str, offset: int = 0, limit: int = 2000) -> str | None:
        raise DriveRefused(self._why)

    async def adownload_file_bytes_capped(
        self, filepath: str, cap: Callable[[bytes], int]
    ) -> bytes | None:
        # Without it the composite reads the reserved path from the disk.
        raise DriveRefused(self._why)

    async def awrite_text(self, file_path: str, content: str) -> bool:
        raise DriveRefused(self._why)

    async def aedit_text(
        self, file_path: str, old_string: str, new_string: str, *, replace_all: bool = False
    ) -> EditTextResult:
        return {"success": False, "error": self._why}

    async def aglob_paths(self, pattern: str, path: str = ".") -> list[str]:
        return []

    async def agrep_rich(self, pattern: str, path: str = ".", **kwargs: Any) -> list[Any]:
        return []


def _texty(entry: Entry) -> bool:
    ctype = (entry.content_type or "").lower()
    return ctype.startswith("text/") or ctype in (
        "application/json",
        "application/xml",
        "application/x-ndjson",
    )


def _by_size(entries: list[Entry], most: int) -> Iterator[list[Entry]]:
    """``entries`` in runs of at most ``most`` bytes, one file to a run past it."""
    run: list[Entry] = []
    held = 0
    for entry in entries:
        if run and held + (entry.size or 0) > most:
            yield run
            run, held = [], 0
        run.append(entry)
        held += entry.size or 0
    if run:
        yield run


def _grep_path(item: Any) -> str:
    path = getattr(item, "path", None)
    if path is not None:
        return path
    return item[0] if isinstance(item, tuple) else item


def byte_size(n: int) -> str:
    size = float(n)
    for unit in ("bytes", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{int(size)} {unit}" if unit == "bytes" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{n} bytes"
