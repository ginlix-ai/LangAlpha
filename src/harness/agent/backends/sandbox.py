"""Sandbox backend bridging `Sandbox` to deepagents `SandboxBackendProtocol`.

Adapter-extension pattern:
- Conforms to `SandboxBackendProtocol` so deepagents middleware can consume us.
- Extends with langalpha-specific rich methods (added in Phase 3A) that tool
  factories call directly, preserving all Sandbox capabilities without
  squeezing through the narrow protocol surface.

Intentional divergences from the protocol (documented once, enforced everywhere):

- `awrite(path, content, *, overwrite=False)` — default matches protocol
  (create-only). Middleware passes `overwrite=True` explicitly at each callsite.
- `agrep(pattern, ...)` returns regex matches (Sandbox uses `rg` without
  `-F`). The protocol contract is literal. Langalpha agent prompts assume regex.
- Error classification is lossy. Sandbox collapses not-found / decode-failure
  / permission-denied into `None` or `[]`. We use `FileOperationError` literals
  only where Sandbox makes the distinction; fall back to `str(exc)` otherwise.

Sync protocol methods are not implemented here — langalpha is async end-to-end,
and `Sandbox` requires an event loop. Calls fall through to the protocol
base class defaults, which raise `NotImplementedError`.
"""

from __future__ import annotations

import asyncio
import shlex
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any, Callable, cast

import structlog
from deepagents.backends.protocol import (
    EditResult,
    ExecuteResponse,
    FileData,
    FileDownloadResponse,
    FileInfo,
    FileUploadResponse,
    GlobResult,
    GrepMatch,
    GrepResult,
    LsResult,
    ReadResult,
    SandboxBackendProtocol,
    WriteResult,
)

from harness.agent.backends.results import EditTextResult, GrepAnswer
from harness.agent.transcript.store import TranscriptOrigin
from harness.core.paths import langalpha_config_dir
from harness.core.path_fold import on_file_mount, resolve_agent_path
from harness.core.sandbox import Sandbox
from harness.core.sandbox.execution import app_command
from harness.core.sandbox.grep_render import GrepLine
from harness.core.sandbox.jobs.protocol import StoppedJob
from harness.core.sandbox.jobs.runner import (
    Arrival,
    Ended,
    Failed,
    JobContext,
    JobOutcome,
    JobRef,
    JobSpec,
    Running,
)
from harness.core.sandbox.livefs_mount import HistoryFiles, MountHandle, TranscriptReach
from harness.core.sandbox.runtime import PreviewInfo
from harness.core.sandbox.search_found import GlobListing, GrepFound

logger = structlog.get_logger(__name__)

# Type alias for operation callback
OperationCallback = Callable[[dict[str, Any]], None]

# Seconds to wait for the create-only existence pre-check (`test -e`). Generous
# because cold-start sandboxes can take a few seconds to respond on first call.
_FILE_EXISTS_TIMEOUT_SECONDS = 10

# What a search cut at the read cap tells the agent, by what it found.
_TOO_MUCH = "the search printed more than one search brings back"
_CUT_NOTES = {
    "glob": "[The listing stopped after {n} files: {why}, so more files match "
    "than these. Narrow the pattern or pass a subdirectory path.]",
    "files_with_matches": "[The search stopped after {n} files: {why}, so more "
    "files match than these. Narrow the pattern or the path, or add a glob or "
    "type filter.]",
    "count": "[Counts for the first {n} files only: {why}, so more files "
    "match. Narrow the path, or add a glob or type filter.]",
    "content": "[Only the first {n} lines of matches came back: {why}, so the "
    "rest were not read. Narrow the pattern or the path, add a glob or type "
    "filter, or count them with output_mode=\"count\".]",
}


def _glob_answer(listing: GlobListing) -> list[str]:
    """A glob's paths, saying where its listing was cut."""
    if not listing.cut:
        return listing.paths
    note = _CUT_NOTES["glob"].format(n=len(listing.paths), why=_TOO_MUCH)
    return GrepAnswer(listing.paths, [note], cut=True)


def _grep_answer(found: GrepFound, output_mode: str) -> list[Any]:
    """A grep's entries, saying where its output was cut."""
    if found.cut_after is None:
        return found.entries
    note = _CUT_NOTES.get(output_mode, _CUT_NOTES["content"])
    return GrepAnswer(
        found.entries, [note.format(n=found.cut_after, why=_TOO_MUCH)], cut=True
    )


#: What a write or a command answers on a backend that saves nothing.
SAVES_NOTHING = "Nothing can be saved or run on the computer in this conversation."


class SandboxBackend(SandboxBackendProtocol):
    """deepagents backend implementation backed by `Sandbox`."""

    def __init__(
        self,
        sandbox: Sandbox,
        root_dir: str | None = None,
        *,
        virtual_mode: bool = True,
        operation_callback: OperationCallback | None = None,
        preview_owner: str | None = None,
        history: HistoryFiles | None = None,
        transcript_origin: TranscriptOrigin | None = None,
        saves_nothing: bool = False,
    ) -> None:
        """Create a new SandboxBackend.

        Args:
            sandbox: Initialized `Sandbox` instance.
            root_dir: Computer root the store mounts hang off, and the base a
                      relative path resolves against when it is passed
                      explicitly. Defaults to
                      ``sandbox.config.filesystem.working_directory``.
            virtual_mode: If True, treat non-absolute paths as relative to `root_dir`.
            operation_callback: Optional callback invoked on file operations (write, edit).
                                Receives a dict with operation details for persistence/logging.
            preview_owner: Workspace allowed to reuse preview ports started by
                           this backend on a shared computer.
            history: The thread's own transcript, which the host serves this
                     agent in process where what serves the computer's past
                     threads leaves it out; it is then where this agent's
                     transcripts reach its tools.
            transcript_origin: The thread's turns a snapshot fork shows from
                     the chats it was forked from, whose files its transcript
                     pointers name there (``TranscriptReach.origin``).
            saves_nothing: Refuse every write and command, and point at no
                     transcript: a turn whose conversation nobody on this
                     computer may read (``ToolCeiling.saves_nothing``). The
                     agent has no tool that writes there; this holds back
                     what the harness itself would leave, such as an
                     oversized result or an image a summary replaces.
        """
        self.saves_nothing = saves_nothing
        self.sandbox = sandbox
        self._pinned_root = root_dir.rstrip("/") if root_dir else None
        self.root_dir = (root_dir or sandbox.config.filesystem.working_directory).rstrip("/")
        self.virtual_mode = virtual_mode
        self.operation_callback = operation_callback
        self.preview_owner = preview_owner
        self._history = history
        self._transcript_origin = transcript_origin
        logger.debug("Initialized SandboxBackend", root_dir=self.root_dir, virtual_mode=self.virtual_mode)

    @property
    def id(self) -> str:
        """Return a stable identifier for this backend instance."""
        return self.sandbox.sandbox_id or "unknown"

    @property
    def livefs(self) -> MountHandle | None:
        """The file mount serving the sandbox, or None while none does."""
        return self.sandbox.livefs

    @property
    def transcripts(self) -> TranscriptReach | None:
        """Where this agent's transcripts reach its tools, or None while
        nothing serves them."""
        if self.saves_nothing:
            return None
        if self._history is not None:
            reach = TranscriptReach(self._history, shell=False)
        else:
            reach = self.sandbox.transcripts
        if reach is None or self._transcript_origin is None:
            return reach
        return replace(reach, origin=self._transcript_origin)

    async def settled_livefs(
        self, workspace_id: str | None = None
    ) -> MountHandle | None:
        """The mount as a command in ``workspace_id`` finds it, or None when
        it does not serve that folder: its links may still be going in when
        the turn starts, and may not go in at all."""
        mount = self.sandbox.livefs
        if mount is None or not await mount.ready(workspace_id):
            return None
        return self.sandbox.livefs

    async def config_folder(self) -> str | None:
        """LangAlpha's config folder on the machine when the login's config
        home is a custom one, which no fixed spelling names; None otherwise,
        where ``LANGALPHA_CONFIG_SPELLINGS`` names it as ``.config/langalpha``.
        Raises where the machine cannot say, so a command is never let past
        the guard unread."""
        config_home = await self.sandbox.login_config_home()
        return langalpha_config_dir("", config_home) if config_home.startswith("/") else None

    @property
    def workspace_dir(self) -> str:
        """The workspace root a relative agent path resolves against.

        The turn's own folder, or the one this backend was pinned to. Read
        rather than stored so a reconnect that moves the computer root reaches
        it, and read by callers that need the folder a file belongs to rather
        than the machine it sits on.
        """
        if self._pinned_root is not None:
            return self._pinned_root
        return self.sandbox.workspace().workspace

    @property
    def computer_root(self) -> str:
        """The machine root the computer-tier subtrees resolve against.

        Never the pin: the user memory mounts are shared by every
        workspace on the computer, so they keep their machine-root spelling
        even for a backend pinned to one folder.
        """
        return self.sandbox.layout.root

    def _normalize_path(self, path: str) -> str:
        """Normalize a path into an absolute sandbox path.

        The sandbox decides the tier unless a caller pinned a root: one backend
        serves a whole session, so a base fixed at construction would file every
        turn's scratch on the machine root rather than in the workspace that
        produced it, and a relative name that spells a computer subtree (the
        store-backed user mounts) has to keep folding onto the root either way.
        """
        if not self.virtual_mode:
            return path

        if self._pinned_root is None:
            return self.sandbox.normalize_path(path)

        # Same fold as the unpinned path, with the base named instead of
        # resolved: a second implementation here is how a pinned backend
        # once filed a store-backed user path inside the workspace folder,
        # where no store route could see it.
        return resolve_agent_path(
            path,
            workspace=self._pinned_root,
            root=self.sandbox._work_dir,
            allowed=self.sandbox.config.filesystem.allowed_directories,
        )

    def _invoke_operation_callback(self, operation: str, file_path: str, **kwargs: Any) -> None:
        """Invoke the operation callback if configured."""
        if self.operation_callback is None:
            return

        try:
            self.operation_callback({
                "operation": operation,
                "file_path": file_path,
                "timestamp": datetime.now(UTC).isoformat(),
                **kwargs,
            })
        except Exception:
            logger.exception("Failed to invoke operation callback", operation=operation, file_path=file_path)

    async def _areserve_new_file(self, normalized_path: str) -> bool | None:
        """Atomically create an empty file if it does not exist.

        Uses POSIX `set -C` (noclobber) with `>` redirection so the
        create-check and create-empty happen in a single shell roundtrip.
        Concurrent callers racing on the same path both run `set -C; > path`;
        exactly one wins (exit 0) and the others see the winner's empty file
        and fail (exit != 0). This gives us atomic create-only semantics for
        the existence check; the content write that follows is a separate
        roundtrip but any concurrent writer has already failed their own
        reservation and cannot clobber us.

        Returns:
            True if the reservation succeeded (file is now ours to write),
            False if the file already existed (caller should return error),
            None if the bash command failed for any other reason.
        """
        try:
            res = await self.sandbox.execute_bash_command(
                command=f"set -C; > {shlex.quote(normalized_path)}",
                working_dir=self.root_dir,
                timeout=_FILE_EXISTS_TIMEOUT_SECONDS,
            )
        except Exception:
            logger.debug("File reservation failed", path=normalized_path, exc_info=True)
            return None
        exit_code = int(res.get("exit_code") or 0)
        return exit_code == 0 if exit_code in (0, 1) else None

    # ---------------------------------------------------------------------
    # Async protocol methods
    # ---------------------------------------------------------------------

    async def als(self, path: str = ".") -> LsResult:
        """List directory contents as `LsResult`."""
        normalized_path = self._normalize_path(path)
        try:
            entries = await self.sandbox.als_directory(normalized_path)
        except Exception as exc:
            logger.debug("als failed", path=path, error=str(exc))
            return LsResult(error=str(exc))

        file_infos: list[FileInfo] = [
            cast(FileInfo, {
                "path": e.get("path", ""),
                "is_dir": bool(e.get("is_dir", False)),
            })
            for e in entries
        ]
        return LsResult(entries=file_infos)

    async def aread(self, file_path: str, offset: int = 0, limit: int = 2000) -> ReadResult:
        """Read a UTF-8 text file, returning a `ReadResult`.

        Uses `Sandbox.aread_file_range` (server-side sed) to avoid
        downloading the full file when only a slice is requested.
        """
        normalized_path = self._normalize_path(file_path)
        try:
            content = await self.sandbox.aread_file_range(normalized_path, offset, limit)
        except Exception as exc:
            logger.debug("aread failed", path=file_path, error=str(exc))
            return ReadResult(error=str(exc))

        if content is None:
            return ReadResult(error="file_not_found")

        file_data: FileData = cast(FileData, {"content": content, "encoding": "utf-8"})
        return ReadResult(file_data=file_data)

    async def awrite(
        self,
        file_path: str,
        content: str,
        *,
        overwrite: bool = False,
    ) -> WriteResult:
        """Write a file.

        The protocol contract is create-only (error if exists). Langalpha
        middleware legitimately needs to rewrite by-id paths (eviction,
        compaction), so we accept `overwrite: bool = False` with a
        protocol-conformant default. Middleware passes `overwrite=True`
        explicitly at each callsite, making the divergence visible.

        When `overwrite=False`, the existence check is atomic via POSIX
        `set -C` noclobber (see `_areserve_new_file`). The subsequent
        content write is a separate sandbox roundtrip, so a concurrent
        write could leave an empty reservation without content — but it
        cannot cause silent clobbering, since any racing writer loses the
        reservation race and returns "already exists".
        """
        if self.saves_nothing:
            return WriteResult(error=SAVES_NOTHING)
        normalized_path = self._normalize_path(file_path)

        if not overwrite:
            reserved = await self._areserve_new_file(normalized_path)
            if reserved is False:
                return WriteResult(error=f"File '{file_path}' already exists")
            if reserved is None:
                return WriteResult(error=f"Failed to reserve '{normalized_path}'")

        try:
            ok = await self.sandbox.awrite_file_text(normalized_path, content)
        except Exception as exc:
            # A sandbox failure has to come back as a tool error, like every
            # other method here. The large-result eviction middleware writes
            # through this path from *outside* the tool-error middleware, so an
            # exception escaping here is never caught and kills the whole turn.
            logger.exception("Failed to write file", path=normalized_path)
            return WriteResult(error=f"write_failed: {exc}")
        if not ok:
            return WriteResult(error=f"Failed to write to '{normalized_path}'")

        self._invoke_operation_callback(
            "write_file",
            normalized_path,
            line_count=content.count("\n") + 1,
            content=content,
        )
        return WriteResult(path=normalized_path)

    async def aedit(
        self,
        file_path: str,
        old_string: str,
        new_string: str,
        replace_all: bool = False,
    ) -> EditResult:
        """Edit a file by exact-string replacement."""
        if self.saves_nothing:
            return EditResult(error=SAVES_NOTHING)
        normalized_path = self._normalize_path(file_path)
        try:
            result = await self.sandbox.aedit_file_text(
                normalized_path,
                old_string,
                new_string,
                replace_all=replace_all,
            )
        except Exception as exc:
            logger.exception("Failed to edit file", path=normalized_path)
            return EditResult(error=f"edit_failed: {exc}")
        if not result.get("success"):
            return EditResult(error=str(result.get("error", "Edit failed")))

        occurrences = int(result.get("occurrences", 1))
        content = None
        if self.operation_callback:
            try:
                content = await self.sandbox.aread_file_text(normalized_path)
            except Exception:
                # The edit is already committed. Now that a read raises instead
                # of returning None, letting this escape would fail the whole
                # tool call over a snapshot the callback can do without.
                logger.warning(
                    "Could not read back edited file for the operation callback",
                    path=normalized_path,
                )
        self._invoke_operation_callback(
            "edit_file",
            normalized_path,
            occurrences=occurrences,
            replace_all=replace_all,
            old_string=old_string,
            new_string=new_string,
            content=content,
        )
        return EditResult(path=normalized_path, occurrences=occurrences)

    def _parse_grep_matches(self, raw: Any) -> list[GrepMatch]:
        """Parse sandbox grep output into deepagents `GrepMatch` TypedDicts."""
        if not raw:
            return []

        matches: list[GrepMatch] = []
        raw_items: list[Any]
        if isinstance(raw, str):
            raw_items = [line for line in raw.strip().split("\n") if line]
        elif isinstance(raw, list):
            raw_items = raw
        else:
            return []

        for item in raw_items:
            if not item:
                continue
            if isinstance(item, dict):
                matches.append(
                    cast(GrepMatch, {
                        "path": item.get("path", ""),
                        "line": int(item.get("line", 0) or 0),
                        "text": item.get("text", ""),
                    })
                )
                continue

            if isinstance(item, GrepLine):
                # The path is held apart, as it may hold a `:` itself.
                rest = item[len(item.path) + 1 :] if item.named else str(item)
                number, _, text = rest.partition(":")
                if number.isdigit():
                    matches.append(
                        cast(GrepMatch, {"path": item.path, "line": int(number), "text": text})
                    )
                else:
                    matches.append(cast(GrepMatch, {"path": item.path, "line": 0, "text": rest}))
                continue

            if isinstance(item, str) and ":" in item:
                parts = item.split(":", 2)
                if len(parts) >= 3:
                    try:
                        line_no = int(parts[1])
                        text = parts[2]
                    except ValueError:
                        line_no = 0
                        text = ":".join(parts[1:])
                    matches.append(cast(GrepMatch, {"path": parts[0], "line": line_no, "text": text}))
        return matches

    async def agrep(
        self,
        pattern: str,
        path: str | None = None,
        glob: str | None = None,
    ) -> GrepResult:
        """Search file contents.

        **Divergence from protocol**: regex semantics (Sandbox runs `rg`
        without `-F`). Langalpha agent prompts rely on regex throughout;
        conforming to literal-only would break existing behavior. Callers that
        need literal matching can regex-escape their pattern.
        """
        search_path = self._normalize_path(path) if path else self.root_dir
        try:
            raw = await self.sandbox.agrep_content(
                pattern=pattern,
                path=search_path,
                output_mode="content",
                glob=glob,
                show_line_numbers=True,
                folder=self.workspace_dir,
            )
        except Exception as exc:
            logger.debug("agrep failed", pattern=pattern, error=str(exc))
            return GrepResult(error=str(exc))

        return GrepResult(matches=self._parse_grep_matches(raw.entries))

    async def aglob(self, pattern: str, path: str = "/") -> GlobResult:
        """Return files matching `pattern` under `path`."""
        normalized_path = self._normalize_path(path)
        try:
            listing = await self.sandbox.aglob_files(
                pattern, normalized_path, hide_history=True
            )
        except Exception as exc:
            logger.debug("aglob failed", pattern=pattern, error=str(exc))
            return GlobResult(error=str(exc))

        file_infos: list[FileInfo] = [cast(FileInfo, {"path": fp}) for fp in listing.paths]
        return GlobResult(matches=file_infos)

    async def adownload_files(self, paths: list[str]) -> list[FileDownloadResponse]:
        """Batch-download files from the sandbox."""

        async def _download_one(p: str) -> FileDownloadResponse:
            normalized = self._normalize_path(p)
            try:
                content = await self.sandbox.adownload_file_bytes(normalized)
                if content is None:
                    return FileDownloadResponse(path=p, error="file_not_found")
                return FileDownloadResponse(path=p, content=content)
            except Exception as exc:
                # Never report a sandbox failure as file_not_found: the agent
                # reads that as "this file does not exist" and moves on, quietly
                # building on missing data instead of retrying.
                logger.exception("Failed to download file", path=p)
                return FileDownloadResponse(path=p, error=f"read_failed: {exc}")

        return await asyncio.gather(*[_download_one(p) for p in paths])

    async def aupload_files(self, files: list[tuple[str, bytes]]) -> list[FileUploadResponse]:
        """Batch-upload files to the sandbox."""
        if self.saves_nothing:
            return [FileUploadResponse(path=path, error=SAVES_NOTHING) for path, _ in files]

        async def _upload_one(path: str, content: bytes) -> FileUploadResponse:
            normalized = self._normalize_path(path)
            try:
                ok = await self.sandbox.aupload_file_bytes(normalized, content)
                if ok:
                    return FileUploadResponse(path=path)
                return FileUploadResponse(path=path, error="permission_denied")
            except Exception as exc:
                # Mirrors the download path: never report a sandbox failure as a
                # per-path verdict. "permission_denied" reads to the agent as
                # "this path is not writable", so it stops trying instead of
                # retrying something that was only ever temporarily unreachable.
                logger.exception("Failed to upload file", path=path)
                return FileUploadResponse(path=path, error=f"write_failed: {exc}")

        return await asyncio.gather(*[_upload_one(p, c) for p, c in files])

    async def adownload_file_bytes_capped(
        self, filepath: str, cap: Callable[[bytes], int]
    ) -> bytes | None:
        return await self.sandbox.adownload_file_bytes_capped(self.normalize_path(filepath), cap)

    async def aexecute(self, command: str, *, timeout: int | None = None) -> ExecuteResponse:
        """Execute a shell command in the sandbox.

        `timeout=None` uses Sandbox's built-in default (60s); we omit the
        kwarg rather than passing `None` since `execute_bash_command` expects
        `int`, not `int | None`.
        """
        if self.saves_nothing:
            return ExecuteResponse(output=SAVES_NOTHING, exit_code=1, truncated=False)
        kwargs: dict[str, Any] = {"command": command, "working_dir": self.root_dir}
        if timeout is not None:
            kwargs["timeout"] = timeout

        try:
            res = await self.sandbox.execute_bash_command(**kwargs)
            output = (res.get("stdout") or "") + (res.get("stderr") or "")
            exit_code = int(res.get("exit_code") or 0)
            truncated = res.get("stdout_truncated") is True
            return ExecuteResponse(output=output, exit_code=exit_code, truncated=truncated)
        except Exception as e:
            logger.exception("Failed to execute command")
            return ExecuteResponse(output=str(e), exit_code=1, truncated=False)

    # ---------------------------------------------------------------------
    # Langalpha-specific rich methods (not part of SandboxBackendProtocol).
    #
    # Tool factories call these directly to preserve Sandbox features the
    # protocol's minimal surface doesn't expose (rich grep options, Bash and
    # code jobs, path helpers, preview URL). Middleware
    # only uses the protocol methods above. All rich methods are thin
    # passthroughs — this class is an adapter, not an interface redesign.
    # ---------------------------------------------------------------------

    # --- Path helpers (sync, pure delegation) ---

    def normalize_path(self, path: str) -> str:
        """Convert a virtual/relative path to an absolute sandbox path.

        Honors a pinned root like the file ops that resolve privately; the
        text reads and writes go through here, and a pinned backend reading
        from the ambient tier while it writes to its pin misses its own files.
        """
        return self._normalize_path(path)

    def virtualize_path(self, path: str) -> str:
        """Strip the working-directory prefix to produce an agent-visible path."""
        return self.sandbox.virtualize_path(path)

    def validate_path(self, path: str) -> bool:
        """Return True if `path` is within the allowed directories."""
        return self.sandbox.validate_path(path)

    # --- Sandbox properties ---

    @property
    def filesystem_config(self) -> Any:
        """Return the sandbox's filesystem config (allowed dirs, working dir, validation flag)."""
        return self.sandbox.config.filesystem

    @property
    def sandbox_id(self) -> str | None:
        """Return the raw sandbox ID attribute (may be None if not yet initialized)."""
        return self.sandbox.sandbox_id

    @property
    def provider(self) -> str:
        """The kind of sandbox this is (daytona, e2b, docker), fixed for its life."""
        return self.sandbox.config.sandbox.provider

    @property
    def channel(self) -> str:
        """How a call reaches the machine, as tool traces name it."""
        return self.sandbox.channel

    def channel_for(self, path: str) -> str:
        """The channel a file call on ``path`` takes: ``fuse`` where the file
        mount serves it, whose daemon answers from the server, else the
        machine's own."""
        if self.livefs is not None and on_file_mount(
            self.normalize_path(path), self.sandbox.workspace()
        ):
            return "fuse"
        return self.channel

    @property
    def skills_manifest(self) -> dict[str, Any] | None:
        """Return the sandbox's skills manifest, if loaded."""
        return self.sandbox.skills_manifest

    # --- File ops (rich, native Sandbox return types) ---

    async def aread_range(
        self, file_path: str, offset: int = 0, limit: int = 2000
    ) -> str | None:
        """Read a line range server-side via sed. Returns `None` if file missing."""
        normalized = self.normalize_path(file_path)
        return await self.sandbox.aread_file_range(normalized, offset, limit)

    async def aread_text(self, file_path: str) -> str | None:
        """Read a full file as UTF-8 text. Returns `None` on not-found / decode failure."""
        normalized = self.normalize_path(file_path)
        return await self.sandbox.aread_file_text(normalized)

    async def awrite_text(self, file_path: str, content: str) -> bool:
        """Write UTF-8 text to a file (overwrite). Returns True on success."""
        if self.saves_nothing:
            return False
        normalized = self.normalize_path(file_path)
        return await self.sandbox.awrite_file_text(normalized, content)

    async def aedit_text(
        self,
        file_path: str,
        old_string: str,
        new_string: str,
        *,
        replace_all: bool = False,
    ) -> EditTextResult:
        """Edit by exact-string replacement. Returns Sandbox's raw result dict."""
        if self.saves_nothing:
            return {"success": False, "error": SAVES_NOTHING}
        normalized = self.normalize_path(file_path)
        return await self.sandbox.aedit_file_text(
            normalized, old_string, new_string, replace_all=replace_all
        )

    # --- Search (rich options) ---

    async def agrep_rich(
        self,
        pattern: str,
        path: str = ".",
        output_mode: str = "files_with_matches",
        glob: str | None = None,
        type: str | None = None,  # noqa: A002 — matches ripgrep's --type flag
        *,
        case_insensitive: bool = False,
        show_line_numbers: bool = True,
        lines_after: int | None = None,
        lines_before: int | None = None,
        lines_context: int | None = None,
        multiline: bool = False,
        head_limit: int | None = None,
        offset: int = 0,
    ) -> Any:
        """Search with all Sandbox grep options (output_mode, type, context, pagination).

        Used by the Grep tool to preserve its full feature set. The
        protocol-surface `agrep` above is a thin adapter that only exposes
        (pattern, path, glob) per the deepagents contract. rg runs from this
        backend's folder, which the composite matches a filter from as well.
        """
        found = await self.sandbox.agrep_content(
            pattern=pattern,
            path=path,
            output_mode=output_mode,
            glob=glob,
            type=type,
            case_insensitive=case_insensitive,
            show_line_numbers=show_line_numbers,
            lines_after=lines_after,
            lines_before=lines_before,
            lines_context=lines_context,
            multiline=multiline,
            head_limit=head_limit,
            offset=offset,
            folder=self.workspace_dir,
        )
        return _grep_answer(found, output_mode)

    async def aglob_paths(self, pattern: str, path: str = ".") -> list[str]:
        """Return glob matches as a flat list of paths, a ``GrepAnswer``
        saying so where the listing was cut."""
        return _glob_answer(await self.sandbox.aglob_files(pattern, path, hide_history=True))

    # --- Detached jobs (Bash and ExecuteCode that can outlast their call) ---

    async def start_bash_job(
        self,
        command: str,
        *,
        working_dir: str | None = None,
        wait_s: float | None,
        context: JobContext = JobContext(),
        until: Arrival | None = None,
    ) -> JobOutcome:
        """Start a bash command as a job; wait up to ``wait_s`` (None: until it
        ends), or until ``until`` says something arrived."""
        return await self.sandbox.start_bash_job(
            command,
            working_dir=working_dir,
            wait_s=wait_s,
            context=context,
            until=until,
        )

    async def run_foreground(self, spec: JobSpec, timeout: int) -> Ended | Failed:
        """Run a command whose job could not be set up in the foreground."""
        return await self.sandbox.run_foreground(spec, timeout)

    async def start_code_job(
        self,
        code: str,
        *,
        wait_s: float | None,
        context: JobContext = JobContext(),
        until: Arrival | None = None,
    ) -> JobOutcome:
        """Start Python code as a job; wait up to ``wait_s`` (None: until it
        ends), or until ``until`` says something arrived."""
        return await self.sandbox.start_code_job(
            code,
            wait_s=wait_s,
            context=context,
            until=until,
        )

    async def continue_job(
        self, outcome: Running, wait_s: float | None, *, until: Arrival | None = None
    ) -> JobOutcome:
        """Keep waiting on a job a start returned still running."""
        return await self.sandbox.continue_job(outcome, wait_s, until=until)

    async def watch_job(self, outcome: Running) -> None:
        """Return once a job is no longer running, leaving its end unread."""
        await self.sandbox.watch_job(outcome)

    async def read_ended_job(self, outcome: Running) -> JobOutcome:
        """Read a job a stop found already ended; a failed read raises."""
        return await self.sandbox.read_ended_job(outcome)

    async def stop_job(self, ref: JobRef, *, discard: bool = False) -> bool:
        """End a job's process group; True if it was running."""
        return await self.sandbox.stop_job(ref, discard=discard)

    async def stop_job_with_trace(self, outcome: Running) -> StoppedJob:
        """End a job's process group and read its MCP trace in the same call."""
        return await self.sandbox.stop_job_with_trace(outcome)

    # --- File transfer (single-file helpers used by ShowWidget) ---

    async def adownload_file_bytes(self, file_path: str) -> bytes | None:
        """Download a single file's bytes. Returns `None` on not-found."""
        normalized = self.normalize_path(file_path)
        return await self.sandbox.adownload_file_bytes(normalized)

    # --- Preview URL (Daytona proxy) ---

    async def astart_preview_url(
        self,
        command: str,
        port: int,
        *,
        expires_in: int = 3600,
        startup_timeout: float = 10.0,
    ) -> PreviewInfo:
        """Start a server command in the sandbox and return a signed preview URL."""
        kwargs: dict[str, Any] = {
            "expires_in": expires_in,
            "startup_timeout": startup_timeout,
        }
        if self.preview_owner is not None:
            kwargs["owner"] = self.preview_owner
        return await self.sandbox.start_and_get_preview_url(
            app_command(self.sandbox.workspace(), command),
            port,
            **kwargs,
        )
