"""The runtime half of the Daytona provider: one SDK sandbox behind ``SandboxRuntime``."""

import asyncio
import shlex
from collections.abc import AsyncIterator, Sequence
from typing import Any

import structlog
from daytona.v0 import (
    DaytonaError,
    DaytonaNotFoundError,
    FileUpload,
    SessionExecuteRequest,
)

from src.utils.refusals import refused

from harness.core.paths import DEFAULT_SANDBOX_ROOT
from harness.core.sandbox.providers._daytona_calls import CALL_TIMEOUT_S
from harness.core.sandbox.providers._daytona_exec import (
    exec_capped,
    session_command_logs_capped,
)
from harness.core.sandbox.providers._daytona_stream import open_daytona_stream
from harness.core.sandbox.runtime import (
    ExecResult,
    PreviewInfo,
    READ_OUTPUT_CAP,
    RuntimeState,
    SandboxGoneError,
    SandboxRuntime,
    SessionCommandResult,
    SessionState,
    StreamProcess,
)

logger = structlog.get_logger(__name__)

# Mapping from Daytona SDK state strings to RuntimeState enum.
_STATE_MAP: dict[str, RuntimeState] = {
    "started": RuntimeState.RUNNING,
    "running": RuntimeState.RUNNING,
    "stopped": RuntimeState.STOPPED,
    "starting": RuntimeState.STARTING,
    # An archive being brought back. A second start during it answers 409
    # "state change in progress", so it has to wait like any other boot.
    "restoring": RuntimeState.STARTING,
    "stopping": RuntimeState.STOPPING,
    "archived": RuntimeState.ARCHIVED,
    # Its own state, not an error: a stop of it answers 409, and a start that
    # lands after the container is gone errors the sandbox beyond recovery.
    "archiving": RuntimeState.ARCHIVING,
    "error": RuntimeState.ERROR,
}
# What a reconnect reads a state as. Over the map, the steps of a boot on a
# runner that has to fetch or build the image first: read as error, they sent
# a start into a boot already under way, which Daytona refuses (409) on every
# open until the boot ends. The usage ledger keeps reading them through the
# map alone, as deciding nothing (``_ALLOCATION_STATES``).
_RUNTIME_STATES: dict[str, RuntimeState] = {
    **_STATE_MAP,
    **dict.fromkeys(
        ("creating", "pulling_snapshot", "pending_build", "building_snapshot", "resuming"),
        RuntimeState.STARTING,
    ),
}


def _raw_state(sandbox: Any) -> str | None:
    state = getattr(sandbox, "state", None)
    if state is None:
        return None
    return state.value if hasattr(state, "value") else str(state)


# Override the SDK's 30-min default so a hung toolbox connection surfaces
# as a transient error within the _runtime_call retry envelope.
_FS_TIMEOUT_S = 60
# A streamed download is paced by the client that receives it, so it gets far
# longer than a whole-file read; a client that stops reading ends it sooner.
_STREAM_TIMEOUT_S = 60 * 60
# Session command ids a runtime keeps; past it the oldest go, and a poll of
# one of those reads its status first again.
_COMMAND_IDS_KEPT = 256


class DaytonaRuntime(SandboxRuntime):
    """Runtime that delegates to a Daytona SDK sandbox object."""

    read_output_cap = READ_OUTPUT_CAP

    def __init__(
        self,
        sdk_sandbox: Any,
        *,
        snapshot_name: str | None = None,
        default_working_dir: str = DEFAULT_SANDBOX_ROOT,
        client_owner: object = None,
    ) -> None:
        self._sandbox = sdk_sandbox
        # The provider whose SDK client the sandbox object talks through. It
        # closes that client once it is collected, so a runtime still at work
        # (a toolset converge outliving its session) keeps it alive.
        self._client_owner = client_owner
        self._working_dir: str | None = None
        self._default_working_dir = default_working_dir
        self.snapshot_name: str | None = snapshot_name
        # Session id to the id of the last command this runtime started or saw
        # there. Both are random and never reused, and the status read beside
        # it on every poll decides whether it still names the latest command.
        self._command_ids: dict[str, str] = {}

    # -- Properties --

    @property
    def id(self) -> str:
        return self._sandbox.id

    @property
    def proxy_domain(self) -> str | None:
        from urllib.parse import urlparse

        url = getattr(self._sandbox, "toolbox_proxy_url", None)
        if not url:
            return None
        return urlparse(url).hostname

    @property
    def image_prebuilt(self) -> bool:
        return self.snapshot_name is not None

    @property
    def working_dir(self) -> str:
        """Return cached working dir, or Daytona default if not yet fetched."""
        return self._working_dir or self._default_working_dir

    async def fetch_working_dir(self) -> str:
        """Fetch and cache the sandbox working directory (must be awaited).

        When a snapshot is in use, prefers the configured default_working_dir
        (/home/workspace) over the SDK result, which may return the Daytona
        user's home (/home/daytona).  Without a snapshot the SDK-reported
        directory is authoritative.
        """
        if self._working_dir is None:
            if self.snapshot_name and self._default_working_dir:
                self._working_dir = self._default_working_dir
            else:
                async with asyncio.timeout(CALL_TIMEOUT_S):
                    self._working_dir = await self._sandbox.get_work_dir()
        return self._working_dir

    # -- Lifecycle --

    async def start(self, timeout: int = 120) -> None:
        await self._sandbox.start(timeout=timeout)

    async def recover_from_error(self, timeout: int = 120) -> None:
        # Every state the map does not list reads as error, and ``recoverable``
        # is False on any healthy sandbox, including one an earlier attempt of
        # this call already recovered. Only a raw ``error`` carries a verdict,
        # and Daytona refuses both start and recover on one it will not recover.
        state = _raw_state(self._sandbox)
        if state == "started":
            return
        recoverable = getattr(self._sandbox, "recoverable", None)
        if state != "error" or recoverable is None:
            await self.start(timeout=timeout)
        elif recoverable:
            await self._sandbox.recover(timeout=timeout)
        else:
            # The reason stays out of the message, which classifiers scan for words.
            logger.warning(
                "Daytona will not recover errored sandbox",
                sandbox_id=self.id,
                reason=getattr(self._sandbox, "error_reason", None),
            )
            raise SandboxGoneError(self.id, "errored and not recoverable")

    async def stop(self, timeout: int = 120, *, force: bool = False) -> None:
        await self._sandbox.stop(timeout=timeout, force=force)

    async def delete(self) -> None:
        await self._sandbox.delete()

    updates_env = True

    async def update_env(
        self, env: dict[str, str], *, unset: Sequence[str] = ()
    ) -> None:
        """Update the daemon environment inherited by newly spawned processes."""
        async with asyncio.timeout(CALL_TIMEOUT_S):
            await self._sandbox.update_env(env, unset=list(unset))

    async def update_secrets(self, secrets: dict[str, str]) -> None:
        """Replace the complete set of Daytona Secret mounts."""
        async with asyncio.timeout(CALL_TIMEOUT_S):
            await self._sandbox.update_secrets(secrets)

    async def get_state(self) -> RuntimeState:
        return _RUNTIME_STATES.get(_raw_state(self._sandbox), RuntimeState.ERROR)

    async def refresh_state(self) -> RuntimeState:
        await self._sandbox.refresh_data(request_timeout=CALL_TIMEOUT_S)
        return await self.get_state()

    # -- Execution --

    async def exec(
        self, command: str, timeout: int = 60, *, env: dict[str, str] | None = None
    ) -> ExecResult:
        # Commands here already run as root, so exec_as_root keeps the default.
        # The output is stdout and stderr together, as the toolbox has no
        # separate stderr, read and cut at the cap as it arrives.
        return self._note_cut(
            await exec_capped(self._sandbox.process, command, env=env, timeout=timeout),
            self.exec_output_cap,
        )

    async def exec_read(self, command: str, timeout: int = 60) -> ExecResult:
        return self._note_cut(
            await exec_capped(
                self._sandbox.process, command, timeout=timeout, cap=READ_OUTPUT_CAP
            ),
            READ_OUTPUT_CAP,
        )

    def _note_cut(self, result: ExecResult, cap: int) -> ExecResult:
        if result.stdout_truncated:
            refused(
                logger,
                "sandbox.output_cap",
                "Daytona sandbox %s: a command's output passed the %d-byte cap; only "
                "its head was kept",
                self.id,
                cap,
                key=self.id,
            )
        return result

    async def open_stream(self, command: str, *, keep_awake: bool = True) -> StreamProcess:
        return await open_daytona_stream(self, command, keep_awake=keep_awake)

    # -- File I/O --

    async def upload_file(self, content: bytes, dest_path: str) -> None:
        await self._sandbox.fs.upload_file(content, dest_path, timeout=_FS_TIMEOUT_S)

    async def upload_files(self, files: list[tuple[bytes | str, str]]) -> None:
        batch = [FileUpload(source=src, destination=dst) for src, dst in files]
        await self._sandbox.fs.upload_files(batch, timeout=_FS_TIMEOUT_S)

    async def download_file_stream(self, path: str) -> AsyncIterator[bytes]:
        stream = await self._sandbox.fs.download_file_stream(
            path, timeout=_STREAM_TIMEOUT_S
        )
        try:
            async for chunk in stream:
                yield chunk
        except DaytonaError as e:
            # The SDK fails a file with no bytes rather than ending: its part
            # carries no data. The sandbox's word settles it, since an empty
            # answer holds nothing; unanswered, the failure stands.
            if "No file data received" not in str(e):
                raise
            target = shlex.quote(path)
            try:
                empty = await self.exec(f"[ -f {target} ] && [ ! -s {target} ]", timeout=15)
            except Exception:
                raise e from None
            if empty.exit_code != 0:
                raise
        finally:
            # Closes the SDK's connection when the reader stops early.
            aclose = getattr(stream, "aclose", None)
            if aclose is not None:
                await aclose()

    async def list_files(self, directory: str) -> list[dict[str, Any]]:
        result = await self._sandbox.fs.list_files(
            directory, request_timeout=CALL_TIMEOUT_S
        )
        # SDK returns a list of file-info objects; normalize to dicts.
        if result and hasattr(result[0], "__dict__"):
            return [vars(f) for f in result]
        return result

    # -- Sessions (background processes) --

    async def create_session(self, session_id: str) -> None:
        await self._sandbox.process.create_session(
            session_id, request_timeout=CALL_TIMEOUT_S
        )

    async def session_execute(self, session_id: str, command: str) -> str:
        req = SessionExecuteRequest(command=command, run_async=True)
        # A client-side bound only (the SDK waits timeout + 5), so the
        # detached command runs on past it.
        result = await self._sandbox.process.execute_session_command(
            session_id, req, timeout=CALL_TIMEOUT_S
        )
        self._remember_command(session_id, result.cmd_id)
        return result.cmd_id

    async def session_command_logs(
        self, session_id: str, command_id: str
    ) -> SessionCommandResult:
        cmd, logs = await asyncio.gather(
            self._sandbox.process.get_session_command(
                session_id, command_id, request_timeout=CALL_TIMEOUT_S
            ),
            session_command_logs_capped(
                self._sandbox.process, session_id, command_id, request_timeout=CALL_TIMEOUT_S
            ),
        )
        return SessionCommandResult(
            cmd_id=command_id,
            exit_code=cmd.exit_code,
            stdout=logs.stdout or "",
            stderr=logs.stderr or "",
        )

    def _remember_command(self, session_id: str, command_id: str | None) -> None:
        if not command_id:
            return
        self._command_ids.pop(session_id, None)
        self._command_ids[session_id] = command_id
        if len(self._command_ids) > _COMMAND_IDS_KEPT:
            del self._command_ids[next(iter(self._command_ids))]

    async def session_logs(self, session_id: str) -> SessionCommandResult | None:
        process = self._sandbox.process
        known = self._command_ids.get(session_id)
        # A command's logs are read by its id, which the status read names.
        # When this runtime knows it already, the two reads go out together,
        # and the status still decides which command's logs are returned.
        reads = [process.get_session(session_id, request_timeout=CALL_TIMEOUT_S)]
        if known is not None:
            reads.append(
                session_command_logs_capped(
                    process, session_id, known, request_timeout=CALL_TIMEOUT_S
                )
            )
        session, *early = await asyncio.gather(*reads, return_exceptions=True)
        if isinstance(session, DaytonaNotFoundError):
            self._command_ids.pop(session_id, None)
            return None
        if isinstance(session, BaseException):
            raise session
        if not session.commands:
            return None
        command = session.commands[-1]
        self._remember_command(session_id, command.id)
        logs = early[0] if early and command.id == known else None
        # Logs read alongside a finished status may predate the last output
        # its command wrote, so those are read again, after it.
        if logs is None or isinstance(logs, BaseException) or command.exit_code is not None:
            try:
                logs = await session_command_logs_capped(
                    process, session_id, command.id, request_timeout=CALL_TIMEOUT_S
                )
            except DaytonaNotFoundError:
                # Deleted since its status was read, by whoever read it first.
                self._command_ids.pop(session_id, None)
                return None
        return SessionCommandResult(
            cmd_id=command.id,
            exit_code=command.exit_code,
            stdout=logs.stdout or "",
            stderr=logs.stderr or "",
        )

    async def list_sessions(self) -> list[SessionState]:
        sessions = await self._sandbox.process.list_sessions(
            request_timeout=CALL_TIMEOUT_S
        )
        # A session with no command yet is one a launch is about to use, so
        # it counts as running and eviction leaves it alone.
        return [
            SessionState(
                session_id=s.session_id,
                running=not s.commands or any(c.exit_code is None for c in s.commands),
            )
            for s in sessions
        ]

    async def delete_session(self, session_id: str) -> None:
        self._command_ids.pop(session_id, None)
        try:
            await self._sandbox.process.delete_session(
                session_id, request_timeout=CALL_TIMEOUT_S
            )
        except DaytonaNotFoundError as exc:
            raise FileNotFoundError(f"No session {session_id}") from exc

    # -- Preview URLs --

    async def get_preview_url(self, port: int, expires_in: int = 3600) -> PreviewInfo:
        """Get a signed preview URL for a service running on the given port.

        Daytona returns the base URL and token separately. For iframe use the
        token must be embedded as a query parameter since iframes cannot set
        custom headers.
        """
        result = await self._sandbox.create_signed_preview_url(
            port, expires_in, request_timeout=CALL_TIMEOUT_S
        )
        url = result.url
        # Embed token in URL if not already present (required for iframe access)
        if result.token and "token=" not in url:
            sep = "&" if "?" in url else "?"
            url = f"{url}{sep}token={result.token}"
        return PreviewInfo(url=url, token=result.token)

    async def get_preview_link(self, port: int) -> PreviewInfo:
        """Get a standard (non-signed) preview URL with header-based auth token."""
        result = await self._sandbox.get_preview_link(
            port, request_timeout=CALL_TIMEOUT_S
        )
        return PreviewInfo(
            url=result.url,
            token=result.token,
            auth_headers={"X-Daytona-Preview-Token": result.token},
        )

    # -- Capabilities & metadata --

    archives = True

    async def archive(self) -> None:
        await self._sandbox.archive(request_timeout=CALL_TIMEOUT_S)

    autostops = True

    async def set_autostop_interval(self, minutes: int) -> None:
        """Set the idle auto-stop interval in minutes (0 disables auto-stop)."""
        await self._sandbox.set_autostop_interval(
            minutes, request_timeout=CALL_TIMEOUT_S
        )

    async def get_metadata(self) -> dict[str, Any]:
        meta: dict[str, Any] = {
            "id": self.id,
            "working_dir": self.working_dir,
        }
        for attr in (
            "cpu",
            "memory",
            "disk",
            "gpu",
            "created_at",
            "auto_stop_interval",
        ):
            val = getattr(self._sandbox, attr, None)
            if val is not None:
                meta[attr] = val
        state = getattr(self._sandbox, "state", None)
        if state is not None:
            meta["state"] = state.value if hasattr(state, "value") else str(state)
        return meta

    @property
    def raw(self) -> Any:
        """Access the underlying Daytona SDK sandbox object.

        Escape hatch for callers that need SDK-specific functionality
        not yet surfaced through the runtime interface.
        """
        return self._sandbox
