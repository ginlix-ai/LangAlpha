"""The runtime half of the ``daytona_v2`` provider: one microVM of Daytona's
second platform behind ``SandboxRuntime``.

A stop here is a pause: the computer keeps its memory and processes and comes
back in under a second. Daytona bills the memory a paused computer holds, so
past ``keep_memory_hours`` the server stops it for good (``release_memory``),
after which only its disk is kept.
"""

from __future__ import annotations

import asyncio
import contextlib
import shlex
import time
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from typing import Any

import httpx
import structlog
from daytona.v2.errors import (
    ConflictError,
    NotFoundError,
    QueueTimeoutError,
    SandboxTerminalStateError,
)

from src.utils.refusals import refused

from harness.core.paths import DEFAULT_SANDBOX_ROOT, SandboxLayout
from harness.core.sandbox.browser_runtime.protocol import CHROME_POLICY_FILE
from harness.core.sandbox.providers._client_lifetime import shielded
from harness.core.sandbox.providers._daytona_v2_client import (
    CALL_TIMEOUT_S,
    DaytonaV2Connection,
)
from harness.core.sandbox.providers._daytona_v2_exec import open_v2_stream, run_capped
from harness.core.sandbox.providers._exec_sessions import ExecSessionRuntime
from harness.core.sandbox.providers.daytona_v2_secrets import (
    PLACEHOLDER_PATTERN,
    attachments,
)
from harness.core.sandbox.runtime import (
    READ_OUTPUT_CAP,
    ExecResult,
    PreviewInfo,
    RuntimeState,
    SandboxGoneError,
    SandboxTransientError,
    StreamProcess,
)

logger = structlog.get_logger(__name__)

STATES: dict[str, RuntimeState] = {
    "queued": RuntimeState.STARTING,
    "creating": RuntimeState.STARTING,
    "starting": RuntimeState.STARTING,
    "started": RuntimeState.RUNNING,
    "pausing": RuntimeState.STOPPING,
    "paused": RuntimeState.STOPPED,
    "stopping": RuntimeState.STOPPING,
    "stopped": RuntimeState.STOPPED,
}
GONE_STATES = frozenset({"destroying", "destroyed"})

# The state each transition ends in, and how long a plain read may go on showing
# the transition after the call that made it was told it is done.
_ENDS_IN = {
    "queued": "started",
    "creating": "started",
    "starting": "started",
    "pausing": "paused",
    "stopping": "stopped",
}
_READ_LAG_S = 15.0

# vCPU a core counts as: Daytona sizes this platform in physical cores.
VCPU_PER_CORE = 2
# The header a port's plain URL needs.
PREVIEW_TOKEN_HEADER = "X-Daytona-Preview-Token"
# The longest a signed link may last.
_LONGEST_LINK_S = 7 * 24 * 3600
# A file's signed URL is used at once, by this process.
_FILE_URL_S = 300
# One request of an ``upload_files``; a file larger than this goes on its own.
_UPLOAD_BATCH_BYTES = 32 * 1024 * 1024
# The stop's one exec that ends the computer's jobs before the pause: a TERM
# grace of 3 s, and the round trip.
_END_JOBS_TIMEOUT_S = 30
# How long new Secrets may take to reach the sandbox's new processes.
_SECRETS_APPLY_S = 60
# A sandbox holding Secrets reaches every HTTPS site through Daytona's proxy,
# which signs for them with a certificate of the host's own. Daytona names it in
# the env most tools read; Chrome, apt over HTTPS and whatever runs without that
# env need it in the system's store and Chrome's policy. ``done`` is the one all
# of that was last finished with. ``replaced`` says the sandbox came back on
# another host, under programs that read the last one's as they started.
_TRUST_EGRESS_CA_SH = f"""
ca=/etc/rlp/ca.pem; kept=/usr/local/share/ca-certificates/daytona-egress.crt
done=/var/lib/daytona-egress.done
policy={shlex.quote(CHROME_POLICY_FILE.rpartition("/")[0])}/daytona-egress.json
[ -f "$ca" ] || exit 0
cmp -s "$ca" "$done" && exit 0
[ -f "$done" ] && was=replaced
set -e
mkdir -p "${{policy%/*}}" "${{kept%/*}}"
awk 'BEGIN {{ printf "{{\\"CACertificates\\":[" }}
  /BEGIN CERT/ {{ printf "%s\\"", (n++ ? "," : ""); next }}
  /END CERT/ {{ printf "\\""; next }}
  {{ printf "%s", $0 }}
  END {{ print "]}}" }}' "$ca" > "$policy.new"
chmod 644 "$policy.new"; mv "$policy.new" "$policy"
cp "$ca" "$kept"; chmod 644 "$kept"
update-ca-certificates >/dev/null
cp "$ca" "$done"
echo "$was"
"""


def idle_policy(minutes: int | None, *, default_s: int, action: str) -> dict[str, Any]:
    """The idle half of a lifecycle policy. ``None`` takes the default; 0 turns
    the timer off, which Daytona spells -1 and takes with no action."""
    seconds = default_s if minutes is None else minutes * 60
    if not seconds:
        return {"idle_expiry_seconds": -1}
    return {"idle_expiry_seconds": max(60, seconds), "on_idle_timeout": action}


class DaytonaV2Runtime(ExecSessionRuntime):
    """Runtime over one sandbox. Nothing here starts a stopped one but
    ``start``: a call to it is refused by Daytona instead of waking it."""

    # A pause keeps every process and a stop ends them all, which is exactly
    # when the kernel's boot id changes.
    session_boot_key_sh = "$(cat /proc/sys/kernel/random/boot_id)"
    read_output_cap = READ_OUTPUT_CAP
    updates_env = True
    autostops = True
    platform_secret_pattern = PLACEHOLDER_PATTERN

    def __init__(
        self,
        connection: DaytonaV2Connection,
        sandbox: Any,
        *,
        default_working_dir: str = DEFAULT_SANDBOX_ROOT,
        max_timeout_s: int,
        idle_window_s: int,
        rest_action: str = "pause",
    ) -> None:
        self._connection = connection
        self.sandbox = sandbox
        self._working_dir = default_working_dir
        self._max_timeout_s = max_timeout_s
        self.idle_window_s = idle_window_s
        # What Daytona does with it when idle or past its longest run, and
        # ``stop`` when not forced: "pause", or "stop" to keep no memory.
        self._rest_action = rest_action
        # The state this runtime last brought the sandbox to, and when.
        self._reached: tuple[str, float] = ("", 0.0)
        self._life_ends_at = self._read_life()
        self._renew_lock = asyncio.Lock()
        self._discards: set[asyncio.Task[None]] = set()

    # -- Properties --

    @property
    def id(self) -> str:
        return self.sandbox.id

    @property
    def working_dir(self) -> str:
        return self._working_dir

    @property
    def image_prebuilt(self) -> bool:
        # A create starts only from our image, never a bare one.
        return True

    # -- Lifecycle --

    @property
    def state(self) -> str:
        """Daytona's word for the state as last read, or as this runtime just
        left it where the read still shows the way there."""
        raw = self.sandbox.state
        reached, at = self._reached
        if _ENDS_IN.get(raw) == reached and time.monotonic() - at < _READ_LAG_S:
            return reached
        return raw

    def note_reached(self) -> None:
        """The sandbox is in this state for certain: a create, or a call that
        waited for it, says so."""
        self._reached = (self.sandbox.state, time.monotonic())

    async def start(self, timeout: int = 120) -> None:
        """Bring the sandbox up from wherever it rests, joining a start or a
        stop another caller already has under way.

        With no room for it, Daytona holds a start for a day unless told
        otherwise, and would bring the computer up long after this gave up.
        """
        deadline = time.monotonic() + timeout
        while True:
            await self._refresh()
            state = self.state
            left = max(1.0, deadline - time.monotonic())
            try:
                if state == "started":
                    break
                if state == "paused":
                    await self.sandbox.resume(timeout=left, queue_timeout_seconds=int(left))
                elif state in ("pausing", "stopping"):
                    await self.sandbox.wait(until=("paused", "stopped"), timeout=left)
                elif state in ("queued", "creating", "starting"):
                    await self.sandbox.wait(until="started", timeout=left)
                else:
                    await self.sandbox.start(timeout=left, queue_timeout_seconds=int(left))
                self.note_reached()
            except QueueTimeoutError:
                # No room in time; the sandbox is back where it rested.
                raise
            except SandboxTerminalStateError as e:
                # A resume that cannot finish leaves the sandbox stopped, its
                # memory lost and its disk kept, which a start then boots.
                if e.state != "stopped" or time.monotonic() >= deadline:
                    raise
                logger.warning(
                    "Daytona could not restore a computer's memory; starting it from disk",
                    sandbox_id=self.id,
                    reason=e.reason,
                )
            except ConflictError:
                # Someone else moved it between the read and the call.
                if time.monotonic() >= deadline:
                    raise
                await asyncio.sleep(0.5)
        self._life_ends_at = self._read_life()
        await self._renew_life()
        await self.trust_egress_ca()

    async def trust_egress_ca(self) -> None:
        """Have every program trust the certificate HTTPS arrives under. Asked at
        each start: a sandbox may come back on another host, which has its own.

        Ours read it again when it changes. A person's app may not (Node reads
        it once), so its session ends here, as at any stop elsewhere, and the
        app starts again when it is next opened.
        """
        try:
            result = await self.exec(_TRUST_EGRESS_CA_SH, timeout=30)
            error = result.stdout[-300:] if result.exit_code else None
            if result.stdout.strip() == "replaced":
                for session in await self.list_sessions():
                    with contextlib.suppress(FileNotFoundError):
                        await self.delete_session(session.session_id)
        except Exception as e:  # noqa: BLE001 - the computer works without it, bar the browser
            error = f"{type(e).__name__}: {e}"
        if error is not None:
            logger.warning(
                "A computer does not trust Daytona's egress certificate; its browser cannot open HTTPS pages",
                sandbox_id=self.id,
                error=error,
            )

    async def stop(self, timeout: int = 60, *, force: bool = False) -> None:
        """Pause, or stop outright where the memory must go: ``force``, which
        a scrub asks for so that no process keeps an old env."""
        # Another worker may have started it since this one last read it.
        await self._refresh()
        if self.state in ("pausing", "stopping"):
            # Another caller's stop, or this one's own not yet read as done.
            await self.sandbox.wait(until=("paused", "stopped"), timeout=timeout)
            self.note_reached()
        if self.state == "stopped" or (self.state == "paused" and not force):
            return
        if self._rest_action == "pause" and not force:
            await self._end_jobs()
            try:
                await self.sandbox.pause(timeout=timeout)
                self.note_reached()
                return
            except SandboxTerminalStateError as e:
                if e.state in ("paused", "stopped"):
                    return
                logger.warning(
                    "Daytona could not pause a computer; stopping it",
                    sandbox_id=self.id,
                    reason=e.reason,
                )
        if self.state == "paused":
            # Not cut in between, which would leave a stopped computer running.
            await shielded(self._stop_from_pause(timeout))
            return
        await self.sandbox.stop(timeout=timeout)
        self.note_reached()

    async def _stop_from_pause(self, timeout: int) -> None:
        """Daytona stops only a running sandbox, so its memory goes by way of
        a resume."""
        try:
            await self.sandbox.resume(timeout=timeout, queue_timeout_seconds=timeout)
        except SandboxTerminalStateError as e:
            # The memory could not be brought back, and is gone.
            if e.state != "stopped":
                raise
        else:
            await self.sandbox.stop(timeout=timeout)
        self.note_reached()

    async def release_memory(self) -> bool:
        """Turn a pause into a stop, which keeps only the disk."""
        await self._refresh()
        if self.state in ("paused", "pausing"):
            await self.stop(force=True)
        return self.state == "stopped"

    async def _end_jobs(self) -> None:
        """End the computer's detached jobs before a pause, which keeps every
        process: a job would otherwise run on once the computer starts again,
        long after its command was reported lost. Best effort; what this
        misses, the bring-up after the next start ends."""
        from harness.core.sandbox.jobs import runner as jobs

        if self.state != "started":
            return
        try:
            async with asyncio.timeout(_END_JOBS_TIMEOUT_S):
                ended = await jobs.end_jobs(
                    self.exec, SandboxLayout(self._working_dir).system_jobs
                )
        except Exception as e:  # noqa: BLE001 - the pause must go on
            logger.warning(
                "Could not end jobs before pausing Daytona sandbox",
                sandbox_id=self.id,
                error=str(e) or type(e).__name__,
            )
            return
        if ended:
            logger.info(
                "Ended jobs before pausing Daytona sandbox", sandbox_id=self.id, jobs=ended
            )

    async def delete(self) -> None:
        # Already gone is the outcome asked for.
        with contextlib.suppress(NotFoundError):
            await self.sandbox.delete(timeout=CALL_TIMEOUT_S)

    async def get_state(self) -> RuntimeState:
        return STATES.get(self.state, RuntimeState.ERROR)

    async def refresh_state(self) -> RuntimeState:
        await self._refresh()
        return await self.get_state()

    async def _refresh(self) -> None:
        await self.sandbox.refresh_data()
        if self.sandbox.state in GONE_STATES:
            raise SandboxGoneError(self.id, f"Daytona reports it {self.sandbox.state}")
        self._life_ends_at = self._read_life()

    # -- Env and Secrets --

    async def update_env(self, env: dict[str, str], *, unset: Sequence[str] = ()) -> None:
        """Change the environment new processes start with."""
        await self.sandbox.update_env(env, unset=list(unset))

    async def update_secrets(self, secrets: dict[str, str]) -> None:
        """Replace the sandbox's Secrets with the ones *secrets* bind, and wait
        until its new processes see them."""
        current = await self.sandbox.get_secrets()
        info = await self.sandbox.replace_secrets(
            secrets=attachments(secrets), if_match=current.etag
        )
        async with asyncio.timeout(_SECRETS_APPLY_S):
            while info.status != "applied":
                if info.error:
                    raise RuntimeError(f"Daytona could not apply Secrets: {info.error}")
                await asyncio.sleep(0.5)
                info = await self.sandbox.get_secrets()
        # Its first Secrets are what puts the proxy in the way.
        await self.trust_egress_ca()

    # -- The run's limit --

    def _read_life(self) -> float:
        """When, on this process's clock, Daytona pauses the sandbox for having
        run its longest, as last read; now where it has not said."""
        policy = getattr(self.sandbox, "lifecycle_policy", None)
        ends = getattr(policy, "timeout_at", None)
        if ends is None:
            return time.monotonic()
        return time.monotonic() + (ends - datetime.now(UTC)).total_seconds()

    async def _renew_life(self) -> None:
        """Push the run's limit out once half of it is spent, so a sandbox in
        use never meets it. Cached here: a stale value costs one more call,
        never a shorter run."""
        if self._life_ends_at - time.monotonic() > self._max_timeout_s / 2:
            return
        async with self._renew_lock:
            if self._life_ends_at - time.monotonic() > self._max_timeout_s / 2:
                return
            try:
                await self.sandbox.update_lifecycle_policy(
                    timeout_seconds=self._max_timeout_s, on_timeout=self._rest_action
                )
            except Exception as e:  # noqa: BLE001 - the call that follows reports a real failure
                logger.debug(
                    "Could not renew a Daytona sandbox's run",
                    sandbox_id=self.id,
                    error=str(e) or type(e).__name__,
                )
                return
            self._life_ends_at = time.monotonic() + self._max_timeout_s

    # -- Execution --

    async def exec(
        self, command: str, timeout: int = 60, *, env: dict[str, str] | None = None
    ) -> ExecResult:
        # Commands here already run as root, so exec_as_root keeps the default.
        await self._renew_life()
        return self._note_cut(
            await run_capped(self, command, timeout=timeout, env=env, cap=self.exec_output_cap),
            self.exec_output_cap,
        )

    async def exec_read(self, command: str, timeout: int = 60) -> ExecResult:
        await self._renew_life()
        return self._note_cut(
            await run_capped(self, command, timeout=timeout, cap=READ_OUTPUT_CAP),
            READ_OUTPUT_CAP,
        )

    def _note_cut(self, result: ExecResult, cap: int) -> ExecResult:
        if result.stdout_truncated:
            refused(
                logger,
                "sandbox.output_cap",
                "Daytona sandbox %s: a command's output passed the %d-byte cap; the "
                "command was ended there and only its head was kept",
                self.id,
                cap,
                key=self.id,
            )
        return result

    async def open_stream(self, command: str, *, keep_awake: bool = True) -> StreamProcess:
        await self._renew_life()
        return await open_v2_stream(self, command, keep_awake=keep_awake)

    async def note_activity(self) -> None:
        # Traffic to a port counts only while a request or a connection its
        # client writes to is open, so an open page is reported here.
        await self.sandbox.reset_idle_timer()
        await self._renew_life()

    # -- File I/O --

    async def upload_file(self, content: bytes, dest_path: str) -> None:
        await self._renew_life()
        await self.sandbox.fs.write_bytes(dest_path, content)

    async def upload_files(self, files: list[tuple[bytes | str, str]]) -> None:
        batch: dict[str, bytes] = {}
        size = 0
        for source, dest in files:
            if isinstance(source, str):
                with open(source, "rb") as f:
                    source = f.read()
            if batch and size + len(source) > _UPLOAD_BATCH_BYTES:
                await self._write_batch(batch)
                batch, size = {}, 0
            batch[dest] = source
            size += len(source)
        if batch:
            await self._write_batch(batch)

    async def _write_batch(self, batch: dict[str, bytes]) -> None:
        if len(batch) == 1:
            ((dest, content),) = batch.items()
            await self.upload_file(content, dest)
            return
        await self._renew_life()
        result = await self.sandbox.fs.write_many(batch)
        if result.errors:
            raise RuntimeError(f"Could not write {len(result.errors)} files: {result.errors}")

    async def download_file_stream(self, path: str) -> AsyncIterator[bytes]:
        await self._renew_life()
        url = await self.sandbox.fs.presigned_download_url(path, expires_in_seconds=_FILE_URL_S)
        async with self._connection.http.stream("GET", url) as response:
            if response.status_code != httpx.codes.OK:
                raise _download_error(path, response.status_code)
            async for chunk in response.aiter_bytes():
                yield chunk

    async def list_files(self, directory: str) -> list[dict[str, Any]]:
        await self._renew_life()
        try:
            listed = await self.sandbox.fs.list(directory)
        except NotFoundError as exc:
            if exc.code != "FILE_NOT_FOUND":
                raise
            raise FileNotFoundError(directory) from exc
        return [
            {
                "name": entry.name,
                "is_dir": entry.is_dir,
                "size": entry.size,
                "mode": entry.mode,
                "permissions": entry.permissions,
                "owner": entry.owner,
                "group": entry.group,
                "mod_time": entry.modified_at.isoformat() if entry.modified_at else None,
            }
            for entry in listed.items
        ]

    def discard_file(self, path: str) -> None:
        """Remove a file of ours without holding the caller up for it."""

        async def discard() -> None:
            with contextlib.suppress(Exception):
                await self.sandbox.process.run(
                    argv=["/bin/bash", "-c", f"rm -f {shlex.quote(path)}"],
                    user="root",
                    execution_timeout=10,
                )

        task = asyncio.create_task(discard())
        self._discards.add(task)
        task.add_done_callback(self._discards.discard)

    # -- Preview URLs --

    async def get_preview_url(self, port: int, expires_in: int = 3600) -> PreviewInfo:
        link = await self.sandbox.ports.signed_preview_link(
            port, expires_in_seconds=max(1, min(expires_in, _LONGEST_LINK_S))
        )
        return PreviewInfo(url=link.url, token=link.token)

    async def get_preview_link(self, port: int) -> PreviewInfo:
        link = await self.sandbox.ports.preview_link(port)
        return PreviewInfo(
            url=link.url,
            token=link.token,
            auth_headers={PREVIEW_TOKEN_HEADER: link.token} if link.token else {},
            browser_ready=False,
        )

    # -- Capabilities & metadata --

    async def set_autostop_interval(self, minutes: int) -> None:
        policy = idle_policy(minutes, default_s=self.idle_window_s, action=self._rest_action)
        await self.sandbox.update_lifecycle_policy(**policy)
        if minutes:
            self.idle_window_s = policy["idle_expiry_seconds"]

    async def get_metadata(self) -> dict[str, Any]:
        sandbox = self.sandbox
        if sandbox.cpu_max is None:
            # A create's answer carries no sizes.
            await self._refresh()
        meta: dict[str, Any] = {
            "id": self.id,
            "working_dir": self._working_dir,
            "state": (await self.get_state()).value,
            "provider": "daytona_v2",
            "auto_stop_interval": self.idle_window_s // 60,
        }
        if sandbox.cpu_max is not None:
            meta["cpu"] = sandbox.cpu_max * VCPU_PER_CORE
        if sandbox.memory_max_mib is not None:
            meta["memory"] = round(sandbox.memory_max_mib / 1024, 2)
        if sandbox.disk_max_mib is not None:
            meta["disk"] = round(sandbox.disk_max_mib / 1024, 2)
        if sandbox.created_at is not None:
            meta["created_at"] = sandbox.created_at.isoformat()
        return meta


def _download_error(path: str, status: int) -> Exception:
    if status == 404:
        return FileNotFoundError(path)
    if status in (409, 429) or status >= 500:
        return SandboxTransientError(f"Download of {path} failed: Daytona answered {status}")
    return RuntimeError(f"Download of {path} failed: Daytona answered {status}")
