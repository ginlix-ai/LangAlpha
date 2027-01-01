"""Docker sandbox provider — runs sandboxes as local Docker containers.

Uses ``aiodocker`` for all container operations. Two file-I/O modes are
supported:

* **tar mode** (default) -- files are transferred via the Docker
  ``put_archive`` / ``get_archive`` API.
* **bind-mount mode** (``dev_mode=True``) -- a host directory is mounted
  into the container so the host filesystem can be used directly, for paths
  under the working directory; the rest go as in tar mode. Each
  container gets a folder of its own under ``host_work_dir``, and the server
  never follows a link the sandbox made out of it. Only an open-source server
  runs it: a sandbox shares that folder with the server's own host.
"""

from __future__ import annotations

import asyncio
import base64
import io
import os
import shlex
import tarfile
import time
import uuid
from collections.abc import AsyncIterator, Iterator, Sequence
from contextlib import contextmanager
from typing import Any
from urllib.parse import urlsplit

import aiohttp
import structlog

from src.config.settings import multi_user
from src.utils.refusals import refused

from harness.config.core import DockerConfig, PlatformSecretDefinition
from harness.core.sandbox._defaults import sandbox_thread_env
from harness.core.sandbox.providers._docker_host_files import (
    _host_open,
    _host_write,
    _in_host_folder,
    make_work_folder,
)
from harness.core.sandbox.providers._docker_image import ensure_image
from harness.core.sandbox.providers._docker_network import (
    SANDBOX_NETWORK,
    _ensure_sandbox_network,
    _is_loopback,
    _port_maps,
    _server_gateway,
)
from harness.core.sandbox.providers._docker_stream import open_docker_stream
from harness.core.sandbox.providers._exec_sessions import ExecSessionRuntime
from harness.core.sandbox.providers._output_cap import CappedOutput, whole_lines
from harness.core.sandbox.providers._streams import (
    PidLine,
    group_kill_command,
    pid_marked,
    stream_pid_file,
)
from harness.core.sandbox.providers._tiers import (
    TierSizing,
    applied_cpus,
    container_sizing,
    resolve_tier,
)
from harness.core.sandbox.runtime import (
    ExecResult,
    PreviewInfo,
    READ_OUTPUT_CAP,
    RuntimeState,
    SandboxProvider,
    SandboxGoneError,
    SandboxFailureKind,
    SandboxTransientError,
    StreamProcess,
    STREAM_CHUNK_BYTES,
)

logger = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# State mapping
# ---------------------------------------------------------------------------
_DOCKER_STATE_MAP: dict[str, RuntimeState] = {
    "running": RuntimeState.RUNNING,
    "created": RuntimeState.STOPPED,
    "exited": RuntimeState.STOPPED,
    "paused": RuntimeState.STOPPED,
    "dead": RuntimeState.ERROR,
    "restarting": RuntimeState.STARTING,
    "removing": RuntimeState.STOPPING,
}


# The client's limits. No total: an archive upload or download carries a whole
# tar. Only the socket's connect is bounded, not aiohttp's ``connect``, which
# also bounds the wait for a free pooled connection and would fail the calls
# queued behind many concurrent execs on one computer. aiodocker clears
# sock_read for its long calls (an exec's stream, stop, delete, wait).
_CLIENT_CONNECT_S = 10
_CLIENT_SOCK_READ_S = 300
# Stop and delete wait as long as the daemon takes, so on a daemon that took
# the request and went quiet they would wait forever. A stop gets its grace
# period plus this; a forced delete removes the container's files first.
_STOP_MARGIN_S = 30
_DELETE_TIMEOUT_S = 120
# How long ending an exec's process group may take once the call is over.
_END_GROUP_WAIT_S = 10
# The settings the loopback-preview warning was already logged for: a provider
# is built for every sandbox, and the warning is the process's, not each one's.
_LOOPBACK_PREVIEWS_TOLD: set[tuple[str, str | None]] = set()
# The sandboxes the shared-folder warning was logged for in this process: a
# provider looks a sandbox up at every reattach.
_SHARED_WORK_DIR_TOLD: set[str] = set()
# Docker's default bridge network, on which containers dial one another.
_DEFAULT_BRIDGE = "bridge"

# Preview forwarders live in the container, so the container, not a worker's
# memory, says which proxy port forwards which target: every worker may set
# one up. This probe prints "<port> <state> <target>" for each port it is
# given, state being listen, starting (a forwarder process, nothing listening
# yet) or free, and target the forwarder's, read off its command line, or "-"
# when what listens is not a forwarder this runtime starts. The listener is
# matched to its process by socket inode, so a forwarder that lost the bind is
# never taken for it. "--wait <port>" first waits for that port to listen.
# Python, since the image has no ss, fuser or lsof; run isolated (-I), since
# it runs in the workspace, whose files would otherwise shadow the stdlib.
_FORWARDER_WAIT_S = 5.0
_FORWARDER_PROBE = r"""
import os, re, sys, time
args = sys.argv[1:]
wait = None
if args[:1] == ["--wait"]:
    wait, args = int(args[1]), args[2:]
ports = {int(a) for a in args}

def forwarder(argv):
    if len(argv) >= 3 and os.path.basename(argv[0]) == "socat":
        a = re.fullmatch(r"TCP-LISTEN:(\d+),fork,reuseaddr", argv[1])
        b = re.fullmatch(r"TCP:localhost:(\d+)", argv[2])
        if a and b:
            return int(a.group(1)), int(b.group(1))
    if len(argv) >= 2 and os.path.basename(argv[0]).startswith("python"):
        m = re.fullmatch(r"/tmp/\.proxy_(\d+)(?:_(\d+))?\.py", argv[1])
        if m and m.group(2):
            return int(m.group(1)), int(m.group(2))
        if m:
            try:
                t = re.search(r"connect\(\('127\.0\.0\.1',(\d+)\)\)", open(argv[1]).read())
            except OSError:
                t = None
            if t:
                return int(m.group(1)), int(t.group(1))
    return None

def scan():
    listening = {}
    for path in ("/proc/net/tcp", "/proc/net/tcp6"):
        try:
            lines = open(path).read().splitlines()[1:]
        except OSError:
            continue
        for line in lines:
            c = line.split()
            port = int(c[1].rsplit(":", 1)[1], 16)
            if c[3] == "0A" and port in ports:
                listening[c[9]] = port
    owner, starting = {}, {}
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            argv = open(f"/proc/{pid}/cmdline", "rb").read().decode(errors="replace").split("\0")
        except OSError:
            continue
        found = forwarder(argv)
        if not found or found[0] not in ports:
            continue
        port, target = found
        # Two forwarders starting for one port with different targets name none.
        starting[port] = target if starting.get(port, target) == target else "-"
        try:
            fds = os.listdir(f"/proc/{pid}/fd")
        except OSError:
            continue
        for fd in fds:
            try:
                link = os.readlink(f"/proc/{pid}/fd/{fd}")
            except OSError:
                continue
            if link.startswith("socket:[") and listening.get(link[8:-1]) == port:
                owner[port] = target
    rows = {}
    for port in ports:
        if port in listening.values():
            rows[port] = ("listen", owner.get(port, "-"))
        elif port in starting:
            rows[port] = ("starting", starting[port])
        else:
            rows[port] = ("free", "-")
    return rows

deadline = time.monotonic() + __WAIT_S__
rows = scan()
while wait is not None and rows[wait][0] != "listen" and time.monotonic() < deadline:
    time.sleep(0.1)
    rows = scan()
for port in sorted(rows):
    print(port, *rows[port])
""".replace("__WAIT_S__", str(_FORWARDER_WAIT_S))

# Setups that lose their picked port to another worker's forwarder before one
# gives up: each loss reads the container again, so it ends quickly unless the
# workers keep colliding.
_PORT_TAKEN_ATTEMPTS = 3


class _SetupRetryError(SandboxTransientError):
    """A preview setup the next attempt can finish: a start reset the
    forwarders mid-setup, or a forwarder for the target is still starting.
    Classified transient, so a waking preview call retries it."""


class _PortTakenError(RuntimeError):
    """Another forwarder bound the port this setup picked."""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _parse_proxy_port_range(range_str: str) -> list[int]:
    """Parse a port range string like ``"13000-13009"`` into a list of ints."""
    parts = range_str.strip().split("-")
    if len(parts) != 2:
        raise ValueError(f"Invalid proxy port range: {range_str!r} (expected 'START-END')")
    start, end = int(parts[0]), int(parts[1])
    if start > end:
        raise ValueError(f"Invalid proxy port range: start ({start}) > end ({end})")
    return list(range(start, end + 1))


# The file mount (livefs) is FUSE, mounted by root through a root-only exec.
# The capabilities reach root processes only; the sandbox's own user runs
# without them. SYS_PTRACE lets that root daemon read a command's environment,
# which names the command a save belongs to; without it every save runs for no
# conversation. Docker's default AppArmor profile refuses every mount, so the
# container runs unconfined, and that applies to its user too.
_FUSE_HOST_CONFIG: dict[str, Any] = {
    "Devices": [
        {
            "PathOnHost": "/dev/fuse",
            "PathInContainer": "/dev/fuse",
            "CgroupPermissions": "rwm",
        }
    ],
    "CapAdd": ["SYS_ADMIN", "SYS_PTRACE"],
}
_FUSE_SECURITY_OPT = ["apparmor=unconfined"]
# Every container, with or without the mount: nothing in it gains privileges
# through a setuid or file-capability binary. The product's root work, its own
# mounts included, runs as root execs and needs none; the image's setuid
# ``fusermount3`` does, so a FUSE mount the user's own code makes fails here.
# A fork bomb ends at its own process count rather than the host's; threads
# count too, which a browser has hundreds of.
_SECURITY_OPT = ["no-new-privileges:true"]
_PIDS_LIMIT = 4096


class DockerDevModeNotAllowed(ValueError):
    """``dev_mode`` asked of a server that holds more than one user's data."""


async def _remove_quietly(container: Any, name: str) -> None:
    try:
        async with asyncio.timeout(_DELETE_TIMEOUT_S):
            await container.delete(force=True)
    except Exception as cleanup_error:
        logger.warning(
            "Failed to remove container after a failed start",
            container_name=name,
            error=str(cleanup_error),
        )


# ---------------------------------------------------------------------------
# DockerRuntime
# ---------------------------------------------------------------------------


@contextmanager
def _gone_if_removed(sandbox_id: str) -> Iterator[None]:
    """A call on this sandbox's own container that finds it missing (404)
    raises Gone, as a lookup does, so a stop of a container removed outside
    us counts as done rather than refused."""
    try:
        yield
    except Exception as e:
        from aiodocker.exceptions import DockerError

        if isinstance(e, DockerError) and e.status == 404:
            raise SandboxGoneError(sandbox_id, "Docker container was removed") from e
        raise


class DockerRuntime(ExecSessionRuntime):
    """Runtime that wraps a single Docker container."""

    read_output_cap = READ_OUTPUT_CAP

    def __init__(
        self,
        container: Any,  # aiodocker.containers.DockerContainer
        *,
        runtime_id: str,
        working_dir: str = "/home/sandbox",
        dev_mode: bool = False,
        host_work_dir: str | None = None,
        proxy_ports: list[int] | None = None,
        host_port_map: dict[int, int] | None = None,
        preview_base_url: str | None = None,
        server_address: str | None = None,
        server_port_map: dict[int, int] | None = None,
    ) -> None:
        self._container = container
        self._id = runtime_id
        self._working_dir = working_dir
        self._dev_mode = dev_mode
        self._host_work_dir = host_work_dir
        self._preview_base_url = preview_base_url
        self._proxy_ports: list[int] = proxy_ports or []
        # container port → host port (for dynamic port publishing)
        self._host_port_map: dict[int, int] = host_port_map or {}
        # The second binding the server dials, on the bridge gateway it
        # reaches the host by (``_server_gateway``); empty where there is none,
        # or the container was made before it.
        self._server_address = server_address
        self._server_port_map: dict[int, int] = server_port_map or {}
        self._port_map: dict[int, int] = {}  # agent port → container proxy port
        self._forwarder_pids: dict[int, str] = {}  # container proxy port → socat PID
        # agent port → its setup in flight, so a second ask for the target
        # waits for that setup's verdict instead of taking its reservation.
        self._port_pending: dict[int, asyncio.Future[int]] = {}
        # Counts the starts that reset those maps, so a setup that outlived
        # one knows its reservation is gone, whatever took the port since.
        self._ports_generation = 0
        self._owner_id_cache: tuple[int, int] | None = None  # uid/gid inside the container

    # -- Properties --

    @property
    def id(self) -> str:
        return self._id

    @property
    def working_dir(self) -> str:
        return self._working_dir

    async def fetch_working_dir(self) -> str:
        return self._working_dir

    @property
    def raw(self) -> Any:
        """The aiodocker container, for code that needs what the runtime
        interface does not surface."""
        return self._container

    # -- Lifecycle --

    async def start(self, timeout: int = 120) -> None:
        await self._container.start()
        # A start picks new dynamic host ports, and a runtime made while the
        # container was stopped read none. Its forwarders died with the stop too.
        info = await self._container.show()
        self._host_port_map, self._server_port_map = _port_maps(
            info, self._proxy_ports, self._server_address
        )
        self._port_map.clear()
        self._forwarder_pids.clear()
        self._port_pending.clear()
        self._ports_generation += 1

    async def stop(self, timeout: int = 60, *, force: bool = False) -> None:
        grace = 0 if force else timeout
        with _gone_if_removed(self._id):
            async with asyncio.timeout(grace + _STOP_MARGIN_S):
                await self._container.stop(t=grace)

    async def delete(self) -> None:
        try:
            async with asyncio.timeout(5 + _STOP_MARGIN_S):
                await self._container.stop(t=5)
        except Exception:
            pass
        async with asyncio.timeout(_DELETE_TIMEOUT_S):
            await self._container.delete(force=True)

    @staticmethod
    def _state_from_inspect(info: dict[str, Any]) -> RuntimeState:
        """Shared by get_state and get_metadata so the unknown-status fallback stays one rule."""
        status = info.get("State", {}).get("Status", "unknown")
        return _DOCKER_STATE_MAP.get(status, RuntimeState.ERROR)

    async def get_state(self) -> RuntimeState:
        with _gone_if_removed(self._id):
            info = await self._container.show()
        return self._state_from_inspect(info)

    # -- Execution --

    async def exec(
        self, command: str, timeout: int = 60, *, env: dict[str, str] | None = None
    ) -> ExecResult:
        return await self._exec(command, timeout, env=env)

    async def exec_as_root(
        self, command: str, timeout: int = 60, env: dict[str, str] | None = None
    ) -> ExecResult:
        return await self._exec(command, timeout, user="root", env=env)

    async def exec_read(self, command: str, timeout: int = 60) -> ExecResult:
        return await self._exec(command, timeout, cap=READ_OUTPUT_CAP)

    async def open_stream(self, command: str, *, keep_awake: bool = True) -> StreamProcess:
        # Docker never stops on idle, so there is nothing to keep awake.
        return await open_docker_stream(self, command)

    async def _exec(
        self,
        command: str,
        timeout: int,
        user: str = "",
        env: dict[str, str] | None = None,
        workdir: str | None = None,
        cap: int | None = None,
        group: bool = True,
    ) -> ExecResult:
        # The command runs as a process group of its own, named on stderr and
        # in a file, so that a call which returns before it ended (cut at the
        # cap, timed out, cancelled) can end the whole group.
        pid_file = stream_pid_file()
        pid_line = PidLine()
        running = False
        cut = asyncio.timeout(timeout)
        try:
            exec_obj = await self._container.exec(
                cmd=["bash", "-c", pid_marked(command, pid_file) if group else command],
                workdir=workdir or self._working_dir,
                user=user,
                environment=env,
            )
            # Both streams, in the order written, up to the cap. Past it the
            # stream is closed and its command ended: the rest is never read.
            output = CappedOutput() if cap is None else CappedOutput(cap)

            async with cut:
                # Armed before the start, so a cancel while it is entered still
                # ends the group.
                running = group
                async with exec_obj.start() as stream:
                    while True:
                        msg = await stream.read_out()
                        if msg is None:
                            if group:
                                output.add(pid_line.flush())
                            break
                        data = msg.data
                        if group and msg.stream == 2 and not pid_line.done:
                            data = pid_line.feed(data)
                        if output.add(data):
                            break
                # Within the command's timeout too, so a daemon that stalls
                # here still lets the cleanup below end the group.
                inspect = await exec_obj.inspect()

            # Past the cap the leader may have exited with a background process
            # still in the group, so Docker's "not running" is not trusted there.
            running = (bool(inspect.get("Running")) or output.over) and group
            exit_code = -1 if inspect.get("Running") else inspect.get("ExitCode", -1)
            if output.over:
                refused(
                    logger,
                    "sandbox.output_cap",
                    "Docker sandbox %s: a command's output passed the %d-byte cap; "
                    "the rest was not read and the command was ended",
                    self._id,
                    output.cap,
                    key=self._id,
                )

            return ExecResult(
                stdout=output.text(),
                stderr="",
                exit_code=exit_code,
                stdout_truncated=output.over,
            )
        except Exception as e:
            if isinstance(e, TimeoutError) and cut.expired():
                # The command ran to its own limit.
                return ExecResult(stdout="", stderr="timeout", exit_code=-1)
            if _is_container_gone(e):
                raise SandboxTransientError(str(e)) from e
            # A request that never reached the daemon or lost it says nothing
            # of the command, so it is raised to be retried as transient rather
            # than read as a command that failed (a file read as missing).
            if isinstance(e, (aiohttp.ClientError, OSError, TimeoutError)):
                raise
            return ExecResult(stdout="", stderr=str(e), exit_code=-1)
        finally:
            if running:
                await self._end_group(user, pid_line.pid, pid_file)

    async def _end_group(self, user: str, pid: int | None, pid_file: str) -> None:
        """Kill the process group of an exec the caller stopped waiting for,
        within ``_END_GROUP_WAIT_S`` and whether or not the caller is
        cancelled meanwhile. A kill that fails is logged, not raised: the
        caller's result or error is the one that counts."""

        async def kill() -> None:
            try:
                async with asyncio.timeout(_END_GROUP_WAIT_S):
                    result = await self._exec(
                        group_kill_command("KILL", pid, pid_file),
                        _END_GROUP_WAIT_S,
                        user=user,
                        workdir="/",
                        group=False,
                    )
                # Kill's own 1 is a group already gone.
                if result.exit_code < 0:
                    logger.warning(
                        "Could not kill a Docker exec",
                        sandbox_id=self._id,
                        error=result.stderr or "the kill exec did not run",
                    )
            except Exception as exc:  # noqa: BLE001 - the caller's outcome stands
                logger.warning(
                    "Could not kill a Docker exec",
                    sandbox_id=self._id,
                    error=str(exc) or type(exc).__name__,
                )

        await asyncio.shield(asyncio.ensure_future(kill()))

    # -- File I/O --

    def _host_folder_for(self, path: str) -> str | None:
        """The host folder *path* is read and written in, or None where it is
        the container's alone."""
        if self._dev_mode and self._host_work_dir and _in_host_folder(self._working_dir, path):
            return self._host_work_dir
        return None

    async def upload_file(self, content: bytes, dest_path: str) -> None:
        if (host_folder := self._host_folder_for(dest_path)) is not None:
            _host_write(host_folder, self._working_dir, dest_path, content)
        else:
            await self._tar_upload(dest_path, content)

    async def upload_files(self, files: list[tuple[bytes | str, str]]) -> None:
        # Outside the host folder: batch all files into a single tar + one
        # put_archive call.
        prepared: list[tuple[bytes, str]] = []
        parent_dirs: set[str] = set()
        for source, dest in files:
            data = _read_source(source)
            if (host_folder := self._host_folder_for(dest)) is not None:
                _host_write(host_folder, self._working_dir, dest, data)
                continue
            prepared.append((data, dest))
            parent = os.path.dirname(dest)
            if parent:
                parent_dirs.add(parent)

        if not prepared:
            return

        # Best-effort mkdir for parent dirs (tar extraction at "/" should
        # create them anyway, but this avoids permission issues).
        if parent_dirs:
            mkdir_cmd = "mkdir -p " + " ".join(
                shlex.quote(d) for d in sorted(parent_dirs)
            )
            await self.exec(mkdir_cmd, timeout=30)

        uid, gid = await self._owner_ids()
        await self._container.put_archive("/", _upload_tar(prepared, uid, gid))

    async def download_file_stream(self, path: str) -> AsyncIterator[bytes]:
        if (host_folder := self._host_folder_for(path)) is None:
            async for chunk in super().download_file_stream(path):
                yield chunk
            return
        fd = _host_open(host_folder, self._working_dir, path, os.O_RDONLY)
        with os.fdopen(fd, "rb") as f:
            while chunk := await asyncio.to_thread(f.read, STREAM_CHUNK_BYTES):
                yield chunk

    async def list_files(self, directory: str) -> list[dict[str, Any]]:
        resolved = directory if os.path.isabs(directory) else f"{self._working_dir}/{directory}"
        result = await self.exec(
            f"find {shlex.quote(resolved)} -maxdepth 1 -mindepth 1 -printf '%f\\t%y\\n' 2>/dev/null || "
            f"ls -1 {shlex.quote(resolved)} 2>/dev/null",
            timeout=15,
        )
        # Names past the output cap are cut off, the exit code with them: the
        # whole names stand, as an SSH listing stops at its most entries.
        cut = result.stdout_truncated
        listed = (whole_lines(result.stdout) if cut else result.stdout).strip()
        entries: list[dict[str, Any]] = []
        if (result.exit_code != 0 and not cut) or not listed:
            return entries
        if cut:
            refused(
                logger,
                "sandbox.output_cap",
                "Docker sandbox %s: directory listing cut short at the output cap",
                self._id,
                key=f"{self._id}:list",
            )
        for line in listed.split("\n"):
            if "\t" in line:
                name, ftype = line.split("\t", 1)
                entries.append({"name": name, "is_dir": ftype == "d"})
            else:
                entries.append({"name": line.strip(), "is_dir": False})
        return entries

    # -- Preview URLs --

    async def _probe_forwarders(
        self, ports: Sequence[int], *, wait_for: int | None = None
    ) -> dict[int, tuple[str, int | None]]:
        """Each port's state and forwarded target, read in the container."""
        args = [str(p) for p in ports]
        if wait_for is not None:
            args = ["--wait", str(wait_for), *args]
        result = await self.exec(
            f"python3 -I -c {shlex.quote(_FORWARDER_PROBE)} {' '.join(args)}",
            timeout=int(_FORWARDER_WAIT_S) + 10,
        )
        rows: dict[int, tuple[str, int | None]] = {}
        for line in result.stdout.splitlines():
            parts = line.split()
            if len(parts) == 3 and parts[0].isdigit():
                target = int(parts[2]) if parts[2].isdigit() else None
                rows[int(parts[0])] = (parts[1], target)
        if result.exit_code != 0 or any(p not in rows for p in ports):
            raise RuntimeError(
                f"Could not read the preview forwarders: {result.stderr or result.stdout}"
            )
        return rows

    async def _allocate_proxy_port(self, target_port: int) -> int:
        """The proxy port forwarding to the target port, set up if none does.

        One setup per target runs at a time on this worker: a second ask waits
        for its verdict, since its reservation is not yet a port that serves.
        """
        while (pending := self._port_pending.get(target_port)) is not None:
            generation = self._ports_generation
            try:
                port = await asyncio.shield(pending)
            except asyncio.CancelledError:
                task = asyncio.current_task()
                if not pending.cancelled() or (task is not None and task.cancelling()):
                    raise
                # Only that setup's own caller gave up; this one sets up instead.
                continue
            except Exception:
                if self._ports_generation == generation:
                    raise
                # Like a port, that failure was the container's before the start.
                continue
            if self._ports_generation == generation:
                return port
            # A start reset the maps after that verdict, so its port served
            # the container before the start; set up again.

        if target_port in self._port_map:
            return self._port_map[target_port]

        future: asyncio.Future[int] = asyncio.Future()
        self._port_pending[target_port] = future
        try:
            port = await self._set_up_with_retries(target_port)
        except BaseException as e:
            if self._port_pending.get(target_port) is future:
                del self._port_pending[target_port]
            if isinstance(e, asyncio.CancelledError):
                future.cancel()
            else:
                future.set_exception(e)
                # Read it, so a verdict no other ask waited for logs nothing.
                future.exception()
            raise
        if self._port_pending.get(target_port) is future:
            del self._port_pending[target_port]
        future.set_result(port)
        return port

    def _check_generation(self, generation: int) -> None:
        # A start since the setup began restarted the container's forwarders,
        # so what the setup read or set up belongs to the container before it.
        if self._ports_generation != generation:
            raise _SetupRetryError(
                "The sandbox restarted while its preview port was being set up"
            )

    async def _set_up_with_retries(self, target_port: int) -> int:
        for attempt in range(1, _PORT_TAKEN_ATTEMPTS + 1):
            try:
                return await self._set_up_proxy_port(target_port)
            except _PortTakenError:
                # The reservation is released and the winner left alone; the
                # next read adopts it if it serves this target, else picks
                # another free port.
                if attempt == _PORT_TAKEN_ATTEMPTS:
                    # Contention, not a fault: a waking call's next attempt
                    # reads the container afresh.
                    raise _SetupRetryError(
                        f"Every port picked for {target_port} was taken by another forwarder"
                    ) from None
        raise AssertionError("unreachable")

    async def _set_up_proxy_port(self, target_port: int) -> int:
        """Another worker may hold a forwarder this one has never seen, so the
        container is read first: a forwarder already listening for the target
        is taken as it is, one starting for it is waited for (and left to the
        next attempt if it is starting still), and a new one
        goes only on a port nothing listens on or is starting to. Nothing is
        killed: a forwarder listening on a port may be another worker's,
        serving its connections. A forwarder a cancelled setup launched needs
        no kill either: once it listens it is taken for its target or skipped,
        and one that wins a port from a newer setup fails that setup's check.
        """
        generation = self._ports_generation
        rows = await self._probe_forwarders(self._proxy_ports)
        self._check_generation(generation)
        used = set(self._port_map.values())
        starting = [
            port
            for port, (state, target) in rows.items()
            if state == "starting" and target == target_port and port not in used
        ]
        if starting:
            # Another worker is setting this target up; a second forwarder
            # would hold a port of its own until the container restarts.
            rows = await self._probe_forwarders(self._proxy_ports, wait_for=starting[0])
            self._check_generation(generation)
            used = set(self._port_map.values())
        for port, (state, target) in rows.items():
            if state == "listen" and target == target_port and port not in used:
                self._port_map[target_port] = port
                self._forwarder_pids[port] = ""
                logger.info(
                    "Proxy port adopted", target_port=target_port, proxy_port=port
                )
                return port
        if starting and rows[starting[0]] == ("starting", target_port):
            # Still not listening after the wait. A forwarder on another port
            # would leave both held once it listens; the next attempt adopts it.
            raise _SetupRetryError(
                f"A forwarder for port {target_port} is still starting"
            )

        free = [
            p for p in self._proxy_ports if p not in used and rows[p][0] == "free"
        ]
        if not free:
            raise RuntimeError(
                f"No free proxy ports. All {len(self._proxy_ports)} ports in use. "
                f"Increase preview_proxy_ports range in config."
            )
        proxy_port = free[0]

        # Reserve immediately to prevent concurrent coroutines from picking
        # the same proxy port (multiple awaits follow).
        self._port_map[target_port] = proxy_port
        self._forwarder_pids[proxy_port] = ""  # mark in-progress

        try:
            # Write a minimal Python TCP proxy as fallback when socat is unavailable
            proxy_script = (
                f"import socket as S,threading as T\n"
                f"def f(a,b):\n"
                f" try:\n"
                f"  while True:\n"
                f"   d=a.recv(4096)\n"
                f"   if not d:break\n"
                f"   b.sendall(d)\n"
                f" except:pass\n"
                f" finally:a.close();b.close()\n"
                f"s=S.socket();s.setsockopt(S.SOL_SOCKET,S.SO_REUSEADDR,1)\n"
                f"s.bind(('0.0.0.0',{proxy_port}));s.listen(5)\n"
                f"while True:\n"
                f" c,_=s.accept();d=S.socket()\n"
                f" try:d.connect(('127.0.0.1',{target_port}))\n"
                f" except OSError:c.close();d.close();continue\n"
                f" T.Thread(target=f,args=(c,d),daemon=True).start()\n"
                f" T.Thread(target=f,args=(d,c),daemon=True).start()\n"
            )
            encoded_script = base64.b64encode(proxy_script.encode()).decode("ascii")
            # Named for its target too, so the probe reads the target off the
            # command line and two setups racing for one port write apart.
            proxy_path = f"/tmp/.proxy_{proxy_port}_{target_port}.py"

            # socat first; the fallback script is written only when socat
            # fails, so a full or read-only /tmp never keeps socat from
            # starting. Base64 has no quote, so it sits inside the quotes.
            result = await self.exec(
                f"nohup bash -c 'socat TCP-LISTEN:{proxy_port},fork,reuseaddr "
                f"TCP:localhost:{target_port} 2>/dev/null "
                f"|| {{ echo {encoded_script} | base64 -d > {proxy_path} "
                f"&& python3 {proxy_path}; }}' > /dev/null 2>&1 & echo $!",
                timeout=10,
            )
            pid = result.stdout.strip()

            # Wait for the port to listen, then check the listener is this
            # target's forwarder: a setup elsewhere may have taken the port
            # first, and this forwarder then fails to bind while the port
            # listens all the same. Raise either way so the reservation is
            # released below: a port kept with nothing listening, or forwarding
            # elsewhere, would be handed to every later ask.
            rows = await self._probe_forwarders([proxy_port], wait_for=proxy_port)
            self._check_generation(generation)
            state, target = rows[proxy_port]
            if state != "listen":
                raise RuntimeError(
                    f"Preview forwarder on port {proxy_port} did not start listening"
                )
            if target != target_port:
                raise _PortTakenError(
                    f"Preview port {proxy_port} was taken by another forwarder"
                )

            self._forwarder_pids[proxy_port] = pid
        except BaseException:
            # On a cancel too: a reservation left behind hands every later ask
            # a port nothing listens on. Unless a start reset the maps, which
            # took this one with them and may have let another take the port.
            if self._ports_generation == generation:
                del self._port_map[target_port]
                del self._forwarder_pids[proxy_port]
            raise

        logger.info(
            "Proxy port allocated",
            target_port=target_port,
            proxy_port=proxy_port,
            pid=pid,
        )
        return proxy_port

    def _host_port_for(self, container_port: int) -> int:
        """Return the host-side port for a given container proxy port.

        When Docker publishes with dynamic host ports (``HostPort: ""``),
        the actual host port differs from the container port.  Falls back
        to the container port itself (static publishing or tests).
        """
        return self._host_port_map.get(container_port, container_port)

    async def get_preview_url(self, port: int, expires_in: int = 3600) -> PreviewInfo:
        proxy_port = await self._allocate_proxy_port(port)
        host_port = self._host_port_for(proxy_port)
        base = (self._preview_base_url or "http://localhost").rstrip("/")
        return PreviewInfo(url=f"{base}:{host_port}", token="")

    async def get_preview_link(self, port: int) -> PreviewInfo:
        # Server-side, for health checks (may differ from the browser's URL):
        # the port's gateway binding where it has one, else its host port at
        # whatever reaches the host from here.
        proxy_port = await self._allocate_proxy_port(port)
        if self._preview_base_url is None and proxy_port in self._server_port_map:
            base = f"http://{self._server_address}"
            host_port = self._server_port_map[proxy_port]
        else:
            base = self._preview_base_url or await self._resolve_server_side_host()
            host_port = self._host_port_for(proxy_port)
        return PreviewInfo(url=f"{base.rstrip('/')}:{host_port}", token="")

    _server_side_host: str | None = None  # class-level cache

    @classmethod
    async def _resolve_server_side_host(cls) -> str:
        """Resolve host for server-side requests to published proxy ports.

        When the backend itself runs inside Docker, ``localhost`` points to the
        backend container, not the host where sandbox ports are published.
        Docker Desktop exposes ``host.docker.internal`` for this purpose.

        Result is cached at the class level — it won't change during process
        lifetime and avoids repeated DNS lookups.
        """
        if cls._server_side_host is not None:
            return cls._server_side_host

        import asyncio

        loop = asyncio.get_running_loop()
        try:
            await loop.getaddrinfo("host.docker.internal", None)
            cls._server_side_host = "http://host.docker.internal"
        except OSError:
            cls._server_side_host = "http://localhost"
        return cls._server_side_host

    # -- Capabilities & metadata --

    async def archive(self) -> None:
        raise NotImplementedError("Docker provider does not support archive")

    async def get_metadata(self) -> dict[str, Any]:
        """One inspect call serves state, limits and creation time.

        Limits read back as 0 on a container created outside this provider's
        config, so report nothing rather than a bogus zero. No ``disk`` key —
        docker sets no size quota, so there is no sandbox-scoped figure to give.
        """
        info = await self._container.show()
        host_config = info.get("HostConfig") or {}

        meta: dict[str, Any] = {
            "id": self._id,
            "working_dir": self._working_dir,
            "state": self._state_from_inspect(info).value,
            "dev_mode": self._dev_mode,
            "provider": "docker",
        }
        if created := info.get("Created"):
            meta["created_at"] = created
        if nano_cpus := host_config.get("NanoCpus"):
            meta["cpu"] = round(nano_cpus / 1e9, 2)
        if memory := host_config.get("Memory"):
            meta["memory"] = round(memory / 1024**3, 2)
        return meta

    # -- Internal: tar-based file I/O --

    async def _owner_ids(self) -> tuple[int, int]:
        """The uid/gid the container runs as, cached for the runtime's life.

        ``put_archive`` extracts with each tar entry's ownership, and an entry
        built here defaults to root. A file the container's own user does not
        own can be read but never chmod'd or utime'd, which is exactly what
        placing a restored workspace file has to do.
        """
        if self._owner_id_cache is None:
            res = await self.exec("id -u; id -g", timeout=10)
            try:
                uid, gid = (int(x) for x in res.stdout.split()[:2])
            except ValueError:
                logger.warning(
                    "Could not read the container's uid/gid; uploading as root",
                    runtime_id=self._id,
                )
                uid, gid = 0, 0
            self._owner_id_cache = (uid, gid)
        return self._owner_id_cache

    async def _tar_upload(self, dest_path: str, content: bytes) -> None:
        """Upload a single file into the container via a tar archive.

        Uses ``put_archive("/", ...)`` with the full path encoded in the tar
        entry so we don't depend on the parent directory already existing.
        """
        parent = os.path.dirname(dest_path)
        if parent:
            await self.exec(f"mkdir -p {shlex.quote(parent)}", timeout=10)

        uid, gid = await self._owner_ids()
        await self._container.put_archive(
            "/", _upload_tar([(content, dest_path)], uid, gid)
        )

    # -- Internal: bind-mount file I/O --



# ---------------------------------------------------------------------------
# DockerProvider
# ---------------------------------------------------------------------------


class DockerProvider(SandboxProvider):
    """Provider that manages sandboxes as Docker containers."""

    label = "Docker"
    runs_remote = False
    reaches_host_through_alias = True
    default_computer_name = "Local computer"
    # Commands run as the image's user, but a write goes through the daemon as
    # root, and in bind-mount mode a path outside the root lands in the host
    # folder rather than the container.
    files_as_command_user = False

    @classmethod
    def reports_own_disk(cls, settings: Any) -> bool:
        # Without a storage quota a container's disk is the host's.
        return bool(settings.storage_quota_enabled)

    def __init__(
        self,
        config: DockerConfig,
        working_dir: str | None = None,
        *,
        # A container holds no platform Secrets, so the catalog is not needed.
        platform_secrets: Sequence[PlatformSecretDefinition] = (),
    ) -> None:
        if config.dev_mode and multi_user():
            # The bind mount hands every user's sandbox a folder on the
            # server's own host, which the server reads and writes as itself.
            refused(
                logger,
                "sandbox.dev_mode",
                "Docker sandbox refused: docker.dev_mode is on, and it runs only on an "
                "open-source server (HOST_MODE=oss); turn docker.dev_mode off",
                key="docker.dev_mode",
            )
            raise DockerDevModeNotAllowed(
                "docker.dev_mode runs only on an open-source server (HOST_MODE=oss)"
            )
        self._config = config
        self._warn_if_previews_stay_on_loopback()
        # filesystem.working_directory is the single source of truth;
        # fall back to DockerConfig.working_dir only if not provided.
        self._working_dir = working_dir or config.working_dir
        self._client: Any | None = None  # aiodocker.Docker (lazy)
        self._storage_quota_notice_shown = False
        # ``_server_address``'s answer, once found: it holds for the process.
        self._server_route: tuple[str | None] | None = None

    def _warn_if_previews_stay_on_loopback(self) -> None:
        """Say, once for the process, where previews published on loopback
        will not be reached from the machines that open them."""
        config = self._config
        told = (config.publish_address, config.preview_base_url)
        if told in _LOOPBACK_PREVIEWS_TOLD or not _is_loopback(config.publish_address):
            return
        host = urlsplit(config.preview_base_url).hostname if config.preview_base_url else None
        if multi_user() or (host is not None and not _is_loopback(host)):
            _LOOPBACK_PREVIEWS_TOLD.add(told)
            refused(
                logger,
                "sandbox.docker_publish",
                "Docker preview ports are published on loopback (%s), so previews will "
                "not be reachable from other machines (preview host %s) until "
                "docker.publish_address is set",
                config.publish_address,
                host,
            )

    async def _server_address(self, client: Any) -> str | None:
        """The address a second binding of each preview port goes on, so this
        server can dial it: the bridge gateway it reaches the host by, when the
        ports are published on loopback and that does not reach them.

        Never on a server holding more than one user's data: any container on
        the host reaches a port on a gateway, another user's sandbox included,
        so there an operator picks ``publish_address`` knowingly.
        """
        if self._server_route is None:
            gateway = None
            if _is_loopback(self._config.publish_address) and not multi_user():
                try:
                    gateway = await _server_gateway(client)
                except Exception as e:
                    # Not kept: a daemon that did not answer has not said
                    # there is no gateway, so the next call asks again.
                    refused(
                        logger,
                        "sandbox.docker_gateway",
                        "Could not list Docker networks, so this sandbox's previews "
                        "are read without the server's own address: %s",
                        str(e),
                        key="networks",
                    )
                    return None
            self._server_route = (gateway,)
        return self._server_route[0]

    async def _get_client(self) -> Any:
        """Return the aiodocker client, creating it lazily."""
        if self._client is None:
            import aiodocker

            self._client = aiodocker.Docker(
                timeout=aiohttp.ClientTimeout(
                    total=None,
                    sock_connect=_CLIENT_CONNECT_S,
                    sock_read=_CLIENT_SOCK_READ_S,
                )
            )
        return self._client

    # -- SandboxProvider interface --

    def _resolve_tier(self, tier: str | None) -> TierSizing:
        """Resolve a tier name to this daemon's container limits."""
        return container_sizing(
            resolve_tier(
                tier,
                default_tier=self._config.default_tier,
                resource_tiers=self._config.resource_tiers,
            ),
            floor_cpus=self._config.cpu_count,
            floor_memory_limit=self._config.memory_limit,
        )

    def _apply_disk_quota(
        self, host_config: dict[str, Any], sizing: TierSizing
    ) -> None:
        """Size the container's writable layer when the storage driver allows it."""
        if sizing.disk_gib is None:
            return
        if self._config.storage_quota_enabled:
            host_config["StorageOpt"] = {"size": f"{sizing.disk_gib}G"}
            return
        # Per provider instance, not per process: a module flag is shared by
        # every runtime in the worker, so the second daemon's operator never
        # sees the notice.
        if not self._storage_quota_notice_shown:
            self._storage_quota_notice_shown = True
            logger.info(
                "Tier disk size not applied; enable docker.storage_quota_enabled "
                "on a daemon whose storage driver supports per-container quotas",
                tier=sizing.tier,
                disk_gib=sizing.disk_gib,
            )

    async def _verify_tier_applied(
        self, container_obj: Any, info: dict[str, Any], sizing: TierSizing
    ) -> None:
        """Fail an elevated tier whose limits the daemon dropped.

        Docker answers a limit its kernel cannot enforce with a warning on the
        create response rather than an error, so an unverified container can run
        at host size while the workspace is billed for a tier. Mirrors the Daytona
        provider's refusal to hand back a base-sized sandbox for an elevated tier.
        """
        host_config = info.get("HostConfig") or {}
        applied = applied_cpus(host_config)
        applied_memory = int(host_config.get("Memory") or 0)
        want_cpus = int(sizing.cpus * 1e9) / 1e9

        if (
            applied is not None
            and abs(applied - want_cpus) < 0.01
            and applied_memory == sizing.memory_bytes
        ):
            return

        raise RuntimeError(
            f"Docker did not apply the {sizing.tier!r} tier limits "
            f"(asked {want_cpus} vCPU / {sizing.memory_bytes} bytes, "
            f"got {applied} vCPU / {applied_memory} bytes); "
            "refusing to run an elevated tier at host size"
        )

    async def _start_new(
        self, client: Any, config: dict[str, Any], name: str, sizing: TierSizing
    ) -> Any:
        """Create and start a container; one that fails to start is removed."""
        try:
            container = await client.containers.create(config=config, name=name)
        except Exception as e:
            if sizing.elevated:
                host_config = config["HostConfig"]
                disk_note = (
                    f", {sizing.disk_gib}G disk" if "StorageOpt" in host_config else ""
                )
                raise RuntimeError(
                    f"Docker rejected the {sizing.tier!r} tier limits "
                    f"({sizing.cpus} vCPU, {sizing.memory_bytes} bytes{disk_note}): "
                    f"{e}; refusing to create a base-sized container for an elevated tier"
                ) from e
            raise
        try:
            await container.start()
        except BaseException:
            await _remove_quietly(container, name)
            raise
        return container

    async def create(
        self,
        *,
        env_vars: dict[str, str] | None = None,
        mcp_packages: list[str] | None = None,
        tier: str | None = None,
        **kwargs: Any,
    ) -> DockerRuntime:
        """Create a sandbox container sized for ``tier``.

        Args:
            env_vars: Environment injected at creation time; wins over the thread
                pool defaults this method sets.
            mcp_packages: npm packages installed into the container after start.
            tier: Resource tier name. ``None`` resolves to the configured default.
        """
        client = await self._get_client()
        await ensure_image(client, self._config.image)

        runtime_id = f"docker-{uuid.uuid4().hex[:12]}"
        container_name = f"langalpha-sandbox-{runtime_id}"

        # Parse proxy port pool for preview URL support
        proxy_ports = _parse_proxy_port_range(self._config.preview_proxy_ports)

        sizing = self._resolve_tier(tier)

        network_mode = self._config.network_mode
        if network_mode == "bridge":
            network_mode = await _ensure_sandbox_network(client)

        # Build container config
        host_config: dict[str, Any] = {
            "Memory": sizing.memory_bytes,
            "NanoCpus": int(sizing.cpus * 1e9),
            "NetworkMode": network_mode,
            "AutoRemove": False,  # We manage removal ourselves
            "Init": True,  # tini as PID 1 for zombie reaping
            "PidsLimit": _PIDS_LIMIT,
            "SecurityOpt": [*_SECURITY_OPT, *_FUSE_SECURITY_OPT],
            **_FUSE_HOST_CONFIG,
        }
        self._apply_disk_quota(host_config, sizing)

        # host.docker.internal resolves natively on Docker Desktop but not on
        # Linux bridge networks; pin it so the egress relay's default base URL
        # (see services/egress/reachability.py) works on both.
        if self._config.network_mode != "none":
            host_config["ExtraHosts"] = ["host.docker.internal:host-gateway"]

        # Publish proxy ports so preview URLs are reachable from the host, on
        # the configured address (loopback unless set otherwise), and on the
        # bridge gateway too when this server reaches the host only by that.
        # Use dynamic host ports (HostPort: "") so multiple containers can
        # coexist without port conflicts.
        server_address = await self._server_address(client) if proxy_ports else None
        if proxy_ports:
            addresses = [self._config.publish_address]
            if server_address:
                addresses.append(server_address)
            host_config["PortBindings"] = {
                f"{p}/tcp": [{"HostIp": a, "HostPort": ""} for a in addresses]
                for p in proxy_ports
            }

        binds: list[str] = list(self._config.volumes)  # extra user-defined mounts
        host_work_dir: str | None = None

        if self._config.dev_mode and self._config.host_work_dir:
            # A folder of its own: one container's files, and the links its
            # code makes, never reach another's.
            host_work_dir = make_work_folder(self._config.host_work_dir, runtime_id)
            binds.append(f"{host_work_dir}:{self._working_dir}")

        if binds:
            host_config["Binds"] = binds

        container_config: dict[str, Any] = {
            "Image": self._config.image,
            "Cmd": ["sleep", "infinity"],
            "WorkingDir": self._working_dir,
            "Hostname": "sandbox",
            "HostConfig": host_config,
        }

        if proxy_ports:
            container_config["ExposedPorts"] = {f"{p}/tcp": {} for p in proxy_ports}

        env = {
            **sandbox_thread_env(int(sizing.cpus)),
            **(env_vars or {}),
        }
        container_config["Env"] = [f"{k}={v}" for k, v in env.items()]

        try:
            container_obj = await self._start_new(
                client, container_config, container_name, sizing
            )
        except Exception as e:
            if "/dev/fuse" not in str(e):
                raise
            # A host without FUSE still runs sandboxes, without the file
            # mount: the file tools reach the server-held files in process.
            logger.warning(
                "Docker host has no /dev/fuse; sandbox runs without the file mount",
                container_name=container_name,
                error=str(e),
            )
            for key in _FUSE_HOST_CONFIG:
                del host_config[key]
            host_config["SecurityOpt"] = list(_SECURITY_OPT)
            container_obj = await self._start_new(
                client, container_config, container_name, sizing
            )
        try:
            info = await container_obj.show()
            if sizing.elevated:
                await self._verify_tier_applied(container_obj, info, sizing)

            # Read actual host port mappings (dynamic ports picked by Docker)
            host_port_map, server_port_map = _port_maps(info, proxy_ports, server_address)
        except BaseException:
            # No runtime/provider reference exists yet, so this method is the
            # only owner capable of removing a container that started but could
            # not be inspected or validated.
            await _remove_quietly(container_obj, container_name)
            raise

        logger.info(
            "Docker container started",
            container_name=container_name,
            runtime_id=runtime_id,
            image=self._config.image,
            tier=sizing.tier,
            cpus=sizing.cpus,
            memory_bytes=sizing.memory_bytes,
            host_port_map=host_port_map or None,
            server_port_map=server_port_map or None,
        )

        runtime = DockerRuntime(
            container_obj,
            runtime_id=runtime_id,
            working_dir=self._working_dir,
            dev_mode=self._config.dev_mode,
            host_work_dir=host_work_dir,
            proxy_ports=proxy_ports,
            host_port_map=host_port_map,
            preview_base_url=self._config.preview_base_url,
            server_address=server_address,
            server_port_map=server_port_map,
        )

        # Install MCP npm packages if needed (mirrors Daytona snapshot behavior)
        if mcp_packages:
            pkgs = " ".join(shlex.quote(pkg) for pkg in mcp_packages)
            logger.info("Installing MCP packages in Docker container", packages=pkgs)
            try:
                result = await runtime.exec(f"npm install -g {pkgs}", timeout=120)
            except (aiohttp.ClientError, OSError, TimeoutError) as e:
                # As optional as a failed install, and raising would leave the
                # started container with no owner to remove it.
                result = ExecResult(stdout=str(e), stderr="", exit_code=-1)
            if result.exit_code != 0:
                logger.warning(
                    "Failed to install MCP packages (npx will download on demand)",
                    packages=pkgs,
                    output=result.stdout,
                )

        return runtime

    async def get(self, sandbox_id: str) -> DockerRuntime:
        client = await self._get_client()
        container_name = f"langalpha-sandbox-{sandbox_id}"

        try:
            container_obj = await client.containers.get(container_name)
        except Exception as e:
            from aiodocker.exceptions import DockerError

            if isinstance(e, DockerError) and e.status == 404:
                raise SandboxGoneError(sandbox_id, "Docker container was removed") from e
            raise

        info = await container_obj.show()
        info = await self._bring_up_to_isolation(
            client, container_obj, info, sandbox_id
        )
        mounts = info.get("Mounts", [])
        self._warn_if_work_dir_shared(sandbox_id, mounts)

        # Detect dev_mode from existing bind mounts, while the config still
        # runs it; otherwise the container's files go through the daemon.
        dev_mode = False
        host_work_dir = None
        for mount in mounts:
            if self._config.dev_mode and mount.get("Destination") == self._working_dir:
                dev_mode = True
                host_work_dir = mount.get("Source")
                break

        # Read actual host port mappings from running container. One created
        # before the gateway binding existed has none there, and the server
        # dials its loopback port as before.
        proxy_ports = _parse_proxy_port_range(self._config.preview_proxy_ports)
        server_address = await self._server_address(client) if proxy_ports else None
        host_port_map, server_port_map = _port_maps(info, proxy_ports, server_address)

        return DockerRuntime(
            container_obj,
            runtime_id=sandbox_id,
            working_dir=self._working_dir,
            dev_mode=dev_mode,
            host_work_dir=host_work_dir,
            proxy_ports=proxy_ports,
            host_port_map=host_port_map,
            preview_base_url=self._config.preview_base_url,
            server_address=server_address,
            server_port_map=server_port_map,
        )

    async def _bring_up_to_isolation(
        self, client: Any, container_obj: Any, info: dict[str, Any], sandbox_id: str
    ) -> dict[str, Any]:
        """Give a container made before the provider's isolation what can still
        change on it, and return its inspect, read again when anything did.

        One on Docker's default bridge moves to the provider's own network when
        that is configured: it joins first, so it is never without a network,
        then leaves the default bridge. One without a process limit gets it.
        ``no-new-privileges`` cannot change on an existing container, so it
        stays as made. A call the daemon refuses is logged and the container
        is used as it is: the user's session never fails on it.
        """
        changed = False
        container_id = info.get("Id")
        networks = (info.get("NetworkSettings") or {}).get("Networks") or {}
        if (
            self._config.network_mode == "bridge"
            and _DEFAULT_BRIDGE in networks
            and container_id
        ):
            try:
                if SANDBOX_NETWORK not in networks:
                    network = await _ensure_sandbox_network(client)
                    await client._query_json(
                        f"networks/{network}/connect",
                        method="POST",
                        data={"Container": container_id},
                    )
                    changed = True
                await client._query_json(
                    f"networks/{_DEFAULT_BRIDGE}/disconnect",
                    method="POST",
                    data={"Container": container_id},
                )
                changed = True
                logger.info(
                    "Moved a Docker sandbox onto its own network",
                    runtime_id=sandbox_id,
                    network=SANDBOX_NETWORK,
                )
            except Exception as e:
                refused(
                    logger,
                    "sandbox.docker_network",
                    "Could not move Docker sandbox %s off Docker's default bridge, where "
                    "other containers can reach it; it stays there: %s",
                    sandbox_id,
                    str(e),
                    key=sandbox_id,
                )
        host = info.get("HostConfig")
        if host is not None and container_id and not any(
            str(opt).startswith("no-new-privileges")
            for opt in host.get("SecurityOpt") or []
        ):
            refused(
                logger,
                "sandbox.docker_isolation",
                "Docker sandbox %s was made without no-new-privileges, which cannot be "
                "added to an existing container; it runs as made until it is recreated",
                sandbox_id,
                key=f"{sandbox_id}:no-new-privileges",
            )
        if host is not None and container_id and int(host.get("PidsLimit") or 0) <= 0:
            try:
                await client._query_json(
                    f"containers/{container_id}/update",
                    method="POST",
                    data={"PidsLimit": _PIDS_LIMIT},
                )
                changed = True
            except Exception as e:
                refused(
                    logger,
                    "sandbox.docker_isolation",
                    "Could not set a process limit on Docker sandbox %s; it stays "
                    "unlimited: %s",
                    sandbox_id,
                    str(e),
                    key=f"{sandbox_id}:pids",
                )
        if not changed:
            return info
        # Leaving the default bridge moves the published ports, which may get
        # new host ports.
        return await container_obj.show()

    def _warn_if_work_dir_shared(
        self, sandbox_id: str, mounts: list[dict[str, Any]]
    ) -> None:
        """Say, once per sandbox for the process, when a multi-user server finds
        a sandbox whose working folder is a host folder not its own.

        A container made by an older dev-mode server had ``host_work_dir``
        itself bound there, the same folder in every container, so its files
        are shared with every other such sandbox. This provider cannot move
        them into a container of its own without mixing other users' files
        in, so the container is used as it is and the operator is told to
        recreate it. Nothing is deleted.
        """
        if not multi_user() or sandbox_id in _SHARED_WORK_DIR_TOLD:
            return
        for mount in mounts:
            if (
                mount.get("Type") != "bind"
                or mount.get("Destination") != self._working_dir
            ):
                continue
            source = str(mount.get("Source") or "")
            if os.path.basename(source.rstrip("/")) == sandbox_id:
                return  # a folder of its own, as create makes one
            _SHARED_WORK_DIR_TOLD.add(sandbox_id)
            refused(
                logger,
                "sandbox.docker_mount",
                "Docker sandbox %s predates per-user isolation: its working folder is "
                "host folder %s, which other sandboxes may share. Copy out what its "
                "user needs and recreate the computer",
                sandbox_id,
                source,
            )
            return

    async def prepare_reconnect(
        self, runtime: DockerRuntime, *, tier: str | None = None
    ) -> None:
        """Raise legacy limits to the selected tier without replacing its disk.

        Unlimited or larger limits stay untouched. Inspect again after updating:
        the daemon may accept an unsupported setting without enforcing it.
        """
        sizing = self._resolve_tier(tier)
        info = await runtime._container.show()
        host = info.get("HostConfig") or {}
        cpus = applied_cpus(host)
        memory = int(host.get("Memory") or 0)
        changes: dict[str, int] = {}
        if cpus is not None and 0 < cpus < sizing.cpus - 0.01:
            if int(host.get("CpuQuota") or 0) > 0:
                period = int(host.get("CpuPeriod") or 100000)
                changes["CpuQuota"] = int(sizing.cpus * period)
            else:
                changes["NanoCpus"] = int(sizing.cpus * 1e9)
        if 0 < memory < sizing.memory_bytes:
            changes["Memory"] = sizing.memory_bytes
            swap = int(host.get("MemorySwap") or 0)
            if 0 < swap < sizing.memory_bytes:
                changes["MemorySwap"] = sizing.memory_bytes
        if not changes:
            return

        client = await self._get_client()
        # aiodocker has no container.update wrapper; use its JSON transport.
        await client._query_json(
            f"containers/{info['Id']}/update", method="POST", data=changes
        )
        repaired = (await runtime._container.show()).get("HostConfig") or {}
        actual_cpus = applied_cpus(repaired)
        actual_memory = int(repaired.get("Memory") or 0)
        cpu_changed = "NanoCpus" in changes or "CpuQuota" in changes
        if (
            cpu_changed and (actual_cpus is None or actual_cpus < sizing.cpus - 0.01)
        ) or ("Memory" in changes and actual_memory < sizing.memory_bytes):
            raise RuntimeError(
                f"Docker did not apply the {sizing.tier!r} CPU/RAM repair; "
                "the existing container and its files have been retained"
            )
        logger.info("Repaired Docker limits on reconnect", runtime_id=runtime.id, tier=sizing.tier)

    async def close(self) -> None:
        if self._client is not None:
            try:
                await self._client.close()
            except Exception as e:
                logger.debug("Failed to close Docker client", error=str(e))
            finally:
                self._client = None

    def classify_error(self, exc: Exception) -> SandboxFailureKind:
        if isinstance(exc, SandboxGoneError):
            return SandboxFailureKind.SANDBOX_GONE
        return super().classify_error(exc)

    def is_transient_error(self, exc: Exception) -> bool:
        # By type first: a bare TimeoutError (a bound on a daemon call) or a
        # lost connection to the daemon carries no words to match.
        if isinstance(
            exc,
            (_SetupRetryError, TimeoutError, ConnectionError, aiohttp.ClientConnectionError),
        ):
            return True
        msg = str(exc).lower()
        transient_markers = (
            "connection refused",
            "connection reset",
            "connection aborted",
            "broken pipe",
            "timed out",
            "timeout",
        )
        return any(marker in msg for marker in transient_markers)



# ---------------------------------------------------------------------------
# Utilities
# ---------------------------------------------------------------------------


def _read_source(source: bytes | str) -> bytes:
    """Read file content from bytes or a local file path."""
    if isinstance(source, str):
        with open(source, "rb") as f:
            return f.read()
    return source


def _upload_tar(entries: Sequence[tuple[bytes, str]], uid: int, gid: int) -> bytes:
    """A ``put_archive`` tar of ``(content, absolute path)`` stamped with now.

    Extraction applies each entry's mtime, which ``TarInfo`` leaves at 0, so
    every upload landed at the epoch and a same-size rewrite changed neither
    half of the ``(mtime, size)`` stamp the sandbox detects changes by. A float
    mtime is written as a PAX record, which keeps its sub-second part.
    """
    now = time.time()
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w", format=tarfile.PAX_FORMAT) as tar:
        for data, dest_path in entries:
            info = tarfile.TarInfo(name=dest_path.lstrip("/"))
            info.size = len(data)
            info.mode = 0o644
            info.uid, info.gid = uid, gid
            info.mtime = now
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def _shell_escape(value: str) -> str:
    """Shell-escape a value for use in an export command."""
    return "'" + value.replace("'", "'\\''") + "'"


def _is_container_gone(exc: Exception) -> bool:
    """Check if an exception indicates the container no longer exists."""
    msg = str(exc).lower()
    return "no such container" in msg or "not found" in msg or "409" in msg
