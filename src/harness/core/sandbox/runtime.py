"""Abstract runtime and provider interfaces for sandbox backends."""

import asyncio
import base64
import shlex
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Sequence
from contextlib import aclosing
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import TYPE_CHECKING, Any, ClassVar, Literal
from typing_extensions import TypedDict

import structlog

from src.utils.refusals import refused

from .asset_installer import AssetInstaller
from .runtime_capabilities import (
    AssetRepair as AssetRepair,
    BrowserArtifactProvider as BrowserArtifactProvider,
    RuntimeHealth as RuntimeHealth,
)

if TYPE_CHECKING:
    from harness.core.sandbox.platform_secrets import (
        ReconciledPlatformSecret,
        ResolvedPlatformSecret,
    )


logger = structlog.get_logger(__name__)

RuntimePhase = Literal["checking", "downloading", "installing"]


class _RuntimeProgress(TypedDict):
    phase: RuntimePhase
    reused: int
    downloaded: int
    total: int


ProgressReporter = Callable[[_RuntimeProgress], Awaitable[None]]

# Scoped to a claimed start. A reconnect on an already running computer
# must never publish a spurious transition back to starting.
runtime_progress: ContextVar[ProgressReporter | None] = ContextVar(
    "runtime_progress", default=None
)


# How long a call waits for a lazy init before it reports the sandbox as still
# starting: an archived restore's own budget.
READY_WAIT_S = 300.0


class SandboxTransientError(RuntimeError):
    """Transient sandbox transport error.

    Raised when an operation fails due to transient transport issues and cannot be
    safely retried automatically.
    """


class SandboxRateLimitedError(SandboxTransientError):
    """The provider refused the call for its rate limit.

    More calls of the same kind only draw more refusals until its window
    refills, so a caller with many to make stops instead of working through them.
    """


class SandboxGoneError(RuntimeError):
    """The sandbox no longer exists (deleted, expired, or in an unrecoverable state).

    Callers should create a fresh sandbox and restore files from backup.
    """

    def __init__(self, sandbox_id: str, message: str = ""):
        self.sandbox_id = sandbox_id
        full_msg = f"Sandbox {sandbox_id} is gone"
        if message:
            full_msg += f": {message}"
        super().__init__(full_msg)


class DiskCopyTooLarge(RuntimeError):
    """What is on a sandbox does not fit the disk it was to be copied onto."""

    def __init__(self, need_bytes: int, free_bytes: int):
        self.need_bytes = need_bytes
        self.free_bytes = free_bytes
        super().__init__(f"{need_bytes} bytes to copy and {free_bytes} free")


class SandboxHostUnavailableError(SandboxTransientError):
    """The provider refused to start the sandbox while its host recovers.

    Carries the provider's own wording, which tells the person to retry in a
    few moments; the sandbox and its files are still there.
    """

    def __init__(self, sandbox_id: str, message: str):
        self.sandbox_id = sandbox_id
        super().__init__(message)


class SandboxStillStartingError(SandboxTransientError):
    """A call gave up waiting on the reconnect it met, which goes on running.

    A verdict for the call: joining the same reconnect again would only wait
    again, so the call ends here and the next one joins it or finds it done.
    "Starting" is in its message, which is what renders the retry card.
    """


class SandboxHostLostError(SandboxGoneError):
    """The sandbox's host has been unavailable long enough to rebuild elsewhere.

    Gone to every handler, so the start rebuilds from the backed-up files, but
    the sandbox may come back with files the backup lacks, so it is never
    deleted. ``outage_since`` is the outage that authorized the rebuild: the
    host can come back while it runs, and a start that resumes the sandbox
    meanwhile ends that outage, which is what refuses the replacement.
    """

    def __init__(
        self, sandbox_id: str, reason: str, *, outage_since: datetime | None = None
    ):
        self.outage_since = outage_since
        super().__init__(sandbox_id, reason)


class HostUnavailablePolicy(ABC):
    """How long a sandbox waits for its recovering host before it is rebuilt.

    The caller keeps the outage's clock, because the outage outlives any one
    handle on the sandbox. A refusal starts it and the sandbox coming up ends
    it; a clock left running would cut the next outage short.
    """

    @abstractmethod
    async def rebuild_now(
        self, sandbox_id: str, stuck_in: str | None = None
    ) -> datetime | None:
        """The host refused to start *sandbox_id*, or left it in *stuck_in*.

        When the outage that authorizes rebuilding instead began, or None to
        keep waiting for the host. A sandbox stuck in a transition counts only
        while it stays in that one, since a slow transition is also sighted.
        """

    @abstractmethod
    async def observed(self, sandbox_id: str, state: str) -> None:
        """A read found *sandbox_id* in *state*: if a clock caught it stuck in
        another transition, it moved on, and that outage is over."""

    @abstractmethod
    async def reconnected(self, sandbox_id: str) -> bool | None:
        """*sandbox_id* came up, so its host is back.

        True while the machine still names it. False when the machine named it
        and names another by now: a rebuild during the outage replaced it, and
        it must go unused. None when the machine has not named it yet, as for a
        sandbox still being built to replace another.
        """


class SandboxFailureKind(str, Enum):
    """What a failed sandbox operation actually means.

    Exists so callers never have to infer "the file isn't there" from "the call
    didn't work". ``UNKNOWN`` is a first-class outcome, not a fallback bucket:
    a status-less transport failure is genuinely undecidable from the exception
    alone and must be confirmed against the runtime rather than guessed at.
    """

    PATH_ABSENT = "path_absent"  # positively identified per-path not-found
    SANDBOX_GONE = "sandbox_gone"  # the sandbox itself is not there
    TRANSIENT = "transient"  # transport-level, may succeed on retry
    UNKNOWN = "unknown"  # undecidable — never treat as absence


class RuntimeState(str, Enum):
    """Possible states of a sandbox runtime."""

    RUNNING = "running"
    STOPPED = "stopped"
    STARTING = "starting"
    STOPPING = "stopping"
    ARCHIVED = "archived"
    ARCHIVING = "archiving"
    ERROR = "error"


@dataclass
class ExecResult:
    """Result of a shell command execution."""

    stdout: str
    stderr: str
    exit_code: int
    # The provider kept only the head of stdout (``exec_output_cap``), so a
    # caller parsing its last line reads a cut one rather than a bad one.
    stdout_truncated: bool = False


@dataclass
class PreviewInfo:
    """Preview URL info for a service running in the sandbox.

    ``browser_ready`` False means a browser cannot use ``url`` itself, so the
    server hands it a proxied URL instead and never this one: ``url`` answers
    only a request carrying ``auth_headers``, which a browser cannot add, or,
    when ``process_local``, only this process, through a forward its
    connection to the machine holds for as long as that connection lives. The
    headers stay out of the repr because they are a live credential for the
    sandbox's ports.
    """

    url: str
    token: str | None
    auth_headers: dict[str, str] = field(default_factory=dict, repr=False)
    browser_ready: bool = True
    process_local: bool = False


class PreviewPortInUse(RuntimeError):
    """The port asked for is held by something else on the computer. One
    message for every place that finds it, since the agent reads it as the
    preview tool's result and the routes answer it as their 409."""

    def __init__(self, port: int) -> None:
        super().__init__(
            f"Port {port} is already in use on this computer. Choose another port."
        )
        self.port = port


@dataclass
class SessionCommandResult:
    """Result of a command executed in a background session."""

    cmd_id: str
    exit_code: int | None  # None = still running
    stdout: str
    stderr: str


@dataclass
class SessionState:
    """A session on the machine, and whether a command in it is still running."""

    session_id: str
    running: bool


@dataclass(frozen=True, slots=True)
class MetricSample:
    """One resource reading of a sandbox, in the same units for every provider.

    ``cpu_used_pct`` is the share of the sandbox's own CPUs in use, 0 to 100.
    ``mem_used_bytes`` includes the page cache, ``mem_cache_bytes`` of it,
    which is how Daytona reports it; E2B reports use without the cache, and
    its provider adds the cache back. A size or a reading the provider did
    not report is None, never 0: an E2B
    template built before envd 0.2.4 reports no disk at all, and a missing
    total read as 0 would turn every peak into a division by zero downstream.
    """

    timestamp: datetime
    cpu_used_pct: float
    cpu_count: float | None = None
    mem_used_bytes: int | None = None
    mem_cache_bytes: int | None = None
    mem_total_bytes: int | None = None
    disk_used_bytes: int | None = None
    disk_total_bytes: int | None = None


@dataclass(frozen=True, slots=True)
class SandboxAllocation:
    """What the provider holds for a sandbox now: its state and its size.

    A sandbox is never resized, so its size is the one every run on it had.
    A size the provider does not report is None.
    ``archive_after_s`` is how long the sandbox may sit stopped before the
    provider archives it, which ends the hold on its disk; None where it is
    never archived, or the provider does not say when.
    """

    # None for a state the provider names that says neither up nor down.
    state: RuntimeState | None
    cpu: float | None = None
    memory_gb: float | None = None
    disk_gb: float | None = None
    archive_after_s: int | None = None


@dataclass(frozen=True, slots=True)
class SandboxCostHour:
    """What the provider bills for a sandbox in one clock hour.

    In US dollars at its list price, before any credit or discount of the
    account's. A stopped sandbox that keeps its memory is billed for it with
    its disk, in one amount (``paused``); one that keeps its disk alone,
    ``stopped``. ``usd_other`` is whatever else the bill holds, so the parts
    add up to it. ``priced`` is False while part of the hour has no price yet.
    """

    hour: datetime
    running_seconds: float = 0.0
    vcpu_seconds: float = 0.0
    memory_gib_seconds: float = 0.0
    paused_gib_seconds: float = 0.0
    stopped_gib_seconds: float = 0.0
    usd_cpu: float = 0.0
    usd_memory: float = 0.0
    usd_disk: float = 0.0
    usd_paused: float = 0.0
    usd_stopped: float = 0.0
    usd_other: float = 0.0
    priced: bool = True


# A failed exec is not evidence of a missing file. Only the reader can
# report that, and an empty file must also have a positive response.
_READ_RANGE = """
import base64, os, stat, sys
path, offset, size = sys.argv[1:]
try:
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
except FileNotFoundError:
    print("missing")
else:
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        raise OSError("Not a regular file")
    with os.fdopen(fd, "rb") as stream:
        stream.seek(int(offset))
        print("data:" + base64.b64encode(stream.read(int(size))).decode("ascii"))
"""

# One ranged read of a streamed download. Large enough that a file costs few
# execs, small enough that a stream holds little memory at any moment.
STREAM_CHUNK_BYTES = 8 * 1024 * 1024
# The most of one file a download holds, so a machine cannot fill the memory
# every other user's turns share: what the file relay accepts
# (RELAY_MAX_BYTES). A machine of the person's own is held to it, and a call's
# deadline takes a download of unknown size to be this large.
DOWNLOAD_MAX_BYTES = 256 * 1024 * 1024
# The most of a command's output one ``exec`` brings back, so one runaway
# command cannot take the server's memory (``providers/_output_cap.py``).
OUTPUT_CAP = 32 * 1024 * 1024
# The most of its output an ``exec_read`` brings back: a command that prints a
# file it has already sized, whole, as base64, or a Glob's or Grep's entries,
# about a million paths (``search_found``). Room for a 64 MiB file
# (``workspace_file_containment.EXEC_READ_MAX_BYTES``) and its framing, and
# under the ~128 MiB a Daytona exec fails at.
READ_OUTPUT_CAP = 96 * 1024 * 1024
# The deadline of a sandbox call whose arguments say nothing longer.
CALL_DEADLINE_S = 120.0


class StreamProcess(ABC):
    """One process in the sandbox whose stdin and stdout stream both ways for as long as it runs.

    A stream is faithful to lines, not bytes, which is what a line protocol
    such as stream-json needs and all that every provider can promise: input
    may reach the process only once a write ends its line, output may gain a
    final newline, output bytes that are not UTF-8 read as U+FFFD, and where
    the provider takes input as text, ``write`` raises ValueError on input that
    is not UTF-8.

    A signal reaches every process the command started, unless one left its
    process group (``setsid``). The exit status
    follows the shell's convention, as ``exec`` reports it on every provider:
    a process a signal ended reads 128 plus the signal's number (137 for a
    kill, 143 for a TERM). -1 means the stream failed, which ``failure`` says
    why, or the provider could not say how the process ended.
    """

    stdout: asyncio.StreamReader
    # Never mixed into stdout, which carries a protocol.
    stderr: asyncio.StreamReader

    @property
    @abstractmethod
    def returncode(self) -> int | None:
        """None while it runs."""

    @property
    @abstractmethod
    def failure(self) -> str | None:
        """Why the stream failed and killed the process (it lost track of it,
        could not signal it, lost a send to it, or too much output went
        unread); None unless it failed."""

    @abstractmethod
    async def write(self, data: bytes) -> None:
        """Send *data* to its stdin after every earlier write.

        Raises ConnectionError once the process ended or the stream was lost,
        and ValueError, sending none of it, where the provider takes text and
        whole lines: on bytes that are not UTF-8, or on a line it would hold
        past its line limit.
        """

    @abstractmethod
    async def write_eof(self) -> bool:
        """Close its stdin after every earlier write.

        False, with nothing done, where the provider cannot, so the caller
        ends the process another way.
        """

    @abstractmethod
    async def wait(self) -> int:
        """Its exit status, once it ended and both readers reached EOF."""

    @abstractmethod
    async def terminate(self) -> None:
        """SIGTERM the command and what it started in its process group; a
        no-op once it ended."""

    @abstractmethod
    async def kill(self) -> None:
        """SIGKILL the command and what it started in its process group; a
        no-op once it ended."""

    @abstractmethod
    async def close(self) -> None:
        """Free what the stream holds on the provider, killing a process still
        running. Safe to call again, and to cancel: the teardown still runs."""


class SandboxRuntime(ABC):
    """Primitive operations that vary per sandbox provider.

    Each provider (Daytona, Docker, etc.) implements this interface to expose
    a uniform execution surface to Sandbox.
    """

    full_only_imports: frozenset[str] = frozenset()

    @property
    @abstractmethod
    def id(self) -> str:
        """Unique identifier for this runtime instance."""
        ...

    @property
    @abstractmethod
    def working_dir(self) -> str:
        """Default working directory inside the sandbox (sync, may return cached/default)."""
        ...

    @property
    def proxy_domain(self) -> str | None:
        """Hostname of the sandbox proxy (e.g. 'sandbox-abc123.proxy.example.com'). None if unsupported."""
        return None

    @property
    def image_prebuilt(self) -> bool:
        """Whether the sandbox was born on an image that already holds the
        dependencies, so setup can skip installing them."""
        return False

    async def fetch_working_dir(self) -> str:
        """Fetch and cache the working directory (async). Override if working_dir requires I/O."""
        return self.working_dir

    # -- Lifecycle --

    @abstractmethod
    async def start(self, timeout: int = 120) -> None:
        """Start the runtime."""
        ...

    async def recover_from_error(self, timeout: int = 120) -> None:
        """Bring an errored runtime back.

        Providers without a recovery verb restart it. One that can tell a
        runtime will never come back raises SandboxGoneError instead.
        """
        await self.start(timeout=timeout)

    @abstractmethod
    async def stop(self, timeout: int = 60, *, force: bool = False) -> None:
        """Stop the runtime, forcefully when the provider supports it."""
        ...

    @abstractmethod
    async def delete(self) -> None:
        """Permanently delete the runtime."""
        ...

    @abstractmethod
    async def get_state(self) -> RuntimeState:
        """Return the current lifecycle state."""
        ...

    # Whether ``update_env`` can rewrite a sandbox's env after create. Where it
    # cannot, the env is fixed for the sandbox's life.
    updates_env: ClassVar[bool] = False

    # The stdout one ``exec`` keeps before cutting the rest.
    exec_output_cap: ClassVar[int] = OUTPUT_CAP
    # The stdout one ``exec_read`` keeps; a read that prints a file has to fit
    # under it. A runtime that cannot keep more than ``exec_output_cap`` leaves
    # both the same.
    read_output_cap: ClassVar[int] = OUTPUT_CAP

    async def update_env(
        self, env: dict[str, str], *, unset: Sequence[str] = ()
    ) -> None:
        """Set/unset sandbox-level env vars; providers without support raise."""
        raise NotImplementedError(
            f"{type(self).__name__} does not support sandbox env updates"
        )

    async def replace_env(self, env: dict[str, str]) -> bool:
        """Make *env* the sandbox's whole env, for a provider whose
        ``converges_env`` is set (others raise); True when it changed."""
        raise NotImplementedError(
            f"{type(self).__name__} does not support replacing the sandbox env"
        )

    # The regular expression a platform Secret's placeholder matches in full,
    # for a provider that gives each sandbox a placeholder of its own; None
    # where every sandbox holds the one the rollout registered.
    platform_secret_pattern: ClassVar[str | None] = None

    async def update_secrets(self, secrets: dict[str, str]) -> None:
        """Attach provider-managed secret bindings; providers without support raise."""
        raise NotImplementedError(
            f"{type(self).__name__} does not support platform secrets"
        )

    async def refresh_state(self) -> RuntimeState:
        """Refresh and return lifecycle state; defaults to ``get_state``."""

        return await self.get_state()

    async def release_memory(self) -> bool:
        """Let go of the memory a stopped sandbox still holds, keeping its disk.

        True when nothing is held any more; False, with nothing done, where the
        sandbox is not at rest, since letting go would end its work. A kind
        whose stop keeps no memory has nothing to do.
        """
        return True

    async def end_processes(self) -> None:
        """End every process the sandbox runs, or would run on with once it
        starts again, and leave it running or stopped as it was. A kind whose
        stop ends them itself, once it has let go of its memory
        (``release_memory``), has nothing to do."""

    async def note_activity(self) -> None:
        """Count use the provider cannot see, such as an open preview, as activity.

        A no-op wherever the provider sees that use itself: Daytona counts
        traffic through its preview proxy, and Docker never stops on idle.
        """

    async def hold_awake(self, seconds: int) -> bool:
        """Keep the machine from idle sleep for ``seconds``, while work the
        machine cannot see (a turn thinking between its calls) is under way.
        False where the machine never sleeps on its own, so the caller stops
        asking.
        """
        return False

    # -- Call deadlines --

    def exec_deadline_s(self, timeout: float) -> float:
        """The deadline for a call around ``exec`` given ``timeout``. A runtime
        may wait up to ``timeout`` for a free channel before it runs the
        command up to ``timeout`` (SSH's command slots), so a deadline near
        ``timeout`` cuts a command that was only queued."""
        return 2 * timeout + 60

    def transfer_deadline_s(self, size: int | None) -> float:
        """The deadline for a call moving ``size`` bytes; None is a download,
        whose size is unknown until it arrives. It allows 256 KiB/s, a slow
        uplink of a self-hosted server, so a runtime that lets its own
        transfers run slower overrides it, or the deadline cuts a transfer the
        runtime still allows."""
        moved = DOWNLOAD_MAX_BYTES if size is None else size
        return max(CALL_DEADLINE_S, 60 + moved / (256 * 1024))

    def upload_files_deadline_s(self, sizes: Sequence[int]) -> float:
        """The deadline for an ``upload_files`` of files this large. One
        transfer of their sum, unless the runtime sends them apart, each
        under its own bound, which it then allows for here."""
        return self.transfer_deadline_s(sum(sizes))

    # -- Execution --

    @abstractmethod
    async def exec(
        self, command: str, timeout: int = 60, *, env: dict[str, str] | None = None
    ) -> ExecResult:
        """Run a shell command and return the result, from the sandbox's own
        working directory. A caller that needs another one says so in the
        command, because one computer holds several workspace folders and the
        turn, not the machine, decides which of them is its.

        ``stdout`` carries both of the command's streams, in the order they
        were written, because callers read one combined transcript. ``stderr``
        is set only when the runtime could not run the command at all. ``env``
        reaches that command alone, so a secret in it is in no file and no
        command line."""
        ...

    async def exec_as_root(
        self, command: str, timeout: int = 60, env: dict[str, str] | None = None
    ) -> ExecResult:
        """``exec`` as root, for work the sandbox's own user must not be able
        to do, such as mounting. A runtime whose commands already run as root
        keeps this default."""
        return await self.exec(command, timeout, env=env)

    async def exec_read(self, command: str, timeout: int = 60) -> ExecResult:
        """``exec`` for a command whose output the server reads whole as data,
        such as a file printed whole after a check of its size, or a search's
        paths or matches (``search_found``), kept up to ``read_output_cap``
        rather than ``exec_output_cap``. A runtime with no larger cap keeps
        this default."""
        return await self.exec(command, timeout)

    async def open_stream(self, command: str, *, keep_awake: bool = True) -> StreamProcess:
        """Start ``bash -c command`` as the user ``exec`` runs as, its pipes
        streaming both ways until it ends.

        For a process that speaks a protocol over its pipes for a whole turn,
        which neither ``exec`` nor a session can carry: both are bounded and
        read output only after the fact. It starts where the provider starts
        commands, and no login or interactive startup file runs before it, so a
        caller that needs a folder, a variable or a PATH says so in the
        command. The one exception is Daytona's: the command runs inside a
        session whose shell is zsh where the image has it, which reads
        ``/etc/zshenv`` and ``~/.zshenv`` as it starts, and Daytona's API has no
        way to start without it. A runtime with no way to stream raises
        NotImplementedError.

        An open stream counts as use where the provider stops a computer on
        its own idle deadline; ``keep_awake`` False opens one that does not,
        so a reader that only watches, such as a job's progress, never keeps
        a computer from stopping. Kinds without such a deadline ignore it.
        """
        raise NotImplementedError(
            f"{type(self).__name__} does not support streaming a process"
        )

    async def login_home(self) -> str:
        """The home ``~`` names for the user commands run as; empty when the
        machine does not say."""
        result = await self.exec('printf %s "$HOME"', timeout=15)
        home = result.stdout.strip() if result.exit_code == 0 else ""
        return home if home.startswith("/") else ""

    # Whether ``login_config_home`` asks the machine. One that does not
    # answers without reaching it, so its answer is no call the machine served.
    says_config_home: ClassVar[bool] = False

    async def login_config_home(self) -> str:
        """That user's ``$XDG_CONFIG_HOME``, which places LangAlpha's config
        folder (its Claude Code tokens) on a machine of the user's own; empty
        when unset or not said. Only an SSH machine says: no other keeps one."""
        return ""

    # -- File I/O --

    @abstractmethod
    async def upload_file(self, content: bytes, dest_path: str) -> None:
        """Upload a single file to the sandbox."""
        ...

    @abstractmethod
    async def upload_files(self, files: list[tuple[bytes | str, str]]) -> None:
        """Upload multiple files in one operation.

        Each tuple is (source, destination_path) where source is either
        bytes content or a local file path string.
        """
        ...

    async def download_file(self, path: str) -> bytes:
        """A whole file from the sandbox, read through ``download_file_stream``
        and refused once it passes ``DOWNLOAD_MAX_BYTES``.

        Raises:
            ValueError: The file is larger than ``DOWNLOAD_MAX_BYTES``.
        """
        data = bytearray()
        async with aclosing(self.download_file_stream(path)) as stream:
            async for chunk in stream:
                data += chunk
                if len(data) > DOWNLOAD_MAX_BYTES:
                    refused(
                        logger,
                        "sandbox.download_cap",
                        "Download of %s refused: it is larger than the %d bytes a "
                        "download holds",
                        path,
                        DOWNLOAD_MAX_BYTES,
                        key=path,
                    )
                    raise ValueError(
                        f"{path} is larger than the {DOWNLOAD_MAX_BYTES} bytes a download holds"
                    )
        return bytes(data)

    async def download_file_stream(self, path: str) -> AsyncIterator[bytes]:
        """Yield a file's bytes in order without ever holding the whole file.

        The default reads one range per exec, which every runtime can run and
        which keeps each exec's output far below any provider's output limit.
        A provider with a native streaming download should override it.
        """
        offset = 0
        while True:
            command = shlex.join(
                ["python3", "-I", "-S", "-c", _READ_RANGE, path, str(offset), str(STREAM_CHUNK_BYTES)]
            )
            result = await self.exec(command, timeout=120)
            reply = result.stdout.strip()
            if result.exit_code != 0 or result.stdout_truncated:
                raise RuntimeError(f"Ranged read of {path} failed at byte {offset}")
            if offset == 0 and reply == "missing":
                raise FileNotFoundError(path)
            if not reply.startswith("data:"):
                raise RuntimeError(f"Ranged read of {path} failed at byte {offset}")
            chunk = base64.b64decode(reply[5:], validate=True)
            if chunk:
                yield chunk
            if len(chunk) < STREAM_CHUNK_BYTES:
                return
            offset += len(chunk)

    @abstractmethod
    async def list_files(self, directory: str) -> list[dict[str, Any]]:
        """List files in a directory."""
        ...

    # -- Capabilities & metadata --

    # Whether the provider can move a stopped sandbox to cold storage.
    archives: ClassVar[bool] = False

    async def archive(self) -> None:
        """Archive the runtime for later restoration.

        Not all providers support this; the default raises NotImplementedError.
        """
        raise NotImplementedError

    # Whether the provider stops an idle sandbox on its own, on an interval
    # the server can set.
    autostops: ClassVar[bool] = False

    async def set_autostop_interval(self, minutes: int) -> None:
        """Set the idle auto-stop interval in minutes (0 disables auto-stop).

        Not all providers support this; the default raises NotImplementedError.
        """
        raise NotImplementedError

    # -- Sessions (background processes) --

    @abstractmethod
    async def create_session(self, session_id: str) -> None:
        """Create a named session for background command execution."""
        ...

    @abstractmethod
    async def session_execute(self, session_id: str, command: str) -> str:
        """Start ``command`` in the background in a session; return its command id."""
        ...

    @abstractmethod
    async def session_command_logs(
        self, session_id: str, command_id: str
    ) -> SessionCommandResult:
        """Get stdout/stderr logs of a session command."""
        ...

    @abstractmethod
    async def session_logs(self, session_id: str) -> SessionCommandResult | None:
        """Logs and exit code of the session's latest command, or None when the
        session does not exist."""
        ...

    @abstractmethod
    async def list_sessions(self) -> list[SessionState]:
        """Every session on the machine."""
        ...

    @abstractmethod
    async def delete_session(self, session_id: str) -> None:
        """Delete a session and stop what runs in it."""
        ...

    async def get_preview_url(self, port: int, expires_in: int = 3600) -> PreviewInfo:
        """Get a signed preview URL for a service running on the given port.

        Not all providers support this; the default raises NotImplementedError.
        """
        raise NotImplementedError("Preview URLs not supported by this runtime")

    async def get_preview_link(self, port: int) -> PreviewInfo:
        """Get a standard (non-signed) preview URL for a service running on the given port.

        Returns PreviewInfo with ``auth_headers`` populated for authenticated
        requests. Unlike signed URLs, this token resets on sandbox restart.
        Used for health checks.
        """
        raise NotImplementedError("Preview links not supported by this runtime")

    async def get_metadata(self) -> dict[str, Any]:
        """Return provider-specific metadata about the runtime."""
        return {"id": self.id, "working_dir": self.working_dir}


class SandboxProvider(ABC):
    """Factory that creates and reconnects to sandbox runtime instances.

    The class attributes are facts about the backend, read off the class
    (``provider_class(kind)``) by a caller that holds only a computer's kind,
    since building a provider can set up its client.
    """

    # The backend's name as a person reads it.
    label: ClassVar[str]

    # Stateless policy for setup and subsequent workspace syncs.
    asset_installer: ClassVar[AssetInstaller] = AssetInstaller()
    # Whether its sandboxes run off this host, where only a publicly routable
    # address reaches the server.
    runs_remote: ClassVar[bool] = True
    # Whether its sandboxes see this host's loopback under another name, so a
    # loopback relay base must be rewritten for them to dial it.
    reaches_host_through_alias: ClassVar[bool] = False
    # Whether a computer on it may be kept always-on, which a hosted provider
    # bills for around the clock, or cannot do past its cap on one run.
    holds_always_on: ClassVar[bool] = True
    # The environment variable naming this backend's platform-secret namespace,
    # a deployment-unique prefix so two deployments sharing one provider
    # account never reconcile one Secret. None where the egress layer cannot
    # substitute platform secrets.
    platform_secret_namespace_env: ClassVar[str | None] = None
    # Whether a sandbox that once held plaintext can be scrubbed in place: its
    # env rewritten, and every process purged by a stop.
    scrubs_platform_secrets: ClassVar[bool] = False
    # False where the machine is not the server's to replace: a lost one waits
    # for its owner to bring it back, and is never rebuilt from a backup.
    recreatable: ClassVar[bool] = True
    # False where the owner brings and pays for the machine, so no plan cap
    # (computers, always-on) counts it.
    metered: ClassVar[bool] = True
    # Whether ``metrics_since`` can answer, so a caller holding only the kind
    # skips building a provider for one that never will.
    reports_metrics: ClassVar[bool] = False
    # Whether ``create`` takes ``copy_of``: a sandbox of another size with
    # everything the old one's disk holds, programs installed on it included.
    copies_disk: ClassVar[bool] = False
    # Whether ``allocation`` can answer, read the same way.
    reports_allocation: ClassVar[bool] = False
    # Whether ``cost_hours`` can answer, read the same way. Only for a provider
    # whose bill the sandbox's size and hours do not give.
    reports_costs: ClassVar[bool] = False
    # True where the machine outlives every create, so a change to the env
    # this deployment gives a new computer reaches it only by being written
    # again at each open (``SandboxRuntime.replace_env``).
    converges_env: ClassVar[bool] = False
    # Whether the file mount may run on the machine. It needs root and
    # /dev/fuse, which a machine the server does not own need not grant.
    mounts_livefs: ClassVar[bool] = True
    # Whether this kind's machines set the agent's browser up themselves
    # (``browser_runtime/install.py``) rather than having it from the sandbox
    # image: a machine someone brings has only what it has.
    installs_browser: ClassVar[bool] = False
    # Whether the server converges this kind's machines onto the tool table
    # (``toolset_runtime``) as root. Today it is ``not installs_browser``, since
    # a machine that sets the browser up itself has its tools another way, but
    # it is a fact of its own: the table will carry packages a machine someone
    # brings takes too, while the browser there stays its own setup.
    serves_toolset: ClassVar[bool] = True
    # The layout version a sandbox whose manifest has no stamp was made at, so
    # a failed first manifest write cannot replay older layout moves.
    first_layout_version: ClassVar[int] = 1
    # What a new computer is called until its owner names it. A user reads the
    # name before anything else about the machine, so it says where it runs.
    default_computer_name: ClassVar[str] = "Cloud computer"
    # Whether a file read or write here runs as the user a command runs as, so
    # a file call may reach the whole machine without reaching anything a
    # command there cannot.
    files_as_command_user: ClassVar[bool] = True

    @classmethod
    def platform_secret_name(cls, name: str) -> str:
        """The form of a Secret's name a sandbox asks this backend for."""
        return name

    @classmethod
    def reports_own_disk(cls, settings: Any) -> bool:
        """Whether a sandbox built from *settings* measures its own disk, rather
        than its host's."""
        return True

    @classmethod
    async def default_root_dir(
        cls, taken: Callable[[], Awaitable[Collection[str]]]
    ) -> str | None:
        """The folder a new computer here works in unless told otherwise, on a
        machine whose paths are not the deployment's configured root; None
        where they are. *taken* reads the roots of its owner's other computers
        of this kind, for a kind that needs them."""
        return None

    @classmethod
    def trusted_host(cls, sandbox: Any) -> bool:
        """Whether what the deployment holds may reach this kind's machines,
        under the *sandbox* section.

        False where the machine belongs to the person who added it and the
        deployment has not vouched for it: no host-resolved MCP env, no
        platform Secret, no bot credential. The data token goes there either
        way: it is minted for that one computer and that user, lasts an hour,
        and ends at stop.
        """
        return True

    @property
    def channel(self) -> str | None:
        """How calls reach this provider's machines, for traces and metrics,
        where the kind alone does not say; None where it does."""
        return None

    async def reconcile_platform_secrets(
        self, secrets: "Sequence[ResolvedPlatformSecret]"
    ) -> "list[ReconciledPlatformSecret]":
        """Create/update provider-managed Secrets; capability-absent by default."""
        raise NotImplementedError(
            f"{type(self).__name__} does not support platform secrets"
        )

    @classmethod
    def sandbox_id_for(cls, computer_id: str) -> str | None:
        """The id a sandbox created for *computer_id* takes, known before the
        create; None where the provider hands one out."""
        return None

    @abstractmethod
    async def create(
        self,
        *,
        env_vars: dict[str, str] | None = None,
        platform_secret_bindings: dict[str, str] | None = None,
        tier: str | None = None,
        auto_stop_minutes: int | None = None,
        **kwargs: Any,
    ) -> SandboxRuntime:
        """Create a new sandbox runtime.

        Args:
            env_vars: Environment variables injected at creation time.
            platform_secret_bindings: Provider-specific secret mounts. Providers
                without managed-secret support may ignore this mapping.
            tier: Resource tier name (provider-resolved; may be ignored by
                providers without tiered sizing).
            auto_stop_minutes: Auto-stop interval override in minutes (0 disables).
            kwargs: What only some providers read: ``mcp_packages``, and
                ``computer_id``, the computer it is for, which a provider with
                a ``sandbox_id_for`` needs. ``copy_of``, only where
                ``copies_disk``: the id of a sandbox to start as a copy of. It
                is left stopped, whatever comes of the create, which raises
                ``DiskCopyTooLarge`` where its files do not fit.
                ``on_created``, there too: called with the new id before the
                copy, which takes a while, so that its caller can have it
                deleted should this process not live to.
        """
        ...

    @abstractmethod
    async def get(self, sandbox_id: str) -> SandboxRuntime:
        """Reconnect to an existing sandbox runtime by ID."""
        ...

    async def prepare_reconnect(
        self, runtime: SandboxRuntime, *, tier: str | None = None
    ) -> None:
        """Providers with mutable limits can repair an existing runtime before use."""

    async def allocation(self, sandbox_id: str) -> SandboxAllocation:
        """The sandbox's state and size, read from the provider without connecting.

        A lookup only, so a stopped or paused sandbox stays as it is. Raises
        when the provider cannot answer, and as ``classify_error`` reads
        ``SANDBOX_GONE`` when the sandbox no longer exists. Only a provider
        with ``reports_allocation`` answers.
        """
        raise NotImplementedError(f"{type(self).__name__} reports no allocation")

    async def cost_hours(
        self, sandbox_id: str, since: datetime, until: datetime
    ) -> list[SandboxCostHour]:
        """What the provider bills for the sandbox from *since* to *until*, both
        on the hour: one entry for each hour that cost anything, oldest first.

        Read from the provider's bill, so it answers for a deleted sandbox too,
        and the last hours of it are not all there yet. Only a provider with
        ``reports_costs`` answers.
        """
        raise NotImplementedError(f"{type(self).__name__} reports no costs")

    @property
    def default_archive_after_s(self) -> int | None:
        """How long this provider is configured to keep a new sandbox stopped
        before archiving it; None where it never archives one."""
        return None

    async def metrics_since(
        self,
        sandbox_id: str,
        since: datetime,
        *,
        until: datetime | None = None,
    ) -> list[MetricSample]:
        """The sandbox's resource samples taken after *since*, oldest first.

        Strictly after *since*, so a caller passing the last sample it kept
        never folds that sample twice; up to *until*, or now. Read from the
        provider's own history without connecting, which would resume a
        paused sandbox. Empty where the backend keeps no history (Docker, an
        SSH machine). A provider failure raises; the caller decides what a
        missed reading costs.
        """
        return []

    @abstractmethod
    async def close(self) -> None:
        """Release provider resources (HTTP clients, etc.)."""
        ...

    async def remove_abandoned(self, ref: str) -> bool:
        """Delete *ref*, a sandbox no computer names any more: one a create of
        this provider gave up on, or one a computer left when it moved away.

        True once nothing answers to *ref*; False while the backend refuses to
        delete it yet, as it does mid-transition. A provider whose creates
        report a sandbox by another name than its id (``abandoned``) looks up
        both.
        """
        if not self.recreatable:
            raise NotImplementedError(f"{type(self).__name__} never deletes a machine")
        try:
            await (await self.get(ref)).delete()
        except Exception as e:
            if self.classify_error(e) is SandboxFailureKind.SANDBOX_GONE:
                return True
            if self.is_transition_in_progress(e):
                return False
            raise
        return True

    def is_transient_error(self, exc: Exception) -> bool:
        """Return True if *exc* is a transient error that may be retried.

        Providers should override to classify provider-specific errors.
        """
        return False

    def is_host_unavailable(self, exc: Exception) -> bool:
        """True when a start failed because the sandbox's host is recovering.

        Only a backend that runs sandboxes on hosts it can lose reports this.
        """
        return False

    def is_transition_in_progress(self, exc: Exception) -> bool:
        """True when a start was refused because the sandbox is already
        changing state. Waiting settles it; sending the start again does not."""
        return False

    def classify_error(self, exc: Exception) -> SandboxFailureKind:
        """Classify *exc* into a failure kind for callers to act on.

        Providers should override with SDK-specific structured signals (status
        codes, machine-readable error codes) — never message matching, which
        breaks silently when a vendor rewords a string. Beyond the two cases
        below the default cannot tell, so everything else is honestly
        ``UNKNOWN``.

        ``FileNotFoundError`` is the one absence signal a provider can raise
        without an SDK of its own, and it is checked before
        ``is_transient_error`` because that is a message scan: a path like
        ``/data/connection.log`` would otherwise read as a connection fault.
        Without it, a provider that cannot say "this path is missing" sends
        every genuine miss to the liveness probe, which finds the sandbox alive
        and reports a transient — turning an ordinary 404 into a 503.
        """
        if isinstance(exc, FileNotFoundError):
            return SandboxFailureKind.PATH_ABSENT
        if self.is_transient_error(exc):
            return SandboxFailureKind.TRANSIENT
        return SandboxFailureKind.UNKNOWN
