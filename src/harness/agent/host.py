"""What the application an agent runs in keeps for it.

A few things the agent reads or writes live only in the application around
it, such as the ledger a handed-off command is recorded in. Each is a service
on one ``Host``, installed once where the process starts, beside the agent's
parts, and the same on every worker. ``Host()`` is an agent with no
application behind it: every service is absent, and each reader says what it
does without one.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, fields
from datetime import datetime
from typing import TYPE_CHECKING, Any, Protocol, get_args, get_type_hints, runtime_checkable

from harness.agent.provenance.trace import RelayBatch

if TYPE_CHECKING:
    from harness.config.core import MCPServerConfig


class ComputerWatch(Protocol):
    """The server's side of a turn whose computer stops answering."""

    def pauses(self, failure: BaseException) -> bool:
        """Whether the turn may stop for its computer and be resumed."""
        ...

    async def back(
        self, failure: BaseException, reach: Callable[[], Awaitable[Any]]
    ) -> bool:
        """Wait a while for the machine, trying ``reach``; whether it answers
        again."""
        ...

    async def pause(self, failure: BaseException) -> bool:
        """Stop the whole turn from a subagent of it; False when it is over."""
        ...


@runtime_checkable
class CommandLedger(Protocol):
    """The thread's record of the commands its calls handed off.

    Providing it is a promise: with a ledger, the main agent hands a command
    still running at its wait off and tells the model the command will report
    back when it ends. So the application must follow every recorded job to
    its end and deliver that report to the thread, into the running turn or
    as a new one. Without a ledger, a call waits until its command ends.
    """

    async def record_handoff(
        self,
        *,
        command_id: str,
        thread_id: str,
        user_id: str,
        workspace_id: str,
        computer_id: str,
        run_id: str | None,
        tool_call_id: str | None,
        tool: str,
        description: str,
        command_preview: str,
        log_path: str,
        job_ref: dict[str, Any],
        started_at: datetime,
        mcp_trace: list[dict[str, Any]] | None = None,
    ) -> Any:
        """Write a handed-off command's row; raises when it cannot."""

    async def command(
        self, thread_id: str, command_id: str, *, with_trace: bool = False
    ) -> Mapping[str, Any] | None:
        """The command's row, None when this thread has none by that id;
        ``with_trace`` adds the MCP calls it made (``mcp_trace``)."""

    async def spared_by_idle_sweep(self, computer_id: str) -> bool | None:
        """Whether the idle sweep never stops the computer, so nothing stops
        a command there an hour after its turn; None when there is no such
        computer."""


@dataclass(frozen=True)
class JobAddress:
    """A running job, and who is shown its live progress: the thread,
    workspace and user its call ran for, the call itself, and the lane it
    ran on (``main``, or ``task:<id>`` for a subagent's). ``job_ref`` is
    opaque to the application: the job layer's own record of where the
    job's files are on the computer, which only the job layer reads back."""

    command_id: str
    computer_id: str
    job_ref: dict[str, Any]
    thread_id: str | None = None
    workspace_id: str | None = None
    user_id: str | None = None
    tool_call_id: str | None = None
    agent: str = "main"
    run_id: str | None = None


@runtime_checkable
class JobProgress(Protocol):
    """Who watches running jobs' live progress (``LIVE_PROGRESS.md``): one
    follower a computer reads every watched job's progress file there and
    shows it to whoever may read the job's thread. A Bash or ExecuteCode call
    watches its job as it launches and unwatches it when the job ends inside
    the call; a job handed off stays watched until the application settles
    it. Without one, nothing is read."""

    async def watch(self, address: JobAddress) -> None:
        """Start showing a job's progress."""

    async def unwatch(self, address: JobAddress) -> None:
        """Stop showing the progress of a job that ended, and close it where
        it is shown."""


@runtime_checkable
class CommandOutputs(Protocol):
    """Where a person still finds what a command printed when no result
    carries it. Without one, such a call shows no output."""

    async def keep(self, address: JobAddress) -> None:
        """Remember the job of a call that was cancelled, or of a command
        still set aside at its run's end: its log is all there is of it. The
        job may still run, or be the ledger's by now."""


@runtime_checkable
class ProvenanceStore(Protocol):
    """Where the sources a turn shows are kept: the content-addressed bodies
    a source's hash names, and the sources the egress relay held for paid
    calls until a turn takes them."""

    async def store_bodies(
        self, items: Sequence[tuple[str, str, int, str | None]]
    ) -> None:
        """Keep ``(sha256, body, byte_len, content_type)`` bodies, each once
        by its hash; raises when it cannot."""

    def relay_metered(self) -> bool:
        """Whether any server's paid calls go through the relay, without
        which it holds no sources to collect or wait on."""

    async def collect_relayed(self, user_id: str, call_id: str) -> RelayBatch:
        """Take the sources the relay held for ``user_id``'s paid calls under
        ``call_id``, once; raises when it cannot read them."""

    async def relay_settling(
        self, user_id: str, call_ids: Sequence[str]
    ) -> set[str]:
        """Which of ``call_ids`` still has a paid call that a live reply may
        settle; raises when it cannot read them."""


@runtime_checkable
class StoreLock(Protocol):
    """The application's database, where every writer of a Postgres
    LangGraph store, in any worker, takes the namespace's lock."""

    def connection(self) -> AbstractAsyncContextManager[Any]:
        """A connection of the application's own pool, not the store's, for
        a transaction holding an advisory lock."""


@runtime_checkable
class ReportsPending(Protocol):
    """What is set to report back to a thread, as ThreadStatus lists it.

    Providing it is a promise too: the main agent leaves its plan open while
    anything listed here is pending, counting on that report to bring it
    back. So every item listed must reach the thread when it ends. Without
    it, the agent is never asked to close out its plan.
    """

    async def first_pending(
        self,
        thread_id: str,
        user_id: str | None,
        *,
        analysts: bool,
        kinds: Collection[str],
        since: datetime | None,
        ended_since: datetime | None,
    ) -> str | None:
        """The first type among ``kinds`` with an item set to report back to
        the thread (only those set since ``since``, and given
        ``ended_since``, those that ended since then with the report still to
        come); None when there is none. A type that cannot be read counts."""


@runtime_checkable
class UsageRecords(Protocol):
    """The computer's usage runs."""

    async def record_oom_kill(self, provider: str, sandbox_id: str) -> Any:
        """Count a SIGKILLed command against the open run on that sandbox."""


@runtime_checkable
class ArtifactRecords(Protocol):
    """The workspace's records of the files it shares."""

    async def record_creator(
        self, *, workspace_id: str, path: str, thread_id: str
    ) -> Any:
        """Name the thread the creator of the file at the workspace-relative
        ``path``, unless one is named already, when the file may be an
        artifact the user opens; raises when it cannot write."""


@runtime_checkable
class McpWords(Protocol):
    """The words an MCP server's config may name that the application
    defines, such as the credential kind in ``auth``, the argument sources
    in ``host_arguments``, the audience source in ``audience``'s
    ``role_source`` and the caller values in ``identity_headers``, which the
    harness holds as opaque names. Without it, no such word is accepted:
    nothing in the process could act on one."""

    def refusal(self, field: str, word: str) -> str | None:
        """Why ``word`` cannot stand in a server's ``field``, said so the
        operator can fix the config; None when it can."""

    def declared_by_absent(self, field: str, word: str) -> bool:
        """Whether a part this deployment does not run declares ``word``, so
        a server naming it is expected to go without here."""

    def headers_refusal(self, word: str, header_names: list[str]) -> str | None:
        """Why a server whose ``auth`` is ``word`` cannot configure
        ``header_names``, said so the operator can fix the config; None when
        it can."""

    def host_arguments_refusal(self, word: str, params: list[str]) -> str | None:
        """Why the argument source ``word`` cannot fill exactly ``params``
        of a server's ``host_arguments``, said so the operator can fix the
        config; None when it can."""

    def identity_headers_refusal(self, word: str, header_names: list[str]) -> str | None:
        """Why a server whose ``auth`` is ``word`` cannot send its caller's
        values under ``header_names`` (its ``identity_headers``), said so the
        operator can fix the config; None when it can."""


class CredentialPending(Exception):
    """Raised by ``McpDiscovery.headers`` when a server's credential has
    nothing to lend yet, such as before any user has signed in to its
    service: the server is awaiting a credential, which does not fail
    readiness, rather than failed. The message is for the operator's log."""


@dataclass(frozen=True)
class LentHeaders:
    """The headers to list a server's tools with, as the application lends
    them, and what to tell it when the server refuses them (a 401 or 403):
    the server is then awaiting a credential rather than failed, since the
    fault is the credential lent, not the server or the deployment."""

    headers: Mapping[str, str]
    #: Called once for a refusal, with its status; it returns at once, and
    #: never raises.
    refused: Callable[[int], None] | None = None


@runtime_checkable
class McpDiscovery(Protocol):
    """The headers the application lends for listing a built-in server's
    tools, for a server reached only through the egress relay. Without it,
    each such server discovers with its configured headers alone."""

    async def headers(self, config: MCPServerConfig) -> LentHeaders | None:
        """Every header to list ``config``'s tools with, or None to use its
        configured ones; raises ``CredentialPending`` when the application
        has nothing to lend yet. They never leave this process."""


@dataclass(frozen=True)
class Host:
    """The services the application lends every agent this process builds;
    None where it lends none."""

    commands: CommandLedger | None = None
    progress: JobProgress | None = None
    provenance: ProvenanceStore | None = None
    store_lock: StoreLock | None = None
    reports_pending: ReportsPending | None = None
    usage: UsageRecords | None = None
    artifacts: ArtifactRecords | None = None
    mcp_words: McpWords | None = None
    mcp_discovery: McpDiscovery | None = None
    outputs: CommandOutputs | None = None


_host = Host()


def install_host(new: Host) -> None:
    """Set the host of every agent this process builds, replacing any set
    before. Called where the process starts, with the parts; a host whose
    service lacks a method its protocol names is refused, and the one before
    it stays installed."""
    global _host
    if not isinstance(new, Host):
        raise TypeError(f"expected a Host, got {type(new).__name__}")
    hints = get_type_hints(Host)
    for service in fields(Host):
        value = getattr(new, service.name)
        if value is None:
            continue
        (protocol,) = (t for t in get_args(hints[service.name]) if t is not type(None))
        if not isinstance(value, protocol):
            raise TypeError(
                f"Host.{service.name} is a {type(value).__name__}, which is no "
                f"{protocol.__name__}"
            )
    _host = new


def host() -> Host:
    return _host
