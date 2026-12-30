"""Reconnecting a sandbox handle to its machine, and keeping to one at a time.

The state lives on the ``Sandbox`` (``_reconnect_task``,
``_reconnects_running``, ``_reconnect_incomplete``, ``_kept_for_salvage``);
these functions take it as their first argument, as ``assets.py`` and
``mcp_setup.py`` do. What a caller or test reaches through the sandbox
stays there, ``reconnect`` and ``_ensure_sandbox_connected`` as delegators
and ``_reset_provider`` whole, so patching those, or that module's
``create_provider``, still takes effect here.
"""

from __future__ import annotations

import asyncio
import functools
import time
from collections.abc import Callable
from datetime import datetime
from typing import TYPE_CHECKING, Any, NoReturn

import structlog

from harness.core.sandbox.attach_only import SandboxNotRunning, attaching_only
from harness.core.sandbox.retry import RetryPolicy
from harness.core.sandbox.start_report import (
    RuntimeStartReport,
    report_runtime_down,
    report_runtime_start,
)
from harness.core.sandbox.runtime import (
    SandboxFailureKind,
    SandboxGoneError,
    SandboxHostLostError,
    SandboxHostUnavailableError,
    SandboxStillStartingError,
    SandboxTransientError,
)

if TYPE_CHECKING:
    from harness.core.sandbox.sandbox import Sandbox

logger = structlog.get_logger(__name__)

# How long a reconnect waits on a boot already under way (``_await_boot``).
# Daytona abandons a container start after 120 s, so this outlasts a boot that
# will succeed; a start Daytona refused mid-transition (held ~60 s) plus this
# stays inside the 300 s a lazy start's caller waits (``_wait_ready``).
_START_WAIT_S = 150
# The least a wait's last read is given, past the wait's own deadline, so a
# read sent just before it can still answer.
_LAST_READ_S = 5.0
# How long a call waits on the reconnect it met, as long as a lazy start's
# caller waits (``_wait_ready``). A reconnect can run longer (an archive's
# restore, a reinstall on a machine of the person's own) and goes on: the call
# ends, and the next one joins it or finds it done.
RECONNECT_WAIT_S = 300
# The waits back off to one read every 5 s, so their sleeps pass any deadline
# here within this many reads; the count only bounds a clock that stands still.
_WAIT_POLLS = 60


async def reconnect(
    sandbox: Sandbox,
    sandbox_id: str,
    on_state_observed: Callable[[str], None] | None = None,
) -> None:
    """``Sandbox.reconnect``, which documents it."""
    # Counted so a call that succeeds inside it, before it completes, is
    # not taken for the session serving again (``call_served``), and so a
    # transient inside it starts no second one (``ensure_connected``).
    sandbox._reconnects_running += 1
    try:
        await _reconnect(sandbox, sandbox_id, on_state_observed)
    finally:
        sandbox._reconnects_running -= 1


async def _reconnect(
    sandbox: Sandbox,
    sandbox_id: str,
    on_state_observed: Callable[[str], None] | None,
) -> None:
    logger.debug("Reconnecting to stopped sandbox", sandbox_id=sandbox_id)

    _t0 = time.time()
    _rc_phases: dict[str, float] = {}

    def _mark_rc(name: str) -> None:
        nonlocal _t0
        now = time.time()
        _rc_phases[name] = (now - _t0) * 1000
        _t0 = now

    sandbox._reconnect_incomplete = True

    # Clear stale state: sessions and preview links don't survive stop/start
    sandbox._preview_sessions.clear()
    sandbox._preview_link_cache.clear()

    # Get the existing sandbox via provider
    asked_at = time.monotonic()
    try:
        sandbox.runtime = await sandbox._runtime_call(
            sandbox.provider.get,
            sandbox_id,
            retry_policy=RetryPolicy.SAFE,
            allow_reconnect=False,
        )
    except SandboxTransientError:
        # A transport blip is NOT a missing sandbox. Converting every failure
        # here into SandboxGoneError made a network hiccup trigger recovery,
        # which creates a replacement sandbox and abandons the real one, and
        # several workers can do it at once.
        raise
    except Exception as e:
        # Only a positively identified absence may authorize Gone. The caller
        # answers Gone by building a replacement and abandoning this sandbox,
        # so an undecidable failure must not reach it: UNKNOWN is where a
        # rotated or under-privileged provider key (401/403) lands, and there
        # the sandbox is fine and the credential is not. Treating that as
        # absence recreates a live sandbox on every request and leaks the
        # original each time.
        if sandbox.provider.classify_error(e) is SandboxFailureKind.SANDBOX_GONE:
            raise SandboxGoneError(sandbox_id, f"not found: {e}") from e
        raise SandboxTransientError(f"Could not reach sandbox {sandbox_id}: {e}") from e
    _mark_rc("provider_get")

    assert sandbox.runtime is not None
    await sandbox.provider.prepare_reconnect(
        sandbox.runtime, tier=sandbox.resource_tier
    )
    sandbox.sandbox_id = sandbox_id

    # Check sandbox state before attempting to start
    state = await sandbox.runtime.get_state()
    state_value = state.value
    state_before = state_value
    _mark_rc("get_state")
    started_from = time.time()
    started = False

    async def start(call: Callable[..., Any], *, timeout: int) -> None:
        nonlocal started
        started = True
        await report_runtime_down(sandbox_id, sandbox.config.sandbox.provider, asked_at)
        await _start_runtime(
            sandbox, sandbox_id, call, timeout=timeout, state=state_value
        )

    if on_state_observed is not None:
        try:
            # An archive in progress ends in a restore from archived, so it
            # gets the same slow-restore notice.
            on_state_observed("archived" if state_value == "archiving" else state_value)
        except Exception:
            logger.debug(
                "on_state_observed callback raised; ignoring",
                sandbox_id=sandbox_id,
            )

    if state_value != "running":
        sandbox.livefs_lost = True
        sandbox.livefs = None
        if attaching_only():
            raise SandboxNotRunning(f"sandbox {sandbox_id} is {state_value}")
        await _note_state(sandbox, sandbox_id, state_value)
    if state_value == "running":
        logger.debug("Sandbox already started, skipping start", sandbox_id=sandbox_id)
    elif state_value == "stopped":
        logger.debug(
            "Starting stopped sandbox", sandbox_id=sandbox_id, state=state_value
        )
        await start(sandbox.runtime.start, timeout=60)
        _mark_rc("start")
    elif state_value == "starting":
        # Sandbox is already transitioning: wait for it to reach 'running'.
        logger.debug(
            "Sandbox is starting, waiting for ready",
            sandbox_id=sandbox_id,
        )
        state_value = await _await_boot(sandbox, sandbox_id, state_value)
        _mark_rc("wait_starting")
    elif state_value == "stopping":
        # Wait for sandbox to finish stopping, then start it.
        logger.info(
            "Sandbox is stopping, waiting before start",
            sandbox_id=sandbox_id,
        )
        state_value, asked_at = await _wait_out(
            sandbox,
            sandbox_id,
            state_value,
            until=lambda s: s == "stopped",
            for_s=10,
        )
        if state_value == "stopped":
            logger.info(
                "Sandbox finished stopping, starting it",
                sandbox_id=sandbox_id,
            )
            await start(sandbox.runtime.start, timeout=60)
        else:
            # Same reasoning as the 'starting' wait above: still mid-stop is
            # a sandbox that exists, so this is a retry, not a replacement.
            await _stuck(
                sandbox,
                sandbox_id,
                "stopping",
                state_value,
                SandboxTransientError(
                    f"Sandbox {sandbox_id} has not finished stopping "
                    f"(state '{state_value}' after ~10s)"
                ),
            )
        _mark_rc("wait_stopping")
    elif state_value == "archived":
        # Always restore. Daytona's ``recoverable`` flag describes an
        # errored sandbox and reads False on every healthy one, so gating
        # on it called each auto-archived sandbox gone: the recover path
        # rebuilt it from the DB backup, dropping whatever only the archive
        # held, and orphaned the archive. A restore that truly fails is
        # classified like any start, Gone only on a positive absence.
        logger.info(
            "Starting archived sandbox (restore may take longer)",
            sandbox_id=sandbox_id,
        )
        await start(sandbox.runtime.start, timeout=300)
        _mark_rc("start_archived")
    elif state_value == "archiving":
        # Never started mid-archive: a start that lands once Daytona has
        # removed the container errors the sandbox beyond recovery, which
        # reads as gone and rebuilds it from the backup. Wait for the
        # archive to land, then restore it like any archived sandbox.
        logger.info(
            "Sandbox is being archived, waiting before restore",
            sandbox_id=sandbox_id,
        )
        # The restore after it has its own 300s budget.
        state_value, asked_at = await _wait_out(
            sandbox,
            sandbox_id,
            state_value,
            until=lambda s: s != "archiving",
            for_s=45,
        )
        # A cancelled archive ends stopped, which starts like any other,
        # or running, when something else already started it.
        if state_value not in ("archived", "stopped", "running"):
            # Still archiving is a sandbox that exists, so a retry, not a
            # replacement; any other state is the next open's to handle.
            logger.warning(
                "Sandbox did not finish archiving",
                sandbox_id=sandbox_id,
                state=state_value,
            )
            await _stuck(
                sandbox,
                sandbox_id,
                "archiving",
                state_value,
                SandboxTransientError(
                    f"Sandbox {sandbox_id} is being archived "
                    f"(state '{state_value}' after ~45s); try again in a few minutes"
                ),
            )
        if state_value != "running":
            await start(sandbox.runtime.start, timeout=300)
        _mark_rc("start_archiving")
    elif state_value == "error":
        # Restarting an errored sandbox the provider will not recover fails
        # the same way on every open, so the runtime answers Gone and the
        # caller rebuilds from the backup. A recovery can restore from the
        # provider's own backup, so it gets the archive restore's budget.
        logger.warning(
            "Sandbox in error state, attempting recovery",
            sandbox_id=sandbox_id,
        )
        await start(sandbox.runtime.recover_from_error, timeout=300)
        _mark_rc("start_error_recovery")
    else:
        raise SandboxGoneError(
            sandbox_id,
            f"unrecoverable state: {state_value}",
        )
    start_ms = round((time.time() - started_from) * 1000) if started else None
    await _confirm_host_back(sandbox, sandbox_id)
    await report_runtime_start(
        RuntimeStartReport(
            sandbox_id=sandbox_id,
            provider_kind=sandbox.config.sandbox.provider,
            state_before=state_before,
            started=started,
            start_ms=start_ms,
        )
    )

    # Fetch the actual working dir from the sandbox. The config default
    # may differ from the real dir (e.g. /home/workspace vs /home/daytona)
    # when the sandbox was created under a previous config.
    sandbox._work_dir = await sandbox.runtime.fetch_working_dir()
    _mark_rc("fetch_workdir")

    total = sum(_rc_phases.values())
    phases = " ".join(f"{k}={v:.0f}ms" for k, v in _rc_phases.items())
    logger.info(
        f"[RECONNECT] sandbox_id={sandbox_id} state={state_value} "
        f"total={total:.0f}ms ({phases})"
    )

    # SKIP: _setup_workspace() - directories already exist
    # SKIP: _upload_mcp_server_files() - files already uploaded
    # SKIP: _install_tool_modules() - tool modules already installed

    # Before the MCP servers start, which read their keys from it; a daemon
    # already running holds the old env, so a change replaces it.
    env_changed = await sandbox.converge_env()

    # Initialize MCP server sessions (needed for tool execution)
    sandbox.mcp_server_sessions: dict[str, Any] = {}
    if await sandbox._start_internal_mcp_servers(replace=env_changed) is False:
        sandbox.livefs_lost = True
        sandbox.livefs = None
    sandbox._reconnect_incomplete = False

    logger.debug(
        "Sandbox started from stopped state",
        sandbox_id=sandbox.sandbox_id,
    )


async def _start_runtime(
    sandbox: Sandbox,
    sandbox_id: str,
    start: Callable[..., Any],
    *,
    timeout: int,
    state: str,
) -> None:
    """Start the sandbox from *state*, telling the refusals apart from failures.

    A start refused because the provider is already changing the sandbox's
    state is a boot under way, waited out as one found starting. A recovering
    host refuses every start until it is back, so the policy decides between
    waiting for it (transient) and rebuilding elsewhere (gone). The policy
    failing is no answer, and waiting is the default.
    """
    try:
        # Only reconnect calls this, and a reconnect from inside it would
        # replace the provider the one running is using.
        # Bounded by the provider, which knows what its start runs (a restore
        # from archive, an install on a person's machine) and times it itself.
        await sandbox._runtime_call(
            start,
            timeout=timeout,
            retry_policy=RetryPolicy.SAFE,
            allow_reconnect=False,
            cut_attempts=False,
        )
    except SandboxGoneError:
        raise
    except Exception as e:
        if sandbox.provider.is_transition_in_progress(e):
            # Another start, often another worker's, is bringing it up; failing
            # here failed turns whose boot landed seconds later.
            logger.info(
                "Sandbox start refused mid-transition; waiting for the boot",
                sandbox_id=sandbox_id,
                error=str(e),
            )
            await _await_boot(sandbox, sandbox_id, state, refused=e)
            return
        if not sandbox.provider.is_host_unavailable(e):
            raise
        await _wait_or_rebuild(
            sandbox,
            sandbox_id,
            SandboxHostUnavailableError(sandbox_id, str(e)),
            cause=e,
        )


async def _await_boot(
    sandbox: Sandbox,
    sandbox_id: str,
    state: str,
    *,
    refused: Exception | None = None,
) -> str:
    """Wait for a boot under way to end running; *state* is the state last
    read, and *refused* the start a boot already under way turned away.

    A boot that ends anywhere else is a retry, not handled here: the next open
    starts or recovers it from what it reads, inside its own budget.
    """
    # An error ends it too: Daytona abandons a container start there, and
    # nothing brings the sandbox back from it but a recovery.
    state, _ = await _wait_out(
        sandbox,
        sandbox_id,
        state,
        until=lambda s: s in ("running", "error"),
        for_s=_START_WAIT_S,
    )
    if state == "running":
        return state
    # Transient, not gone: the state was just read back, which is positive
    # evidence the sandbox exists. ``SandboxGoneError`` is the authorization
    # to replace, and its handlers in ``workspace_manager`` call
    # ``_clear_session`` first, which deletes the runtime, so calling a slow
    # boot "gone" destroys a live sandbox and restores it from a DB backup.
    # Only the outage clock may call it lost, and then it is kept. The word
    # "starting" is load-bearing: it is what renders the retry card.
    waiting = SandboxTransientError(
        f"Sandbox {sandbox_id} did not finish starting (state '{state}')"
    )
    waiting.__cause__ = refused
    await _stuck(sandbox, sandbox_id, "starting", state, waiting)


async def _wait_out(
    sandbox: Sandbox,
    sandbox_id: str,
    state: str,
    *,
    until: Callable[[str], bool],
    for_s: float,
) -> tuple[str, float]:
    """Read the sandbox's state until *until* holds of it or *for_s* runs out,
    and return the state last read and when that read was sent
    (``time.monotonic()``).

    *state* is the last one read before, so the first read is told to the
    outage clock if it differs. It always reads at least once: a start the
    provider refused mid-transition has not yet seen the boot it waits on.
    A sandbox that leaves its transition and comes back to it is waited on
    through the move, which the clock hears as a new attempt. The last read
    may start at *for_s* and answer up to ``_LAST_READ_S`` after it, so a
    boot that finished just then is used rather than reported as stuck. A
    read that does not answer by then fails the open: the sandbox may have
    moved meanwhile, so the state before it is no evidence of being stuck.
    """
    deadline = time.monotonic() + for_s
    interval = 0.5
    for _ in range(_WAIT_POLLS):
        await asyncio.sleep(min(interval, max(0.0, deadline - time.monotonic())))
        interval = min(interval * 1.5, 5.0)
        # Each read gets what is left of the wait: one that hangs would
        # otherwise hold the wait past its deadline by the read's own budget.
        read = asyncio.timeout(max(deadline - time.monotonic(), _LAST_READ_S))
        asked_at = time.monotonic()
        try:
            async with read:
                seen = await _read_state(sandbox, sandbox_id)
        except TimeoutError as e:
            if not read.expired():
                raise
            raise SandboxTransientError(
                f"Sandbox {sandbox_id} did not answer a state read within its wait"
            ) from e
        # Outside the read's budget: a move the clock was not told of must
        # fail the open, never end the wait on the state before it.
        if seen != state:
            await _note_state(sandbox, sandbox_id, seen)
        state = seen
        if until(state) or time.monotonic() >= deadline:
            break
    return state, asked_at


async def _read_state(sandbox: Sandbox, sandbox_id: str) -> str:
    """Read the sandbox's state again while waiting out a transition.

    The wait tells every move it sees to the outage clock, running included,
    or a sandbox that left its stuck transition and came back to it within
    one wait would keep the clock its earlier sighting started.
    """
    sandbox.runtime = await sandbox._runtime_call(
        sandbox.provider.get,
        sandbox_id,
        retry_policy=RetryPolicy.SAFE,
        allow_reconnect=False,
    )
    return (await sandbox.runtime.get_state()).value


async def _note_state(sandbox: Sandbox, sandbox_id: str, state: str) -> None:
    """Tell the outage clock where the sandbox is, which ends one that caught
    it stuck elsewhere.

    Failing to fails the open: a clock that missed a move would count the
    sandbox stuck since before it, so no stuck sighting may follow it.
    """
    if sandbox.host_unavailable_policy is None:
        return
    try:
        await sandbox.host_unavailable_policy.observed(sandbox_id, state)
    except Exception as e:
        raise SandboxTransientError(
            f"Could not record the state of sandbox {sandbox_id}"
        ) from e


async def _stuck(
    sandbox: Sandbox,
    sandbox_id: str,
    transition: str,
    state: str,
    waiting: Exception,
) -> NoReturn:
    """The wait for *transition* to end ran out with the sandbox in *state*.

    Only a sandbox still in that transition is stuck in it. One that moved
    elsewhere, as a start falling back to stopped, was told to the clock on
    the way and is the next open's to handle.
    """
    if state != transition:
        raise waiting
    await _wait_or_rebuild(sandbox, sandbox_id, waiting, stuck_in=transition)


async def _wait_or_rebuild(
    sandbox: Sandbox,
    sandbox_id: str,
    waiting: Exception,
    *,
    stuck_in: str | None = None,
    cause: BaseException | None = None,
) -> NoReturn:
    """Raise *waiting*, or, once the outage clock says so, call the sandbox lost.

    A host that refuses starts, or one that stopped making progress and leaves
    a sandbox mid-start or mid-stop (refusing every stop meanwhile), is waited
    on until the computer's outage clock runs out; a sandbox *stuck_in* a
    transition runs it only while it stays there. Lost to it, the start
    rebuilds from the backup and the sandbox is kept: it may come back with
    files the backup lacks. The policy failing is no answer, and waiting is
    the default.
    """
    policy = sandbox.host_unavailable_policy
    outage_since = None
    if policy is not None:
        try:
            outage_since = await policy.rebuild_now(sandbox_id, stuck_in)
        except Exception:
            logger.warning(
                "Host-unavailable policy failed; waiting for the host",
                sandbox_id=sandbox_id,
                exc_info=True,
            )
    if isinstance(outage_since, datetime):
        sandbox._kept_for_salvage = True
        raise SandboxHostLostError(
            sandbox_id,
            f"host unavailable: {cause or waiting}",
            outage_since=outage_since,
        ) from cause
    if cause is None:
        # What *waiting* already names, as a refused start's 409.
        raise waiting
    raise waiting from cause


async def _confirm_host_back(sandbox: Sandbox, sandbox_id: str) -> None:
    """End the outage clock the moment the sandbox is up, before anything runs on it.

    Later setup can fail and leave the sandbox up anyway, and a clock left
    running cuts the next outage short. A rebuild authorized meanwhile may
    already have replaced the sandbox; then it is no longer the machine's
    and must be neither used nor deleted, and is stopped so it does not
    run unowned. Still the machine's, it is deleted with the machine again,
    even after this handle once gave it up. Without the answer neither is
    known, so the reconnect fails and is retried.
    """
    if sandbox.host_unavailable_policy is None:
        return
    try:
        current = await sandbox.host_unavailable_policy.reconnected(sandbox_id)
    except Exception as e:
        raise SandboxTransientError(
            f"Could not record that the host of sandbox {sandbox_id} is back"
        ) from e
    if current is False:
        sandbox._kept_for_salvage = True
        try:
            # Nothing else stops it: no row names it any more.
            await sandbox._runtime_call(
                sandbox.runtime.stop,
                retry_policy=RetryPolicy.SAFE,
                allow_reconnect=False,
                cut_attempts=False,  # bounded by the provider's stop
            )
        except Exception:
            logger.warning(
                "Could not stop a sandbox a rebuild replaced",
                sandbox_id=sandbox_id,
                exc_info=True,
            )
        raise SandboxGoneError(
            sandbox_id, "replaced by a rebuild while its host was unavailable"
        )
    if current is True:
        sandbox._kept_for_salvage = False


async def ensure_connected(sandbox: Sandbox) -> None:
    """Reconnect after a transient, joining a reconnect already in flight.

    A caller arriving while one runs takes its outcome, success or failure,
    rather than running another after it; one arriving once it has ended
    reconnects anew. Shielded, so a caller that gives up, or waits out
    ``RECONNECT_WAIT_S``, does not cancel the reconnect the others are
    waiting on.
    """
    if sandbox.sandbox_id is None:
        raise SandboxTransientError(
            "Sandbox disconnected and no sandbox_id is available"
        )
    task = sandbox._reconnect_task
    joinable = task is not None and not task.done()
    # A call inside a reconnect met a transient: joining its own would wait
    # on itself, and one a caller ran directly is no task to join, where a
    # fresh one would replace the provider it is using. The call's own
    # retries are all it gets.
    if (joinable and task is asyncio.current_task()) or (
        not joinable and sandbox._reconnects_running
    ):
        raise SandboxTransientError(
            f"Sandbox {sandbox.sandbox_id} is already reconnecting"
        )
    if not joinable:
        task = asyncio.create_task(_reconnect_fresh(sandbox, sandbox.sandbox_id))
        task.add_done_callback(functools.partial(_reconnect_settled, sandbox))
        sandbox._reconnect_task = task
    wait = asyncio.timeout(RECONNECT_WAIT_S)
    try:
        async with wait:
            await asyncio.shield(task)
    except TimeoutError:
        if not wait.expired():
            raise
        raise SandboxStillStartingError(
            f"Sandbox {sandbox.sandbox_id} is still starting: its reconnect has "
            f"run {RECONNECT_WAIT_S}s and goes on"
        ) from None


async def _reconnect_fresh(sandbox: Sandbox, sandbox_id: str) -> None:
    # This only runs after a transient error, so the existing client may be
    # dead or stale.
    await sandbox._reset_provider()
    try:
        await sandbox.reconnect(sandbox_id)
    except SandboxGoneError as e:
        sandbox._lost = e
        raise
    sandbox._lost = None


def _reconnect_settled(sandbox: Sandbox, task: asyncio.Task[None]) -> None:
    if sandbox._reconnect_task is task:
        sandbox._reconnect_task = None
    if not task.cancelled():
        # Every caller may have stopped waiting, so the outcome is
        # retrieved here too, or asyncio reports it as never retrieved.
        task.exception()


def call_served(sandbox: Sandbox) -> None:
    """Record a call that reached the machine outside any reconnect.

    A reconnect that failed is not the last word: a machine back from an
    outage answers the next call on a fresh connection with no reconnect,
    and a session serving again is torn down like any other, rather than
    kept on the machine after its removal.
    """
    if sandbox._reconnect_incomplete and not sandbox._reconnects_running:
        sandbox._reconnect_incomplete = False
