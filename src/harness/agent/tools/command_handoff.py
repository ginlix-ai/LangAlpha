"""A Bash or ExecuteCode call's job, from its launch to what the call returns.

``run_command`` drives both tools. The main agent's call waits on its job for
a while; one still running then is handed off: its row is written to the
command ledger, which the watcher and the report-back read from then on, and
the tool returns at once with what the agent is told here. Nothing is stopped
at hand-off. A subagent's call waits until its job ends instead
(``hand_off=None`` on the tool factories), up to its own clock: it already
runs in the background, so its wait blocks nobody, and its own result covers
the command.

Either call's wait also ends when something arrives for the agent to read
(``command_wake``): anything, for a command that is only waiting, else a
message sent with Send now. The main agent's command is handed off then, and
a subagent's is set aside in its run (``command_shelf``), for a later call to
wait on again or stop. Nothing is stopped for an arrival.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import cached_property, lru_cache
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

import structlog

from harness.agent.host import host
from harness.agent.limits import pending_read, read_a_running_thread
from harness.agent.parts import AgentPart, JobOutbox, OutboxPublished, merge_by_part
from harness.agent.parts import installed as installed_parts
from harness.agent.tools.command_shelf import Aside, CommandShelf, current_shelf, unfollow
from harness.agent.tools.command_wake import Wake
from harness.agent.tools.waiting import is_waiting
from harness.agent.tools.utils import mark_sandbox_failed, note_sandbox_exit
from harness.core.sandbox.jobs.outbox_routes import TakeFailed, take_routes, well_formed
from harness.core.sandbox.jobs.protocol import Outbox
from harness.core.sandbox.jobs.runner import (
    Arrival,
    Ended,
    Failed,
    JobOutcome,
    JobRef,
    Running,
    until_arrived,
)
from src.utils.durations import format_duration

if TYPE_CHECKING:
    from harness.agent.tools.job_following import ProgressWatch

logger = structlog.get_logger(__name__)

#: How long ExecuteCode waits before it hands a run off, and Bash by default.
#: A subagent's call waits at most this long first too, holding its slot.
HANDOFF_WAIT_S = 300
# Before the turn is asked to finish, a wait is cut to the ask only when this
# much is left: a shorter one would hand off at once for nothing.
_ASK_CUT_MIN_S = 60
# After it, a hand-off leaves this much before the tools stop (or half of
# what is left), for the agent to act on the result.
_ACT_MARGIN_S = 60

# Stops of jobs whose row a cancelled call was still writing, held so they
# finish after the call is gone. Execution context only: nothing reads it.
_after_cancel: set[asyncio.Future[Any]] = set()

_STOPPED_AFTER_THE_HOUR = "It is stopped an hour after your turn ends."
# On a computer the idle sweep never stops, nothing ends a command for its
# turn, so a server left running is the agent's to stop.
_RUNS_ON = (
    "It is not stopped when your turn ends: it runs until it finishes or is "
    "stopped, so stop a server or watcher once it is no longer needed."
)
_WAKEUP_CHECK = (
    "It is stopped an hour after your turn ends. If it needs longer, schedule a "
    "wakeup to check on it before then: it keeps running until an hour after "
    "each check, and each check can schedule the next."
)

#: ``configurable`` key holding what the turn adds to every job's environment
#: (``JobContext.env``): the user's chart views, set where the request is
#: handled. Every tool call of the turn, a subagent's included, inherits it.
JOB_ENV_KEY = "job_env"

#: ``configurable`` key marking a call that runs on a computer its turn's
#: user does not own (a shared workspace's): the job takes nothing the turn
#: adds (``JOB_ENV_KEY``), and what it publishes is kept for no workspace,
#: the turn's being its user's own.
SHARED_COMPUTER_KEY = "job_on_shared_computer"

#: Renders a job that ended, or a call that failed, as the tool returns it.
Render = Callable[[Ended | Failed], Awaitable[tuple[str, dict[str, Any]]]]
#: Starts the tool's job with the wait it is given, ended early by the
#: arrival when there is one.
Launch = Callable[[float, Arrival | None], Awaitable[JobOutcome]]
#: What a call returns: its text and its artifact.
Result = tuple[str, dict[str, Any]]


@dataclass(frozen=True)
class HandOff:
    """What a main-agent tool needs to hand a command to its thread."""

    thread_id: str
    user_id: str
    workspace_id: str
    #: Whether the user has wakeups, which decides what the agent is told
    #: about outliving its turn.
    wakeups: bool
    #: The computer the command runs on, when it is not the turn's own. The
    #: log is there, so the row names it beside the log for every later
    #: mention (the notice, ThreadStatus) to read, by its id too, which a
    #: rename meanwhile leaves reaching it.
    computer: str | None = None
    computer_id: str | None = None
    #: Name the log by its whole path: a Home turn in Home's stand-in runs in
    #: a folder Home's own turns never start in, so a later turn reaching the
    #: stand-in's computer from its root needs the whole path there.
    whole: bool = False
    #: Whether a command still running at the call's wait moves to the
    #: thread. False on a computer the thread may lose its way to before the
    #: command ends (a shared workspace's, reached through a bot's seat):
    #: nothing would then follow the command for the thread, so the call
    #: stops it at its wait, and ``run_in_background`` is refused.
    background: bool = True

    def log_path(self, ref: JobRef) -> str:
        if self.computer is None:
            return ref.log_relpath
        path = ref.log_path if self.whole else ref.log_relpath
        held = f" (computer_id {self.computer_id})" if self.computer_id else ""
        return f'{path} on computer "{self.computer}"{held}'


def log_of(ref: JobRef, hand_off: HandOff | None) -> str:
    """Where a call says its job's log is: on another computer, named, since
    the path alone reads from the turn's own."""
    return hand_off.log_path(ref) if hand_off is not None else ref.log_relpath


@dataclass(frozen=True)
class CommandCall:
    """The tool call a command runs for, as its row records it."""

    tool: str
    command: str
    description: str | None
    config: Mapping[str, Any] | None
    tool_call_id: str | None = None
    # The machine's session, read when the row is written: a long turn's
    # session can be rebound after the tool is built.
    session: Any = None

    def computer_id(self) -> str | None:
        computer_id = getattr(self.session, "computer_id", None)
        return str(computer_id) if computer_id else None

    @cached_property
    def progress(self) -> ProgressWatch:
        """The watch on this call's job's live progress (``job_following``)."""
        from harness.agent.tools.job_following import ProgressWatch

        return ProgressWatch(self)


def on_shared_computer(config: Mapping[str, Any] | None) -> dict[str, Any]:
    """``config`` for a call on a shared computer (``SHARED_COMPUTER_KEY``)."""
    configurable = dict((config or {}).get("configurable") or {})
    configurable.pop(JOB_ENV_KEY, None)
    configurable[SHARED_COMPUTER_KEY] = True
    return {**(config or {}), "configurable": configurable}


def turn_job_env(config: Mapping[str, Any] | None) -> Mapping[str, str]:
    """What the turn adds to each job's environment (``JOB_ENV_KEY``)."""
    env = ((config or {}).get("configurable") or {}).get(JOB_ENV_KEY)
    return env if isinstance(env, Mapping) else {}


def run_id_of(config: Mapping[str, Any] | None) -> str | None:
    """The turn's run id inside a tool call: a tool's config keeps it only in
    its metadata, since the top-level key is dropped for child runs."""
    if not config:
        return None
    run_id = (config.get("metadata") or {}).get("run_id") or config.get("run_id")
    return str(run_id) if run_id else None


def wait_left(config: Mapping[str, Any] | None) -> float | None:
    """Seconds a wait may take on the caller's own clock, up to its tools
    stop; None when it has no clock.

    A subagent's clock is checked between its events, and a call waiting on
    a command makes none, so the wait itself has to stop at it. It stops at
    the tools stop rather than the end, leaving the run the time between the
    two for the answer its tools stopping asks for.
    """
    from harness.agent.middleware.runtime_context.turn import run_clock

    clock = run_clock((config or {}).get("configurable"))
    if clock is None:
        return None
    deadline, _, stop_before = clock
    return max((deadline - stop_before - datetime.now(UTC)).total_seconds(), 1.0)


def main_wait(wait_s: float, config: Mapping[str, Any] | None) -> float:
    """How long the main agent's call waits: ``wait_s``, cut so the hand-off
    lands before the turn is asked to finish.

    The turn's clock is checked between events, and a waiting call makes
    none, so a wait past the ask would spend the time the agent was left to
    answer in. Handing off by the ask leaves it its tools (to schedule a
    wakeup that checks on the command) and its answer. A call made after the
    ask, or too close to it for a wait worth having, hands off ahead of the
    tools stop by enough to still act on the result, since a wakeup set
    after the stop is refused.
    """
    from harness.agent.middleware.runtime_context.turn import run_clock

    clock = run_clock((config or {}).get("configurable"))
    if clock is None:
        return wait_s
    deadline, ask_before, stop_before = clock
    now = datetime.now(UTC)
    ask_at = (deadline - ask_before - now).total_seconds()
    stop_at = (deadline - stop_before - now).total_seconds()
    if ask_at >= _ASK_CUT_MIN_S:
        by = ask_at
    else:
        by = max(ask_at, stop_at - min(_ACT_MARGIN_S, stop_at / 2))
    return max(min(wait_s, by), 1.0)


def _first_wait(
    config: Mapping[str, Any] | None,
    hand_off: HandOff | None,
    wait_s: float,
    background: bool,
) -> tuple[float, bool]:
    """The launch's wait, and whether a job still running after it is waited
    on to the call's clock (when it is not handed off)."""
    if hand_off is not None and hand_off.background:
        return (0 if background else main_wait(wait_s, config)), True
    left = wait_left(config)
    if hand_off is not None:
        # Nothing is handed off there, so the wait is not cut for a hand-off
        # to land before the ask: it runs to the timeout, or the tools' stop.
        return (wait_s if left is None else max(min(wait_s, left), 1.0)), True
    if left is None or left > HANDOFF_WAIT_S:
        return HANDOFF_WAIT_S, True
    return left, False


async def run_command(
    backend: Any,
    call: CommandCall,
    launch: Launch,
    render: Render,
    *,
    hand_off: HandOff | None,
    first_wait: float = HANDOFF_WAIT_S,
    background: bool = False,
    slot: Callable[[], AbstractAsyncContextManager[Any]] | None = None,
    wake: Wake | None = None,
) -> tuple[str, dict[str, Any]]:
    """Launch a command, wait on it, and return what the call answers.

    The main agent's call waits ``first_wait``, cut to its turn's clock
    (``main_wait``), or not at all for ``background``, then hands a job
    still running to its thread. A subagent's call waits at most
    ``HANDOFF_WAIT_S`` first too. ``slot`` is held for that first wait
    alone, so a long run does not hold up every other run on the computer,
    and the wait is read once it is held: time queued for it comes off the
    wait. A job not handed off is waited on to the call's clock and stopped
    there, or stopped at its first wait when nothing times the call. Until
    the ledger owns a job, a cancel stops it, since nothing else would ever
    end it, and leaves its log, all that is left of what it printed. A job
    that ended in the call, whichever way, has its outbox published here,
    once, as the call returns; the watcher publishes one handed off. ``wake``
    ends a wait early when something arrives for the agent (see the module
    doc).
    """
    try:
        result, outbox = await _drive(
            backend,
            call,
            launch,
            _marking_running_reads(render),
            hand_off=hand_off,
            first_wait=first_wait,
            background=background,
            slot=slot,
            wake=wake,
        )
        await call.progress.ended()
        return await _published(result, outbox, call)
    except asyncio.CancelledError:
        # Before its progress closes, so its output is never out of reach.
        await asyncio.shield(call.progress.keep_output())
        raise
    finally:
        # Its job ended in the call, or was stopped; the watch of one the
        # ledger or the shelf keeps went with it.
        await asyncio.shield(call.progress.ended())


async def _published(result: Result, outbox: Outbox, call: CommandCall) -> Result:
    """``result`` with what an ended job published to its outbox."""
    if not outbox:
        return result
    published = await take_job_outbox(outbox, call)
    content, artifact = result
    if published.artifact:
        artifact = {**artifact, **published.artifact}
    if published.text:
        content = content.rstrip("\n") + "\n\n" + published.text
    return content, artifact


async def take_job_outbox(outbox: Outbox, call: CommandCall) -> OutboxPublished:
    """What an ended job's outbox comes to, for the workspace it ran for: each
    kind's lines handed to the installed part that takes them, in turn, and
    their results joined (``AgentPart.job_outbox``)."""
    configurable = (call.config or {}).get("configurable") or {}
    workspace = None if configurable.get(SHARED_COMPUTER_KEY) else configurable.get("workspace_id")
    workspace_id = str(workspace) if workspace else None
    taken, notes = await take_routes(
        outbox, job_outbox_takers(), lambda take, lines: take(lines, workspace_id)
    )
    texts: list[str] = []
    artifact: dict[str, Any] = {}
    for route, published in taken:
        if isinstance(published, TakeFailed):
            texts.append(published.note)
            continue
        if published.text:
            texts.append(published.text)
        for key, value in published.artifact.items():
            if key in artifact:
                logger.error("job_outbox.artifact_key_taken", key=key, kinds=route.kinds)
                continue
            artifact[key] = value
    texts.extend(notes)
    return OutboxPublished(text=well_formed("\n\n".join(texts)), artifact=artifact)


def job_outbox_takers() -> Mapping[str, JobOutbox]:
    """What takes each kind of outbox line among the installed parts; a kind
    two of them take is refused."""
    return _takers(installed_parts())


@lru_cache(maxsize=8)
def _takers(parts: tuple[AgentPart, ...]) -> Mapping[str, JobOutbox]:
    return MappingProxyType(
        merge_by_part(
            "job outbox kind",
            ((part.name, _kinds_of(part)) for part in parts if part.job_outbox is not None),
        )
    )


def _kinds_of(part: AgentPart) -> Mapping[str, JobOutbox]:
    """``part.job_outbox()``, refused in so many words when the part still
    gives the one taker of every line that contract 1 had it give."""
    make = part.job_outbox
    kinds = None if inspect.iscoroutinefunction(make) else make()
    if not isinstance(kinds, Mapping):
        raise ValueError(
            f"the agent part {part.name!r} gives job_outbox as one taker; it now returns "
            "{kind: taker} (contract 2, src/packs/UPGRADING.md)"
        )
    return kinds


def _marking_running_reads(render: Render) -> Render:
    """``render``, its result marked a pending read when the job's ``la``
    read a thread still running, as ``agent_output``'s once was: the loop
    guard counts the marks, since the text differs every read. Only an ended
    job is rendered, so a placeholder or a refusal is never marked."""

    async def marked(outcome: Ended | Failed) -> Result:
        text, artifact = await render(outcome)
        return text, pending_read(artifact) if read_a_running_thread(text) else artifact

    return marked


def _outbox_of(outcome: Ended | Failed) -> Outbox:
    return outcome.outbox if isinstance(outcome, Ended) else Outbox()


async def _drive(
    backend: Any,
    call: CommandCall,
    launch: Launch,
    render: Render,
    *,
    hand_off: HandOff | None,
    first_wait: float,
    background: bool,
    slot: Callable[[], AbstractAsyncContextManager[Any]] | None,
    wake: Wake | None,
) -> tuple[Result, Outbox]:
    """``run_command``'s result, and the outbox of a job that ended in it."""
    # A command asked for the background is handed off at once: nothing to cut.
    until = (
        wake.arrival(call.config, waiting=is_waiting(call.tool, call.command))
        if wake is not None and not background
        else None
    )
    held = _Held(backend)
    try:
        async with slot() if slot is not None else contextlib.nullcontext():
            wait_s, waits_on = _first_wait(call.config, hand_off, first_wait, background)
            # Held before the slot is let go, whose release can be cancelled.
            outcome = held.hold(await launch(wait_s, until))
        if not isinstance(outcome, Running):
            return await _ended(render, outcome)
        if hand_off is None:
            return await _after_subagent_wait(
                backend, call, held, outcome, render, waits_on=waits_on, until=until
            )
        return await _after_main_wait(
            backend,
            call,
            held,
            outcome,
            render,
            hand_off,
            wait_s=wait_s,
            waits_on=waits_on,
            background=background,
        )
    except asyncio.CancelledError:
        await held.release()
        raise


async def _ended(render: Render, outcome: Ended | Failed) -> tuple[Result, Outbox]:
    return await render(outcome), _outbox_of(outcome)


async def _after_main_wait(
    backend: Any,
    call: CommandCall,
    held: _Held,
    outcome: Running,
    render: Render,
    hand_off: HandOff,
    *,
    wait_s: float,
    waits_on: bool,
    background: bool,
) -> tuple[Result, Outbox]:
    """The main agent's command still running when its wait ended: handed to
    the thread. One whose row could not be written is waited on to the call's
    clock, whatever arrives; one on a computer whose commands stay in the
    call (``HandOff.background``) is stopped at its wait, as a timeout was
    before commands could move to the background."""
    if hand_off.background and await held.hand_over(call, hand_off):
        # The ledger's now, with its watch: its settle ends it.
        log = hand_off.log_path(outcome.ref)
        after = await _after_turn(call.computer_id(), wakeups=hand_off.wakeups)
        if background:
            text = background_result(outcome, after_turn=after, log=log)
        elif outcome.woken:
            text = arrival_handoff_result(outcome, after_turn=after, log=log)
        else:
            text = handoff_result(outcome, waited_s=wait_s, after_turn=after, log=log)
        return (text, {"mcp_trace": [], "command_id": outcome.ref.command_id}), Outbox()
    if background:
        # Unrecorded, nothing would report it or stop it after the turn.
        await held.stop()
        return (not_handed_off_result(), {"mcp_trace": []}), Outbox()
    if not hand_off.background:
        return await stop_running(
            backend, outcome, render, hand_off.log_path(outcome.ref), said=stopped_at_wait_result
        )
    outcome = await _wait_on(backend, call, held, outcome, waits_on=waits_on, until=None)
    if not isinstance(outcome, Running):
        return await _ended(render, outcome)
    return await stop_running(backend, outcome, render, hand_off.log_path(outcome.ref))


async def _after_subagent_wait(
    backend: Any,
    call: CommandCall,
    held: _Held,
    outcome: Running,
    render: Render,
    *,
    waits_on: bool,
    until: Arrival | None,
) -> tuple[Result, Outbox]:
    """A subagent's command still running at its first wait: waited on to
    the call's clock and stopped there. Something arriving meanwhile sets it
    aside in the run (``TaskWake`` arms only where the run has a shelf)."""
    log = log_of(outcome.ref, None)
    if not outcome.woken:
        outcome = await _wait_on(backend, call, held, outcome, waits_on=waits_on, until=until)
        if not isinstance(outcome, Running):
            return await _ended(render, outcome)
        if not outcome.woken:
            return await stop_running(backend, outcome, render, log)
    shelf = current_shelf.get()
    assert shelf is not None, "a subagent's wait is cut short only in a run with a shelf"
    shelf.keep(backend, call, held.let_go(), render, log, call.progress.hand_over())
    # Its MCP calls ride the result of the call that waits on it again.
    return (set_aside_result(outcome, log), still_running(outcome)), Outbox()


async def _wait_on(
    backend: Any,
    call: CommandCall,
    held: _Held,
    outcome: Running,
    *,
    waits_on: bool,
    until: Arrival | None,
) -> JobOutcome:
    """Wait on a job past the call's first wait, to the call's clock.

    The call keeps the command it started until its tools stop: past that
    the turn could not end. With no clock (an agent built outside a turn, or
    a turn with no limit) its first wait was its bound, as its timeout was
    before commands ran as jobs.
    """
    left = wait_left(call.config) if waits_on else None
    if left is None:
        return outcome
    return held.hold(await backend.continue_job(outcome, left, until=until))


def still_running(outcome: Running) -> dict[str, Any]:
    """The artifact of a subagent's call that returns with its command still
    running, set aside: it names the command, as a hand-off's does, so the app
    does not read the result as the command's end, and says it was set aside,
    since no row in the thread's commands stands for it."""
    return {"mcp_trace": [], "command_id": outcome.ref.command_id, "set_aside": True}


async def wait_again(command_id: str, config: Mapping[str, Any] | None, wake: Wake | None) -> Result:
    """A subagent's ``wait_for``: wait again on a command it set aside, until
    it ends, something else arrives, or the run's clock runs out, which
    stops it as it stops any command of the run."""
    shelf = current_shelf.get()
    aside = shelf.get(command_id) if shelf is not None else None
    if aside is None:
        return not_set_aside_result(command_id), {"mcp_trace": []}
    waiting = is_waiting(aside.call.tool, aside.call.command)
    until = wake.arrival(config, waiting=waiting) if wake is not None else None
    watch = asyncio.ensure_future(until_arrived(until)) if until is not None else None
    try:
        await asyncio.wait(
            [aside.follow, *([watch] if watch is not None else [])],
            timeout=wait_left(config),
            return_when=asyncio.FIRST_COMPLETED,
        )
    finally:
        if watch is not None:
            watch.cancel()
    if not aside.follow.done() and watch is not None and watch.done():
        return set_aside_again_result(aside.running, aside.log), still_running(aside.running)
    # Ended or out of time: this call ends it, unless another call has.
    if shelf.take(command_id) is not aside:
        return not_set_aside_result(command_id), {"mcp_trace": []}
    return await _end_aside(shelf, aside, deadline_result)


async def stop_aside(command_id: str) -> Result:
    """A subagent's ``stop``: end a command it set aside. One that ended
    meanwhile is returned as it ended."""
    shelf = current_shelf.get()
    aside = shelf.take(command_id) if shelf is not None else None
    if shelf is None or aside is None:
        return not_set_aside_result(command_id), {"mcp_trace": []}
    return await _end_aside(shelf, aside, stopped_result)


@contextlib.asynccontextmanager
async def run_shelf() -> AsyncIterator[CommandShelf]:
    """A background subagent run's shelf, for its calls to set commands aside
    on. What is still on it when the run ends is stopped, the end every
    command of a subagent's has, and what each published is published, their
    logs left where they are. The close never raises."""
    shelf = CommandShelf()
    token = current_shelf.set(shelf)
    try:
        yield shelf
    finally:
        current_shelf.reset(token)
        # Off the shelf, nothing else would stop them, so a cancel meanwhile
        # ends the wait alone.
        closing = asyncio.gather(*(_close_aside(aside) for aside in shelf.take_all()))
        _after_cancel.add(closing)
        closing.add_done_callback(_after_cancel.discard)
        await asyncio.shield(closing)


async def _end_aside(
    shelf: CommandShelf, aside: Aside, said: Callable[[Running, str], str]
) -> Result:
    """Read a set-aside command that ended, or stop one still running. One
    this fails or is cancelled on goes back on the shelf for the run's end."""
    try:
        if aside.follow.done():
            result = await _collect(aside)
        else:
            result = await _stop_aside(aside, said)
    except BaseException:
        shelf.restore(aside)
        raise
    try:
        await aside.progress.ended()
    except asyncio.CancelledError:
        # It ended and its outbox was published, so it is not the run's end's
        # to stop and publish again: only this answer is lost.
        await asyncio.shield(aside.progress.keep_output())
        raise
    return result


async def _collect(aside: Aside) -> Result:
    """Read a set-aside command its follow saw end, as its call would have."""
    outcome = await aside.backend.continue_job(aside.running, 0)
    assert not isinstance(outcome, Running), "a job that ended does not run again"
    return await _published(await aside.render(outcome), _outbox_of(outcome), aside.call)


async def _stop_aside(aside: Aside, said: Callable[[Running, str], str]) -> Result:
    await unfollow(aside)
    result, outbox = await stop_running(
        aside.backend, aside.running, aside.render, aside.log, said=said
    )
    return await _published(result, outbox, aside.call)


async def _close_aside(aside: Aside) -> None:
    # No call answered with what it printed since it was set aside.
    await aside.progress.keep_output()
    await unfollow(aside)
    command_id = aside.running.ref.command_id
    try:
        # A stop reaps nothing, so an ended one's log stays too.
        stopped = await asyncio.shield(aside.backend.stop_job_with_trace(aside.running))
    except asyncio.CancelledError:
        raise
    except Exception as e:  # noqa: BLE001 - a later launch prunes its state
        # Its progress stays watched: the job may still run, and the
        # follower's reaper ends the watch once its computer says it ended.
        logger.warning(
            "Could not stop a set-aside command at its run's end",
            command_id=command_id,
            error=str(e),
        )
        return
    try:
        if stopped.outbox:
            await take_job_outbox(stopped.outbox, aside.call)
    except asyncio.CancelledError:
        raise
    except Exception as e:  # noqa: BLE001 - its output is already in its log
        logger.warning(
            "Could not take a set-aside command's outbox at its run's end",
            command_id=command_id,
            error=str(e),
        )
    finally:
        # Closed once the stop is done, not before it: the shelf has already
        # let the command go, so a cancel while its progress closes would
        # leave it running with nothing left to stop it.
        await asyncio.shield(aside.progress.ended())


class _Held:
    """The job a call holds, until it ends or the ledger owns it. While its
    row is written, the job's progress watch is held here too, so whatever
    learns how the write ended settles the watch with the job: kept for the
    ledger's settle, or ended with the stop."""

    def __init__(self, backend: Any) -> None:
        self._backend = backend
        self.running: Running | None = None
        self._write: asyncio.Future[bool] | None = None
        self._watch: ProgressWatch | None = None

    def hold(self, outcome: JobOutcome) -> JobOutcome:
        self.running = outcome if isinstance(outcome, Running) else None
        return outcome

    def let_go(self) -> Running:
        """Give the held job to whatever keeps it from here (a run's shelf)."""
        running, self.running = self.running, None
        assert running is not None
        return running

    def _stop(self, running: Running, *, discard: bool = False) -> Awaitable[Any]:
        return self._backend.stop_job(running.ref, discard=discard)

    async def hand_over(self, call: CommandCall, hand_off: HandOff) -> bool:
        """Write the held job's row; whether it was written.

        False when the call has no computer to name, or the write failed and
        no row is there to read. A cancel while the write is in flight leaves
        the write to finish (``release``).
        """
        running = self.running
        assert running is not None
        computer_id = call.computer_id()
        if computer_id is None:
            logger.warning(
                "Command not handed off: no computer on the session",
                command_id=running.ref.command_id,
            )
            return False
        # Out of the call before the wait: a cancel ends the call, and the
        # call's own end must not unwatch a job whose row then lands.
        watch = self._watch = call.progress.hand_over()
        self._write = asyncio.ensure_future(_write_row(hand_off, call, running, computer_id))
        recorded = await asyncio.shield(self._write)
        self._write = self._watch = None
        if recorded:
            self.running = None
        else:
            call.progress.take_back(watch)
        return recorded

    async def stop(self) -> None:
        """Stop the held job now, its files with it, since the call answers
        that nothing ran; a cancel meanwhile does not cut the stop."""
        running, self.running = self.running, None
        assert running is not None
        await asyncio.shield(self._stop(running, discard=True))

    async def release(self) -> None:
        """On a cancel: stop the held job unless the ledger owns it. A row
        still being written decides after the call is gone: a job with no row
        has nothing to follow it, and one with a row is the watcher's, its
        progress watch with it."""
        running, self.running = self.running, None
        if running is None:
            return
        if self._write is not None and self._watch is not None:
            task = asyncio.ensure_future(
                _stop_unless_recorded(
                    self._write, lambda: self._stop(running), running, self._watch
                )
            )
            _after_cancel.add(task)
            task.add_done_callback(_after_cancel.discard)
            return
        try:
            await asyncio.shield(self._stop(running))
        except Exception as e:  # noqa: BLE001 - a later launch prunes its state
            logger.warning(
                "Could not stop a job whose call was cancelled",
                command_id=running.ref.command_id,
                error=str(e),
            )


async def _stop_unless_recorded(
    write: asyncio.Future[bool],
    stop: Callable[[], Awaitable[Any]],
    running: Running,
    watch: ProgressWatch,
) -> None:
    """A job with a row is the ledger's, its watch left for the settle; one
    with none is stopped, and its progress closes once the stop got through."""
    try:
        # Shielded: a cancel of this task must not cut the write it decides on.
        if await asyncio.shield(write):
            return
        await stop()
    except Exception as e:  # noqa: BLE001 - a later launch prunes its state
        # Its progress stays watched: the job may still run, and the
        # follower's reaper ends the watch once its computer says it ended.
        logger.warning(
            "Could not stop a job whose call was cancelled before its row was written",
            command_id=running.ref.command_id,
            error=str(e),
        )
        return
    logger.info(
        "Stopped a job whose call was cancelled before its row was written",
        command_id=running.ref.command_id,
    )
    await watch.ended()


async def _write_row(
    hand_off: HandOff, call: CommandCall, running: Running, computer_id: str
) -> bool:
    ref = running.ref
    ledger = host().commands
    if ledger is None:
        # Nowhere to record it, so the call keeps it as an unrecorded job.
        return False
    try:
        await ledger.record_handoff(
            command_id=ref.command_id,
            thread_id=hand_off.thread_id,
            user_id=hand_off.user_id,
            workspace_id=hand_off.workspace_id,
            computer_id=computer_id,
            run_id=run_id_of(call.config),
            tool_call_id=call.tool_call_id,
            tool=call.tool,
            description=call.description or "",
            command_preview=call.command,
            log_path=hand_off.log_path(ref),
            job_ref=ref.to_dict(),
            started_at=running.handle.started_at,
            # A job still running has harvested nothing: this is what an
            # auto-install's earlier attempts called, which finalize keeps.
            mcp_trace=list(running.handle.carried) or None,
        )
    except Exception as e:
        # The pool commits each statement, so an error after the commit (a
        # lost reply) leaves a row that only a read can see.
        if await _row_exists(hand_off.thread_id, ref.command_id):
            logger.warning(
                "Command hand-off reported an error after its row was written",
                command_id=ref.command_id,
                error=str(e),
            )
            return True
        logger.error(
            "Command hand-off could not be recorded",
            command_id=ref.command_id,
            error=str(e),
            exc_info=True,
        )
        return False
    return True


async def _row_exists(thread_id: str, command_id: str) -> bool:
    """Whether the command's row is there; False when the read fails too,
    or there is no ledger to read."""
    ledger = host().commands
    if ledger is None:
        return False
    try:
        return await ledger.command(thread_id, command_id) is not None
    except Exception:  # noqa: BLE001 - unknown reads as unrecorded
        return False


async def stop_running(
    backend: Any,
    outcome: Running,
    render: Render,
    log: str,
    *,
    said: Callable[[Running, str], str] | None = None,
) -> tuple[Result, Outbox]:
    """Stop a job the call holds, by default because the call's clock ran out
    (``said`` words another reason): what the call returns, and what the job
    published before the stop, for the call to publish.

    The MCP calls ride the result as an ended job's do, read by the stop's
    own exec, as is the outbox: a wait would reap the stopped job and move
    the log the result names. A job that ended between the call's last wait
    and the stop is read, and returned as ``render`` returns any ended job;
    a read that fails leaves its log for the deadline result to name.
    """
    stopped = await backend.stop_job_with_trace(outcome)
    if stopped.had_ended:
        try:
            done = await backend.read_ended_job(outcome)
        except Exception as e:  # noqa: BLE001 - the deadline result still holds
            logger.warning(
                "Could not read a job that ended at its call's deadline",
                command_id=outcome.ref.command_id,
                error=str(e),
            )
        else:
            if not isinstance(done, Running):
                return await render(done), _outbox_of(done)
    text = (said or deadline_result)(outcome, log)
    return (text, {"mcp_trace": list(stopped.mcp_trace)}), stopped.outbox


async def settle(backend: Any, outcome: Ended | Failed, hand_off: HandOff | None) -> str:
    """The output a call shows for its job, after the run's accounting.

    A call the sandbox failed marks the run failed. A nonzero exit is
    offered to the computer's usage run, which counts an OOM kill, unless the
    wrapper was killed with no exit written: nobody saw that one OOM-killed,
    as the watcher's finalize also holds. Output cut to its end leads with
    where the whole log is.
    """
    match outcome:
        case Failed():
            mark_sandbox_failed(outcome.failure)
            return outcome.message
        case Ended(exit_code=code, killed=killed):
            if code != 0 and not killed:
                await note_sandbox_exit(backend, code, None)
            if outcome.truncated:
                return truncated_note(log_of(outcome.ref, hand_off)) + outcome.output
            return outcome.output


def _ran_for(seconds: float) -> str:
    return format_duration(round(seconds))


async def _after_turn(computer_id: str | None, *, wakeups: bool) -> str:
    """What a handed-off command's result says happens to it after the turn.

    The watcher stops it an hour after the turn only on a computer the idle
    sweep would stop. A computer that cannot be read keeps the hour, the
    text every computer got before the sweep spared any, as does one with no
    ledger to ask.
    """
    ledger = host().commands
    try:
        if ledger is not None and computer_id and await ledger.spared_by_idle_sweep(computer_id):
            return _RUNS_ON
    except Exception as e:  # noqa: BLE001 - the hour is the safe thing to say
        logger.warning("Could not read a handed-off command's computer", error=str(e))
    return _WAKEUP_CHECK if wakeups else _STOPPED_AFTER_THE_HOUR


def handoff_result(outcome: Running, *, waited_s: float, after_turn: str, log: str) -> str:
    """What a call that waited and handed its job off returns.

    ``waited_s`` is the wait the call asked for, not the job's age: the
    launch's own round trip, or an auto-install rerun that started the clock
    over, would otherwise read as a wait nobody chose ("21s" for 20).
    """
    return (
        f"Still running after {format_duration(waited_s)}, so it moved to the "
        f"background as command_id {outcome.ref.command_id}. Its output goes to "
        f"{log} as it runs, and you will be notified when it "
        "finishes. To stop it early, use ThreadStatus with stop.\n\n"
        f"{after_turn}\n\n"
        "Meanwhile do other work, or tell the user it is running and end your turn."
    )


def arrival_handoff_result(outcome: Running, *, after_turn: str, log: str) -> str:
    """What a call whose wait something arriving cut short returns, its
    command handed off."""
    return (
        f"Moved to the background after {_ran_for(outcome.handle.ran_for())} so you "
        f"can read what just reached you. It is still running as command_id "
        f"{outcome.ref.command_id}; its output goes to {log}, and you will be "
        "notified when it finishes. To stop it, use ThreadStatus with stop.\n\n"
        f"{after_turn}"
    )


def set_aside_result(outcome: Running, log: str) -> str:
    """What a subagent's call returns for a command set aside."""
    command_id = outcome.ref.command_id
    return (
        f"Set aside after {_ran_for(outcome.handle.ran_for())} so you can read the "
        f"message just sent to you. It is still running as command_id {command_id}, "
        f'writing to {log}. Call Bash with wait_for="{command_id}" to keep waiting '
        f'on it, or stop="{command_id}" to end it. It is stopped when you finish.'
    )


def set_aside_again_result(outcome: Running, log: str) -> str:
    """What a subagent's ``wait_for`` returns when another message arrives."""
    command_id = outcome.ref.command_id
    return (
        f"Still running after {_ran_for(outcome.handle.ran_for())}, and set aside "
        f"again so you can read the message just sent to you. Its output goes to "
        f'{log}. Call Bash with wait_for="{command_id}" to keep waiting on it, or '
        f'stop="{command_id}" to end it.'
    )


def stopped_result(outcome: Running, log: str) -> str:
    """What a subagent's ``stop`` returns."""
    return (
        f"Stopped command_id {outcome.ref.command_id} after "
        f"{_ran_for(outcome.handle.ran_for())}. What it wrote is in {log}."
    )


def not_set_aside_result(command_id: str) -> str:
    """What ``wait_for`` or ``stop`` returns for a command not set aside."""
    return (
        f"ERROR: No command {command_id} is set aside in this run. A command still "
        "running when a run ends is stopped, so one from an earlier run is no "
        "longer running; read its log for what it wrote."
    )


def background_result(outcome: Running, *, after_turn: str, log: str) -> str:
    """What ``run_in_background`` returns at launch."""
    return (
        f"Started in the background as command_id {outcome.ref.command_id}. Its "
        f"output goes to {log} as it runs, and you will be "
        "notified when it finishes. To stop it early, use ThreadStatus with stop.\n\n"
        f"{after_turn}"
    )


def deadline_result(outcome: Running, log: str) -> str:
    """What a call returns when its own clock ran out first."""
    return (
        f"ERROR: Stopped after {_ran_for(outcome.handle.ran_for())}: your time limit ran "
        f"out before it ended. What it wrote is in {log}."
    )


def stopped_at_wait_result(outcome: Running, log: str) -> str:
    """What a call returns whose command, on a computer where commands stay in
    the call (``HandOff.background``), was still running at its wait."""
    return (
        f"ERROR: Stopped after {_ran_for(outcome.handle.ran_for())}: a command on this "
        "computer does not move to the background, so one still running at its timeout "
        f"is stopped. What it wrote is in {log}."
    )


#: What ``run_in_background`` returns on a computer where commands stay in the
#: call (``HandOff.background``), before anything runs.
FOREGROUND_ONLY = (
    "ERROR: A command on this computer cannot run in the background, so it did "
    "not run. Run it without run_in_background: one still running at its timeout "
    "is stopped."
)


def not_handed_off_result() -> str:
    """What ``run_in_background`` returns when the command could not be
    recorded, and so was stopped: nothing would report it or stop it later."""
    return (
        "ERROR: The command could not be moved to the background, so it was "
        "stopped. Run it again, or without run_in_background."
    )


def truncated_note(log: str) -> str:
    """The line ahead of output cut to its end, naming the whole log."""
    return f"(The start of the output was cut; the whole log is {log}.)\n"
