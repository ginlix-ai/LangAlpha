"""A turn's computer, had before its run starts, and the run closed when a
stop or this process's drain ends the wait."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Iterator
from typing import Any

from fastapi import HTTPException

from src.server.contracts.status import (
    RESTART_INTERRUPTED_META,
    is_restart_interrupted,
    run_end_stopper,
)
from src.server.database.computer import get_computer_for_workspace
from src.server.services.computer_wait import ComputerWait, sent_beside, waitable
from src.server.services.runs import restart_drain
from src.server.services.runs.coordinator import protected_finalize
from src.server.services.runs.pending_input import read_pending_input

from .request_prep import logger


class StoppedAwaitingComputer(Exception):
    """The run was cancelled while its stream acquired its computer."""


class ParkedForComputer(Exception):
    """The run's computer is still away past the time it is tried again for:
    the run ends here and is resumed once the computer is back."""


def computer_unavailable(exc: Exception, shared: bool) -> Exception | None:
    """In a shared workspace, a failure to have the turn's computer worded
    for the person who sent it, or None to raise ``exc`` as it is: another
    workspace's, a refusal already worded (a host outage, a move, a stop, an
    HTTP answer), and any failure past the computer."""
    from harness.core.sandbox.runtime import SandboxHostUnavailableError
    from src.server.database.workspace import WorkspaceMovingError
    from src.server.contracts.computer_errors import (
        ComputerUnavailableError,
        MachineLockTimeout,
    )

    if not shared or isinstance(
        exc,
        (
            StoppedAwaitingComputer,
            HTTPException,
            SandboxHostUnavailableError,
            WorkspaceMovingError,
            ComputerUnavailableError,
        ),
    ):
        return None
    return ComputerUnavailableError(starting=isinstance(exc, MachineLockTimeout))


async def _unless_stopped(acquire: asyncio.Task, stopped: asyncio.Event):
    """``acquire``'s result, or :class:`StoppedAwaitingComputer` once
    ``stopped`` is set first. A session that arrived anyway is taken: the
    run's registration then applies the cancel, as it always has."""
    stop = asyncio.create_task(stopped.wait())
    try:
        await asyncio.wait({acquire, stop}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        stop.cancel()
    if acquire.done():
        return acquire.result()
    raise StoppedAwaitingComputer


async def acquire_session(
    manager: Any,
    workspace_manager: Any,
    *,
    thread_id: str,
    run_id: str,
    workspace_id: str,
    runs_in: str,
    user_id: str,
    needs_startup: bool,
    skills_signature: Any,
    shared: bool,
    wait: ComputerWait,
) -> AsyncIterator[Any]:
    """The ``workspace_status`` frames of the wait, then the session.

    The frames name the turn's workspace (``workspace_id``), which is what the
    client shows; the session is the computer of the folder the turn runs in
    (``runs_in``), a stand-in's for a Home turn while Home is away.

    A machine that is away is tried again for a while (``computer_wait``), a
    ``waiting`` frame telling the reader so, and past that the turn parks
    (:class:`ParkedForComputer`) where ``wait`` lets it, else fails as the
    machine's last failure.

    A cancel during the wait ends it here, on whichever worker the cancel
    lands, rather than once the provider answers, and so does this process's
    drain, which leaves the turn to the next process. The caller closes this
    generator when it stops early, so a dropped client still cancels the
    acquire."""
    with manager.awaiting_computer(thread_id, run_id) as stopped:
        gaps: Iterator[float] | None = None
        session: Any = None
        while True:
            try:
                async with contextlib.aclosing(
                    _acquire_once(
                        workspace_manager,
                        stopped,
                        run_id=run_id,
                        workspace_id=workspace_id,
                        runs_in=runs_in,
                        user_id=user_id,
                        needs_startup=needs_startup,
                        skills_signature=skills_signature,
                    )
                ) as once:
                    async for frame in once:
                        if not isinstance(frame, str):
                            session = frame
                        elif gaps is None:
                            yield frame
                break
            except Exception as exc:
                away = waitable(exc)
                if away is None:
                    # Past waiting for: a later ending is this failure's.
                    wait.failure = None
                    if (worded := computer_unavailable(exc, shared)) is not None:
                        raise worded from exc
                    raise
                if wait.without_computer:
                    session = await workspace_manager.offline_session(runs_in, away)
                    wait.offline = True
                    gaps = iter(())
                    break
                wait.failure = away
                if gaps is None:
                    gaps = wait.gaps(away)
                    computer = await get_computer_for_workspace(runs_in)
                    wait.computer_id = str(computer["computer_id"]) if computer else None
                gap = next(gaps, None)
                if gap is None:
                    if wait.parks:
                        raise ParkedForComputer from exc
                    if (worded := computer_unavailable(exc, shared)) is not None:
                        raise worded from exc
                    raise
            yield _status_frame(
                run_id, workspace_id, "waiting", computer_id=wait.computer_id
            )
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(stopped.wait(), gap)
            if stopped.is_set():
                raise StoppedAwaitingComputer
        wait.failure = None
        if gaps is not None:
            yield _status_frame(run_id, workspace_id, "ready")
    yield session


def _status_frame(run_id: str, workspace_id: str, status: str, **fields: Any) -> str:
    """The run is named here because ``metadata``, which names it for every
    other reader, goes out only once the computer is there: a turn stopped or
    parked before that is still the thread's newest, which an edit has to say."""
    data = {"status": status, "run_id": run_id, "workspace_id": workspace_id}
    data.update({k: v for k, v in fields.items() if v is not None})
    return f"id: 0\nevent: workspace_status\ndata: {json.dumps(data)}\n\n"


async def _acquire_once(
    workspace_manager: Any,
    stopped: asyncio.Event,
    *,
    run_id: str,
    workspace_id: str,
    runs_in: str,
    user_id: str,
    needs_startup: bool,
    skills_signature: Any,
) -> AsyncIterator[Any]:
    """One try at the computer: its status frames, then the session."""
    if not needs_startup:
        acquire = asyncio.create_task(
            workspace_manager.get_session_for_workspace(
                runs_in,
                user_id=user_id,
                skills_signature=skills_signature,
                run_id=run_id,
                # The turn's first model call needs neither the asset
                # sync nor the skill links; its calls on the computer
                # wait for them at the gate (AssetGateMiddleware).
                assets_later=True,
            )
        )
        try:
            session = await _unless_stopped(acquire, stopped)
        except BaseException:
            if not acquire.done():
                acquire.cancel()
                with contextlib.suppress(BaseException):
                    await acquire
            raise
    else:
        yield _status_frame(run_id, workspace_id, "starting")

        # Learn the pre-start sandbox state via a callback threaded
        # through session init → Sandbox.reconnect. The callback
        # fires once with the state string as soon as reconnect reads
        # it (before runtime.start() is invoked). We coordinate via
        # asyncio.Event and the acquisition race each other so a warm sibling
        # does not wait for a reconnect callback it can never emit.
        state_event = asyncio.Event()
        state_box: dict[str, str | None] = {"value": None}

        def _on_state(state: str) -> None:
            state_box["value"] = state
            state_event.set()

        session_task = asyncio.create_task(
            workspace_manager.get_session_for_workspace(
                runs_in,
                user_id=user_id,
                on_state_observed=_on_state,
                skills_signature=skills_signature,
                run_id=run_id,
                assets_later=True,
            )
        )

        try:

            async def _wait_for_session():
                return await asyncio.shield(session_task)

            state_waiter = asyncio.create_task(state_event.wait())
            session_waiter = asyncio.create_task(_wait_for_session())
            stop_waiter = asyncio.create_task(stopped.wait())
            try:
                done, pending = await asyncio.wait(
                    {state_waiter, session_waiter, stop_waiter},
                    timeout=5.0,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            except BaseException:
                state_waiter.cancel()
                session_waiter.cancel()
                stop_waiter.cancel()
                await asyncio.gather(
                    state_waiter, session_waiter, stop_waiter,
                    return_exceptions=True,
                )
                raise
            for waiter in pending:
                waiter.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

            # In the message: the default log format drops extras.
            logger.info(
                f"[WS_STATUS] state observation workspace={workspace_id} "
                f"sandbox_state={state_box['value']}",
                extra={
                    "workspace_id": workspace_id,
                    "sandbox_state": state_box["value"],
                },
            )

            if state_box["value"] == "archived":
                yield _status_frame(
                    run_id, workspace_id, "starting", sandbox_state="archived"
                )

            session = (
                await session_waiter
                if session_waiter in done
                else await _unless_stopped(session_task, stopped)
            )
            yield _status_frame(run_id, workspace_id, "ready")
        except BaseException:
            # Client disconnect / GeneratorExit / any error during the
            # yield or await chain above must not leak session_task.
            # Cancel and drain to surface the outcome (or CancelledError).
            if not session_task.done():
                session_task.cancel()
                with contextlib.suppress(BaseException):
                    await session_task
            raise
    yield session


async def close_without_computer(
    scope: Any,
    comments: Any,
    manager: Any,
    thread_id: str,
    run_id: str,
    *,
    wait: ComputerWait,
    request: Any,
) -> str | None:
    """Close a run that ended before it had its computer: stopped, cut short
    by this process's drain, or left waiting for a machine that is away. The
    status it settled as, None when it settled as nothing."""
    logger.info(
        f"[AGENT_CHAT] Ended while acquiring its computer: "
        f"thread_id={thread_id} run_id={run_id} parked={wait.parked}"
    )
    # Resumed, unless a stop is on the row: the finalize drops the restart
    # mark for any stop stamped before it, a user's or a suspension's, so
    # such a stop still wins (``is_restart_interrupted``).
    if wait.parked:
        restart = wait.stop_metadata()
    elif restart_drain.draining():
        restart = {"cancelled_by_user": False, RESTART_INTERRUPTED_META: True}
    else:
        restart = None
    if restart is not None:
        # What the resume reads off the stopped run (``unstarted_retry_request``).
        # A turn that had its computer stores them as it ends.
        zones = {"locale": request.locale, "timezone": request.timezone}
        restart = {**restart, **{k: v for k, v in zones.items() if v}}

    async def close_stopped() -> str | None:
        result = await scope.fail_open(
            "cancelled while acquiring its computer",
            metadata=restart,
            # One that sends a message again leaves it where its first wait
            # kept it: a copy per try would pile up on a machine away all day.
            sent_beside=sent_beside(request) if restart and not wait.sends_again else None,
        )
        # A resume runs the turn's message again, the comments with it, so
        # only a turn nothing resumes gives them back. The resume declines
        # input the client alone can send again (``resume_verdict``).
        settled = result.run if result is not None else None
        pending = read_pending_input(settled)
        resumes = (
            is_restart_interrupted(settled)
            and pending is not None
            and not pending.resend
        )
        if not resumes:
            if comments is not None:
                await comments.run_never_began()
            if settled is not None and wait.sends_again:
                from src.server.services.artifacts.comments import give_back_waited

                await give_back_waited(thread_id, settled)
        status = (result.run or {}).get("status") if result is not None else None
        if status:
            # The closing frames a registered run's cancel writes, read
            # back as its stream would be; with no settled status the
            # stream ends bare and the client reconnects to learn the
            # outcome.
            await manager.append_run_end_event(
                thread_id, run_id, status,
                stopped_by=run_end_stopper(settled),
            )
        return status

    # The close is every watcher's, not only this request's: the sender's
    # own Stop drops its read once its cancel is answered, which lands
    # while the close is still being written.
    return await protected_finalize(close_stopped(), "ended-acquiring")
