"""Public cancel dispatcher — routes a user stop to the right mechanism.

One entry point for POST /cancel: a manual compact/offload stop goes to the
ThreadMutationRunner; a live turn gets durable cancel intent on its run row,
a local executor signal, and a cross-worker nudge when the owner is
elsewhere. Terminal state is only ever written by the finalize CAS.
"""

import logging
from typing import Optional

from fastapi import HTTPException

from harness.agent.wire import AGENT_STOP_ERROR_TYPE
from src.server.contracts.status import (
    Stopper,
    TaskStopOutcome,
    chases_hand_offs,
    gives_back,
)

logger = logging.getLogger(__name__)


def _cancel_outcome(
    *,
    cancelled: bool,
    message: str,
    state: Optional[str] = None,
    thread_id: Optional[str] = None,
    task_id: Optional[str] = None,
    returned_steers: Optional[list] = None,
) -> dict:
    """The one shape a cancel answers in — one user-facing action, one envelope.

    ``state`` is the machine-readable reason a cancel did nothing, so it is
    absent exactly when one was dispatched. ``thread_id`` and ``task_id`` stay
    separate keys rather than one generic subject id because the two endpoints
    cancel different objects, and a client reading the answer has to know which
    of them it got back. ``returned_steers`` are the user's steers a stop
    gave back, for the composer; present on every answer of an endpoint that
    returns them, so a lost response is recovered by asking again.
    """
    outcome: dict = {"cancelled": cancelled}
    if thread_id is not None:
        outcome["thread_id"] = thread_id
    if task_id is not None:
        outcome["task_id"] = task_id
    if state is not None:
        outcome["state"] = state
    outcome["message"] = message
    if returned_steers is not None:
        outcome["returned_steers"] = returned_steers
    return outcome


async def _stop_waiting(
    thread_id: str, run_id: str | None, *, by: Stopper
) -> dict | None:
    """End the wait of ``run_id``, or of the thread's latest run when none is
    named, for its computer; None when it does not wait."""
    from src.server.database.runs import restart_resume as rr_db
    from src.server.ports.outbox import nudge
    from src.server.services.computer_wait_actions import publish_wait_ended

    waiting = await rr_db.waiting_run(thread_id)
    if waiting is None or run_id not in (None, str(waiting["conversation_response_id"])):
        return None
    run_id = str(waiting["conversation_response_id"])
    stopped = await rr_db.cancel_wait(thread_id, run_id, by=by)
    if stopped is None:
        return None
    logger.info(f"[cancel] ended the wait of run={run_id} thread={thread_id} by={by}")
    if stopped.returned or stopped.comments:
        from src.server.services.artifacts.comments import publish_returned_comments

        await publish_returned_comments(thread_id, stopped.returned, stopped.comments)
    await publish_wait_ended(run_id, thread_id)
    nudge()
    return _cancel_outcome(
        cancelled=True,
        thread_id=thread_id,
        returned_steers=stopped.returned,
        message="Stopped waiting for the computer.",
    )


async def cancel_workflow(
    thread_id: str,
    run_id: Optional[str] = None,
    *,
    by: Stopper = "user",
) -> dict:
    """
    Explicitly cancel a workflow execution (user stop) — v4 honest cancel.

    Records durable cancel *intent* on the run's in_progress row
    (``cancel_requested_at``), then signals the local task via
    ``manager.signal_cancel`` (which interrupts the current step
    immediately). The terminal ``cancelled`` state is written only by the
    finalize CAS when the teardown actually completes — never eagerly from
    here. A cancel that arrives after the run finalized is an honest
    idempotent "already finished", not a recorded losing cancel.

    The subagent kill + registry wipe is owned by the single-owner teardown
    in ``LocalRunExecutor`` when the ``CancelledError`` lands — this
    handler only runs ``cancel_and_clear`` as a safety net when no active
    task exists (e.g. an orphaned registry left by a crash).

    ``run_id`` targets a specific run so a slow/retried stop can't cancel a
    *newer* turn the user started after the stopped one finished. Omitted =
    the thread's active run.

    ``by`` names who asked (``Stopper``). Only the user's own stop hands
    the run's steers back to its caller; any other leaves them with the run
    for its ending to keep for its sender. An agent's or a suspension's stop
    also stops a hand-off steered into a run that has since ended, where it
    went.
    """
    returns = gives_back(by)
    try:
        from src.server.services.runs.executor import (
            LocalRunExecutor,
        )

        manager = LocalRunExecutor.get_instance()
        has_active = await manager.has_active_task_for_thread(thread_id)

        # Manual mutation stop. A manual /compact|/offload registers no
        # workflow task (it runs inside its own HTTP request handler), so when
        # there is no active workflow, stopping the in-flight mutation is the
        # entire job — and it must not stamp cancel intent on a run row. The
        # runner cancels a locally-owned op directly, or flags the stop key a
        # foreign worker's heartbeat polls. (An AUTO compaction runs inside
        # the turn's task — there has_active is True, so we fall through and
        # cancel_workflow's inner_task cancel interrupts the summarize.) A
        # stop that names a run is for that run alone, so a late one never
        # ends a compaction started after it; the stop of a manual one names
        # no run, as it has none.
        if not has_active and not run_id:
            from src.server.services.thread_mutation import ThreadMutationRunner

            stopped = await ThreadMutationRunner.get_instance().request_stop(
                thread_id
            )
            if stopped != "none":
                logger.info(
                    f"Manual mutation stop ({stopped}) by user: {thread_id}"
                )
                return _cancel_outcome(
                    cancelled=True,
                    thread_id=thread_id,
                    returned_steers=[],
                    message=(
                        "Compaction stopped."
                        if stopped == "cancelled"
                        else "Compaction stop signalled to its worker."
                    ),
                )

        # Durable cancel intent on the run row. Only an in_progress row
        # accepts it (the row lock linearizes cancel vs finalize), so this is
        # self-gating: no active run, nothing stamped — the old eager
        # tracker/thread-status "cancelled" writes are gone with it.
        from src.server.database.runs import lifecycle as tl_db

        # `or None`: an empty-string run_id (e.g. `?run_id=`) must resolve
        # like an omitted one, not skip both the active-run lookup and the
        # honest no_active_run response below.
        target_run_id = run_id or None
        active = None
        if target_run_id is None:
            active = await tl_db.get_active_run(thread_id)
            if active:
                target_run_id = str(active["conversation_response_id"])

        # A turn that waits for its computer has ended as far as the ledger
        # goes, so its stop is not an intent on a live row but the end of the
        # wait itself.
        if active is None:
            waited = await _stop_waiting(thread_id, target_run_id, by=by)
            if waited is not None:
                return waited

        intent_state = None
        returned: list = []
        held = 0
        if target_run_id:
            intent = await tl_db.request_run_cancel(
                target_run_id, thread_id=thread_id, by=by
            )
            intent_state = intent["state"]
            logger.info(
                f"[cancel] durable intent for run={target_run_id} "
                f"thread={thread_id}: {intent_state}"
            )
            held = intent.get("held_steers") or 0
            if returns and intent_state == "requested":
                returned = intent.get("returned_steers") or []
                from src.server.services.artifacts.comments import (
                    publish_returned_comments,
                )

                await publish_returned_comments(thread_id, returned)
            elif returns and intent_state in ("already_requested", "already_terminal"):
                # The stamp that returned them may be an earlier call's whose
                # answer was lost.
                from src.server.database.runs import steers as steers_db

                returned = await steers_db.list_returned_steers(target_run_id)

        # Local execution signal. Signal the SAME run the intent was stamped
        # on: if the resolved run finalizes and a newer one starts between
        # the stamp and this call, an untargeted (None) signal would cancel
        # the newer run. None only when no ledger row exists — the pre-START
        # window, where the manager's thread scan is the only handle.
        cancel_success = await manager.signal_cancel(thread_id, target_run_id)

        # F5 nudge: intent stamped but no local executor — the owner is
        # (likely) another worker; nudge it to interrupt now. Best-effort:
        # a lost nudge still converges via the finalize CAS adopting
        # 'cancelled' from the durable intent.
        if not cancel_success and intent_state in ("requested", "already_requested"):
            from src.server.services.runs.cancel import publish_cancel_nudge

            await publish_cancel_nudge(thread_id, target_run_id)

        if not cancel_success and not await manager.has_active_task_for_thread(
            thread_id
        ):
            logger.warning(
                f"Could not cancel background task for {thread_id} "
                "(may be already completed or not found)"
            )
            # Safety net, RUN-scoped: cancel any local subagents the target
            # run left behind (e.g. its main task settled but tail writers
            # survive — an explicit cancel of that run stops its tail too).
            # Never a thread-wide wipe: the target run may live on ANOTHER
            # worker while this registry holds a terminal local run's live
            # tail, whose guard drain must keep seeing its writers.
            if target_run_id:
                # A run this worker is still finalizing reads as inactive once
                # its terminal mark lands, before a stop's bill has claimed
                # its subagents; killing them first would evict that usage.
                await manager.wait_for_persistence(thread_id, target_run_id)
                from src.server.services.background_registry_store import (
                    BackgroundRegistryStore,
                )

                registry_store = BackgroundRegistryStore.get_instance()
                await registry_store.cancel_run_tasks(
                    thread_id, target_run_id, force=True
                )

        if returns and held and intent_state in ("requested", "already_requested"):
            # The stamp left the steers the run holds to its ending: the
            # model call reading them may be confirming them right now. The
            # ending gives back the ones its checkpoint never read.
            from src.server.database.runs import steers as steers_db
            from src.server.services.runs.settled import (
                RUN_SETTLE_WAIT_S,
                wait_run_settled,
            )

            if not await wait_run_settled(target_run_id):
                logger.warning(
                    f"[cancel] run={target_run_id} still holds {held} steer(s) "
                    f"after {RUN_SETTLE_WAIT_S}s; keeping them for the "
                    f"user's next move"
                )
                await steers_db.keep_unanswered_steers(thread_id, target_run_id)
            returned = await steers_db.list_returned_steers(target_run_id)

        if intent_state == "already_terminal" and chases_hand_offs(by):
            from src.server.database.runs import steers as steers_db

            taken = await steers_db.stop_hand_off_steers(thread_id, target_run_id)
            stopped = [await cancel_workflow(thread_id, later, by=by) for later in taken]
            if any(o.get("cancelled") for o in stopped):
                return _cancel_outcome(
                    cancelled=True,
                    thread_id=thread_id,
                    returned_steers=[],
                    message="Cancellation requested for the turn that took the work in.",
                )
        if intent_state == "already_terminal":
            return _cancel_outcome(
                cancelled=False,
                thread_id=thread_id,
                returned_steers=returned,
                state="already_finished",
                message="Run already finished; nothing to cancel.",
            )
        if not cancel_success and intent_state in (None, "not_found"):
            # This cancel stopped nothing (a `not_found` that DID signal is the
            # pre-START window, where the placeholder cancel took). Which
            # nothing decides whether the caller should care: an idle thread
            # had nothing to stop, while a live run means the stop the user
            # asked for never happened. Reporting that is the whole job —
            # cancelling the live run instead is the cross-turn hazard that
            # run_id targeting exists to prevent.
            if await tl_db.get_active_run(thread_id) is None:
                return _cancel_outcome(
                    cancelled=False,
                    thread_id=thread_id,
                    returned_steers=returned,
                    state="no_active_run",
                    message="No active run to cancel.",
                )
            return _cancel_outcome(
                cancelled=False,
                thread_id=thread_id,
                returned_steers=returned,
                state="another_run_active",
                message=(
                    "A run is active on this thread but the one to stop is "
                    "gone; nothing was cancelled."
                ),
            )

        # Reaching here means intent was stamped or a task was signalled: every
        # way of stopping nothing is answered above, with the state token that
        # says which. Keep it that way — a `cancelled: False` with no state
        # would tell a caller a stop failed without telling it what to do.
        logger.info(f"Workflow cancel requested: {thread_id}")
        return _cancel_outcome(
            cancelled=True,
            thread_id=thread_id,
            returned_steers=returned,
            message="Cancellation signal sent. The turn will stop shortly.",
        )

    except Exception as e:
        logger.exception(f"Error cancelling workflow {thread_id}: {e}")
        # The log keeps the exception; the wire gets a fixed string. A ledger
        # or transport failure names hosts, queries and occasionally
        # credential fragments, and this reply crosses to an authenticated
        # caller (src/server/AGENTS.md: sanitize before the wire).
        raise HTTPException(
            status_code=500, detail="Failed to cancel the turn."
        ) from e


async def _task_returned_steers(thread_id: str, task_id: str) -> list:
    """The user's messages the task's latest run gave back, which its cancel
    stamp settles: ``[{content, input_id, timestamp}]``."""
    from src.server.database.runs import task_steers as task_steers_db
    from src.server.database.runs import subagent_runs as sr_db

    task = await sr_db.get_task(thread_id, task_id)
    latest = (task or {}).get("latest_run_id")
    if not latest:
        return []
    return await task_steers_db.list_returned_task_steers(thread_id, task_id, str(latest))


async def _await_task_holds(thread_id: str, task_id: str) -> None:
    """Wait for the stopped task run to end when it still holds the user's
    messages: its stamp left them to the model call reading them, or to its
    ending, which gives back the ones its checkpoint never read."""
    from src.server.database.pool import get_db_connection
    from src.server.database.runs import steers as steers_db
    from src.server.database.runs import subagent_runs as sr_db
    from src.server.services.runs.settled import (
        RUN_SETTLE_WAIT_S,
        wait_run_settled,
    )

    task = await sr_db.get_task(thread_id, task_id)
    latest = (task or {}).get("latest_run_id")
    if not latest:
        return
    async with get_db_connection() as conn:
        held = await steers_db.count_held_user_steers(
            conn,
            ordering_key=steers_db.steer_ordering_key(thread_id, task_id),
            owner_id=str(latest),
        )
    if held and not await wait_run_settled(str(latest), task=True):
        logger.warning(
            f"[cancel-task] task run={latest} still holds {held} message(s) "
            f"after {RUN_SETTLE_WAIT_S}s; answering without them"
        )


async def cancel_subagent_task(
    thread_id: str, task_id: str, *, task_run_id: str | None = None
) -> dict:
    """Targeted stop for one background task (e.g. a workflow run).

    Local-first: when this worker owns the live writer, the registry cancel
    stamps durable intent and interrupts immediately. Otherwise stamp intent
    on the task's active ledger run and nudge the owning worker over the
    shared cancel channel. A lost nudge degrades to the task finishing on
    its own — never a stuck state. Every answer carries the messages the
    stop gave back, so asking again recovers a lost response. With
    ``task_run_id`` it stops only that run: one that ended before the stop
    reached it leaves the task's next run running.
    """
    outcome = await _cancel_subagent_task(thread_id, task_id, task_run_id)
    try:
        if outcome.get("cancelled"):
            await _await_task_holds(thread_id, task_id)
        outcome["returned_steers"] = await _task_returned_steers(thread_id, task_id)
    except Exception:
        logger.exception(
            f"[cancel-task] reading returned steers failed thread={thread_id} "
            f"task={task_id}"
        )
        outcome["returned_steers"] = []
    return outcome


async def stop_subagent_task_for_agent(
    thread_id: str, task_id: str, *, wait: bool
) -> TaskStopOutcome:
    """The main agent's stop of a task of its thread (@@@@Task(action="stop")@@@@).

    The user's stop, its cancel intent stamped here first with
    @@@@AGENT_STOP_ERROR_TYPE@@@@ as the run's failure. That one guarded stamp
    decides whose stop it is: whichever worker ends the run settles it as the
    agent's, and a stop the user asked for first stays theirs
    (@@@@already_stopped@@@@). @@@@_cancel_subagent_task@@@@ then reaches the writer,
    its own stamp leaving this one in place. With @@@@wait@@@@, waited on until
    the run leaves @@@@in_progress@@@@. Raises on a ledger or transport failure.
    """
    from src.server.database.runs import subagent_runs as sr_db
    from src.server.services.runs.settled import wait_run_settled

    active = await sr_db.get_active_task_run(thread_id, task_id)
    if active is None:
        status = (await sr_db.get_latest_run_statuses(thread_id, [task_id])).get(task_id)
        if status is None:
            return "not_found"
        return "already_stopped" if status == "cancelled" else "already_finished"
    task_run_id = str(active["task_run_id"])
    intent = await sr_db.request_task_run_cancel(
        task_run_id,
        thread_id=thread_id,
        failure={"error": "stopped by the agent", "error_type": AGENT_STOP_ERROR_TYPE},
    )
    run = intent["run"] or {}
    if intent["state"] in ("already_terminal", "not_found"):
        return "already_stopped" if run.get("status") == "cancelled" else "already_finished"
    if (run.get("failure") or {}).get("error_type") != AGENT_STOP_ERROR_TYPE:
        return "already_stopped"
    await _cancel_subagent_task(thread_id, task_id, task_run_id)
    if wait and await wait_run_settled(task_run_id, task=True):
        return "stopped"
    return "stopping"


async def _cancel_subagent_task(
    thread_id: str, task_id: str, task_run_id: str | None
) -> dict:
    try:
        from src.server.services.background_registry_store import (
            BackgroundRegistryStore,
        )

        registry_store = BackgroundRegistryStore.get_instance()
        if await registry_store.cancel_task(
            thread_id, task_id, task_run_id=task_run_id
        ):
            logger.info(
                f"[cancel-task] local cancel thread={thread_id} task={task_id}"
            )
            return _cancel_outcome(
                cancelled=True,
                thread_id=thread_id,
                task_id=task_id,
                message="Cancellation signal sent. Task will stop shortly.",
            )

        # Foreign or unknown owner: the ledger is the truth for liveness.
        from src.server.database.runs import subagent_runs as sr_db

        active = await sr_db.get_active_task_run(thread_id, task_id)
        if active is None or task_run_id not in (None, str(active["task_run_id"])):
            statuses = await sr_db.get_latest_run_statuses(thread_id, [task_id])
            status = statuses.get(task_id)
            if status:
                return _cancel_outcome(
                    cancelled=False,
                    thread_id=thread_id,
                    task_id=task_id,
                    state="already_finished",
                    message=f"Task already {status}; nothing to cancel.",
                )
            return _cancel_outcome(
                cancelled=False,
                thread_id=thread_id,
                task_id=task_id,
                state="task_not_found",
                message="No such task on this thread; nothing to cancel.",
            )

        intent = await sr_db.request_task_run_cancel(
            str(active["task_run_id"]), thread_id=thread_id
        )
        if intent["state"] == "already_terminal":
            return _cancel_outcome(
                cancelled=False,
                thread_id=thread_id,
                task_id=task_id,
                state="already_finished",
                message="Task already finished; nothing to cancel.",
            )
        if intent["state"] == "not_found":
            # The local cancel already failed to reach this task, so nothing
            # was stopped — and the run row moved or vanished between the
            # liveness read and the stamp, so nothing was recorded either.
            # Nudging and answering "cancelled" would claim a stop that never
            # happened. The task itself still exists — only its run is gone,
            # which is why this is not ``task_not_found``.
            return _cancel_outcome(
                cancelled=False,
                thread_id=thread_id,
                task_id=task_id,
                state="run_not_found",
                message="No active run for this task; nothing to cancel.",
            )

        from src.server.services.runs.cancel import publish_cancel_nudge

        await publish_cancel_nudge(
            thread_id, None, task_id=task_id, task_run_id=str(active["task_run_id"])
        )
        logger.info(
            f"[cancel-task] intent stamped + nudge published "
            f"thread={thread_id} task={task_id}"
        )
        return _cancel_outcome(
            cancelled=True,
            thread_id=thread_id,
            task_id=task_id,
            message="Cancellation signalled to the task's worker.",
        )
    except Exception as e:
        logger.exception(f"Error cancelling task {task_id} in {thread_id}: {e}")
        # The log keeps the exception; the wire gets a fixed string. A ledger
        # or transport failure names hosts, queries and occasionally
        # credential fragments, and this reply crosses to an authenticated
        # caller (src/server/AGENTS.md: sanitize before the wire).
        raise HTTPException(
            status_code=500, detail="Failed to cancel task."
        ) from e

