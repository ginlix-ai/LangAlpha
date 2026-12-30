"""What a live turn takes in from the outbox: steers and report-backs.

A steer (``hook_type='steer'``) is a message sent into the thread's live run
by the user or the Chief of Staff. It waits parked in the outbox until
the next model call holds it, and the step that reads it confirms it;
one the turn never reads settles when the turn ends (``settle_run_steers``).
Everything below about holding and confirming applies to it too, without
the eligibility reads a report needs.

Report-backs a live turn takes in as a steer:

A report owed to a thread (a task's ``task_report_back``, a background
command's ``command_report_back``, an analyst's ``report_back``, another
agent's ``agent_message``, an automation's ``automation_stopped`` and a call
to a bot from a group chat, ``bot_mention``) waits in the
outbox until its executor posts it as a turn of its own, which it does only
once the thread has no live turn. While the thread's agent is still working,
the turn takes the report in instead, before its next model call:
``SteeredReportInbox.take`` holds every report it can deliver and returns
what the model reads and what the reader is shown, and
``SteeredReportInbox.confirm`` closes them from the model step that reads
them, by which point the message carrying them is checkpointed. A held report
its turn never confirms (the turn died first) is posted as its own turn when
that turn ends, as is a report that lands after the turn's last model call.

Whether a report is still owed is its executor's verdict
(``task_report_verdict``, ``command_report_verdict``,
``analyst_report_verdict``, ``agent_message_verdict``,
``automation_stopped_verdict``, ``mention_verdict``), so the two paths never
disagree; a call to a bot is taken in only by a turn that can answer it
there (``mention.live_verdict``), which the turn runner tells the inbox each
turn (``SteeredReportInbox.answers_calls_as``). What is left to the
executor: a report an executor holds (its POST may be in flight), one whose
own turn was already admitted (its POST landed
before the job recorded it), an analyst's report from an automation run (the
turn carries that run's delivery stamp, which a steer cannot), and anything
whose eligibility cannot be read right now. A task report nothing is owed for
any more is closed without a word, as the executor would drop it.

A wakeup's notice (``wakeup``, ``wakeups/inline.py``) takes the same road,
as an alert the reader is shown as its own row, and so does a background
command's held for the thread's next turn (``command_notice``), which is
never posted: a turn's ending only drops its hold, for the turn after to
take it in, and so does each alert a running pack declares
(``database.runs.alerts``), through its own offer and stamp. Every close of
one it was read for stamps the notice delivered first, as it does a
background command's (``command_runs.result_delivered_at``).
One whose own wake turn was admitted is not left to its executor: it is
stamped to that turn and closed. Each is read once more after the hold, so
one that stopped being owed in between (delivered elsewhere, or a wakeup a
cancel ended outright) is closed rather than shown; so is an automation's
stop notice whose automation was resumed in between.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any

from harness.agent.middleware.steering import ALL_KINDS, SteeredReport
from harness.agent.transcript.sender import MEMBER_SENDER_KEY, MemberSender
from src.server.contracts.group_chat import GroupBot
from src.server.contracts.handoff_keys import ANALYST_THREAD_FIELD, analyst_thread_of
from src.server.database.runs.alerts import table as alert_table
from src.server.database.thread_posts import MENTION_HOOKS
from src.server.contracts.message_refs import OwnChat
from src.server.database.bot_chat_messages import Kind, Message, steer_key
from src.server.services.bots.own_chat import number_read, user_message
from src.server.services.report_back import agent_message as agent_message_rb
from src.server.services.report_back import command as command_rb
from src.server.services.report_back import mention as mention_rb
from src.server.services.report_back.notify_turn import NotOwed, ReportPipeline
from src.server.services.wakeups import inline as wakeup_inline
from src.server.utils.widget_context import (
    build_widget_context_reminder,
    parse_widget_contexts,
)

logger = logging.getLogger(__name__)

# Reports one take lists, oldest first; a read that fills it leaves the rest
# for the next.
_REPORTS_PER_READ = 10

# Each base alert type's two steps on this road, by hook type: what its job
# offers a live turn, and the delivery stamp ahead of the confirm; a pack's
# alert brings its own (``OutboxAlert.offer``, ``.stamp``). Resolved at call
# time, so a patched module attribute is the one called.
_ALERT_OFFERS = {
    "wakeup": lambda job: wakeup_inline.wakeup_offer(job),
    # It has no executor and no turn of its own, so this is its only way in.
    "command_notice": lambda job: _command_offer(job, own_turn=False),
}
_NOTICE_STAMPS = {
    "wakeup": lambda jobs, run_id: wakeup_inline.stamp_held_wakeups(jobs, run_id),
    "command_report_back": lambda jobs, run_id: command_rb.stamp_seen(jobs),
    "command_notice": lambda jobs, run_id: command_rb.stamp_seen(jobs),
}
# The block each group of reports a turn takes in together reads as, by the
# kind its offers carry.
_GROUP_BLOCKS = {
    "wakeup": lambda contents: wakeup_inline.inline_block(contents),
}


class SteeredReportInbox:
    """The server's report inbox for a thread's live turns. What a turn takes
    and confirms never raises: a failed read or write leaves the reports to
    their executors. The reads a waiting run asks who sent what raise, and
    the run counts a failed one as nothing waiting."""

    # The runs it read reports for last, by when it began each read. Kept no
    # longer than a run's live calls need it, and only by this worker's run
    # itself: a run's take and its tool calls run in one process.
    _READS_KEPT = 32

    def __init__(self) -> None:
        # Per run, the last report its read listed: a time, and the id at
        # that time when a full page ended there.
        self._reports_read_at: dict[str, tuple[datetime, str | None]] = {}
        # The run the turn runner last told, the bot it answers calls as and
        # the bot's own chat it is in.
        self._turn: tuple[str, GroupBot | None, OwnChat | None] | None = None

    def bind_turn(self, run_id: str, bot: GroupBot | None, chat: OwnChat | None) -> None:
        """What ``run_id``'s live turn is to a bot that answers in messages:
        ``bot`` is the one it answers group chat calls as, with the tools to
        answer there, else None, which leaves every call to its executor;
        ``chat`` is the bot's own chat the turn is in, where each steer the
        user sends gets an id to be quoted by, else None. Set by the turn
        runner at each turn's start, in the process that runs the turn and
        its takes, so any other run reads neither."""
        self._turn = (run_id, bot, chat)

    async def take(
        self, thread_id: str, run_id: str, *, kinds: Sequence[str] = ALL_KINDS
    ) -> list[SteeredReport]:
        """Hold what ``thread_id``'s live turn can take in: the reports owed
        to it, then the steers sent into it, each oldest first. The turn
        passes their job ids back to ``confirm``."""
        reports = await self._take_reports(thread_id, run_id) if "report" in kinds else []
        steers = await _take_steers(thread_id, run_id) if "steer" in kinds else []
        if steers and self._turn and self._turn[0] == run_id:
            steers = await number_steers(self._turn[2], steers)
        return reports + steers

    def _note_report_read(self, run_id: str, mark: tuple[datetime, str | None]) -> None:
        self._reports_read_at.pop(run_id, None)
        self._reports_read_at[run_id] = mark
        while len(self._reports_read_at) > self._READS_KEPT:
            self._reports_read_at.pop(next(iter(self._reports_read_at)))

    async def pending_steer_senders(
        self, thread_id: str, run_id: str | None
    ) -> list[str]:
        """Who sent the thread steers waiting that ``run_id`` would take in."""
        from src.server.database.runs import steers as steers_db

        return await steers_db.pending_steer_senders(thread_id, run_id)

    async def steerable_alert_senders(
        self, thread_id: str, senders: Mapping[str, str]
    ) -> set[str]:
        """Which of ``senders`` have a notice parked for the thread's live
        turn, each named by the alert type it stands for."""
        from src.server.database.runs import report_holds as report_holds_db

        return set(await report_holds_db.steerable_alert_senders(thread_id, senders))

    def render_group(self, kind: str, contents: list[str]) -> str:
        """The one block the reports of ``kind`` one model call takes in read as."""
        return _GROUP_BLOCKS[kind](contents)

    async def arrived(
        self,
        thread_id: str,
        run_id: str,
        *,
        kinds: Sequence[str] = ALL_KINDS,
        now_only: bool = False,
    ) -> bool:
        """Whether something ``take`` would hand the run has arrived since it
        last read (``run_inbox_arrived``). A report counts once created after
        the run's last read of them here, which saw every one older that it
        left; a run that has read none here watches its steers (and task
        steers to resume) alone. With ``now_only``, only a steer sent with
        Send now counts. A failed read is nothing."""
        from src.server.database.runs import steers as steers_db

        read_at, read_id = (
            self._reports_read_at.get(run_id, (None, None))
            if "report" in kinds and not now_only
            else (None, None)
        )
        resumes = "resume" in kinds
        if "steer" not in kinds and not resumes and read_at is None:
            return False
        try:
            return await steers_db.run_inbox_arrived(
                thread_id,
                run_id,
                steers="steer" in kinds,
                reports_since=read_at,
                reports_since_id=read_id,
                resumes=resumes,
                now_only=now_only,
            )
        except Exception:
            # Read every 2 s by every waiting call: an outage is loud elsewhere.
            logger.debug(
                f"[REPORT_STEER] Reading what arrived for run {run_id} failed",
                exc_info=True,
            )
            return False

    async def _take_reports(self, thread_id: str, run_id: str) -> list[SteeredReport]:
        from src.server.database.runs import report_holds as report_holds_db

        # A second early, for the server's clock against the database's.
        began = datetime.now(UTC) - timedelta(seconds=1)
        try:
            jobs = await report_holds_db.list_steerable_report_jobs(
                thread_id, limit=_REPORTS_PER_READ
            )
        except Exception:
            logger.warning(
                f"[REPORT_STEER] Listing reports owed to {thread_id} failed",
                exc_info=True,
            )
            return []
        told = self._turn
        live = told[1] if told is not None and told[0] == run_id else None
        decisions = await asyncio.gather(*(_decide(job, thread_id, live) for job in jobs))
        if not jobs:
            self._note_report_read(run_id, (began, None))
            return []

        offers = [d for d in decisions if isinstance(d, SteeredReport)]
        unowed = [
            str(job["hook_outbox_id"])
            for job, d in zip(jobs, decisions)
            if isinstance(d, NotOwed)
        ]

        # Separate failure domains: a failed close must not drop reports this
        # turn already holds, or they would sit parked until the turn ends.
        held: set[str] = set()
        later: frozenset = frozenset()
        try:
            # A watched message reserves its report-back as the run takes it
            # in, and only a run that holds it keeps the reservation.
            offered = {r.job_id for r in offers}
            async with agent_message_rb.watch_for_hold(
                run_id, thread_id, [j for j in jobs if str(j["hook_outbox_id"]) in offered]
            ) as taking:
                later = taking.later
                offers = taking.offers(offers)
                held = set(
                    await report_holds_db.hold_steered_report_jobs(
                        [r.job_id for r in offers], run_id=run_id, watch=taking.watch
                    )
                )
                await taking.held(held)
        except Exception:
            logger.warning(
                f"[REPORT_STEER] Holding steered reports for {thread_id} failed",
                exc_info=True,
            )
        # Only a read that listed them saw them: one that failed leaves the
        # run's waits watching for every report it has not seen. A full page
        # saw only through its last, so those past it still count, unless it
        # kept every one for later (left to its executor, or a watched
        # message left for a turn of its own): the next read lists the same
        # page, and a report it never reaches would end every wait for
        # nothing.
        mark: tuple[datetime, str | None] = (began, None)
        if len(jobs) >= _REPORTS_PER_READ and any(
            d is not None and str(job["hook_outbox_id"]) not in later
            for job, d in zip(jobs, decisions)
        ):
            mark = (jobs[-1]["created_at"], str(jobs[-1]["hook_outbox_id"]))
        self._note_report_read(run_id, mark)
        held -= await _overtaken_since_read(
            [job for job in jobs if str(job["hook_outbox_id"]) in held], run_id
        )
        held -= await _alerts_settled_since_read(
            [job for job in jobs if str(job["hook_outbox_id"]) in held], run_id
        )
        resumed = await _stops_settled_since_read(
            [job for job in jobs if str(job["hook_outbox_id"]) in held], run_id
        )
        held -= resumed
        closed: list[str] = list(resumed)
        try:
            closed += await report_holds_db.close_unowed_report_jobs(unowed)
        except Exception:
            logger.warning(
                f"[REPORT_STEER] Closing reports owed nothing on {thread_id} failed",
                exc_info=True,
            )

        reports = [r for r in offers if r.job_id in held]
        if reports or closed:
            logger.info(
                f"[REPORT_STEER] Thread {thread_id} run {run_id} took "
                f"{len(reports)} report(s) in as a steer, closed {len(closed)} "
                f"owed nothing"
            )
            # Neither reads as owed any more; the analyst's watch_clear wakes
            # its own watchers.
            from src.server.services.report_back.subagent import (
                publish_cleared_wake,
            )

            await publish_cleared_wake(thread_id)
        return reports

    async def confirm(self, run_id: str, job_ids: list[str]) -> None:
        """Close the rows ``run_id`` held, now that the model step reading
        them has begun: the graph checkpoints each step before the next
        starts, so the message carrying them is durable. A failure here
        repeats a row when the turn ends (a steer as the next turn's input, a
        report as its own turn), never loses it. So does a failed delivery
        stamp: the rows stay held, for the turn's ending to stamp and confirm
        against its checkpoint."""
        from src.server.database.runs import steers as steers_db

        try:
            await _stamp_held_notices(job_ids, run_id)
        except Exception:
            logger.warning(
                f"[REPORT_STEER] Stamping the notices run {run_id} holds failed; "
                f"leaving {job_ids} held",
                exc_info=True,
            )
            return
        try:
            closed = await steers_db.confirm_jobs(job_ids, owner=("run", run_id))
        except Exception:
            logger.warning(
                f"[REPORT_STEER] Confirming rows {job_ids} for run {run_id} failed",
                exc_info=True,
            )
            return
        if len(closed) != len(job_ids):
            logger.warning(
                f"[REPORT_STEER] Run {run_id} confirmed {len(closed)} of "
                f"{len(job_ids)} held row(s)"
            )

    # Background tasks (``report_back.task_steer``). The agent reaches the
    # ledger only through this port, so the task's side of steering is here
    # too.

    async def admit_task(self, **kwargs) -> dict:
        """Accept a message into a task's live run; raises, since the sender
        is told whether it got in."""
        from src.server.services.report_back.task_steer import admit_task_message

        return await admit_task_message(**kwargs)

    async def take_task(
        self, thread_id: str, task_id: str, task_run_id: str
    ) -> list[dict]:
        """Hold the steers waiting for ``task_run_id``, oldest first:
        ``[{job_id, content, input_id, sender}]``, with the member who wrote
        one in a shared workspace (``MEMBER_SENDER_KEY``)."""
        from src.server.database.runs import steers as steers_db

        try:
            jobs = await steers_db.list_takeable_jobs(
                thread_id, ["steer"], target="task", task_id=task_id
            )
            if not jobs:
                return []
            held = set(
                await steers_db.hold_jobs(
                    [str(job["hook_outbox_id"]) for job in jobs],
                    owner=("task", task_run_id),
                )
            )
        except Exception:
            logger.warning(
                f"[TASK_STEER] Taking steers for task run {task_run_id} failed",
                exc_info=True,
            )
            return []
        return [_taken(job) for job in jobs if str(job["hook_outbox_id"]) in held]

    async def task_arrived(
        self, thread_id: str, task_id: str, task_run_id: str, *, now_only: bool = False
    ) -> bool:
        """Whether a steer ``take_task`` would hold for ``task_run_id`` waits,
        with ``now_only`` one sent with Send now. A failed read is nothing."""
        from src.server.database.runs import steers as steers_db

        try:
            return await steers_db.task_steer_arrived(
                thread_id, task_id, task_run_id, now_only=now_only
            )
        except Exception:
            logger.debug(
                f"[TASK_STEER] Reading steers waiting for task {task_id} failed",
                exc_info=True,
            )
            return False

    async def confirm_task(self, task_run_id: str, job_ids: list[str]) -> None:
        from src.server.database.runs import steers as steers_db

        try:
            await steers_db.confirm_jobs(job_ids, owner=("task", task_run_id))
        except Exception:
            logger.warning(
                f"[TASK_STEER] Confirming {job_ids} for task run {task_run_id} "
                f"failed",
                exc_info=True,
            )

    async def take_resumes(self, thread_id: str, run_id: str) -> list:
        from src.server.services.report_back.task_steer import take_resumes

        try:
            return await take_resumes(thread_id, run_id)
        except Exception:
            logger.warning(
                f"[TASK_STEER] Taking task resumes for {thread_id} failed",
                exc_info=True,
            )
            return []

    async def hand_off_resumes(
        self,
        thread_id: str,
        run_id: str,
        task_id: str,
        task_run_id: str,
        job_ids: list[str],
    ) -> list[str]:
        """The ids handed to the resumed run; none when the hand-off failed,
        which refuses the resume, so the rows stay with ``run_id`` to give
        back."""
        from src.server.services.report_back.task_steer import hand_off_resumes

        try:
            return await hand_off_resumes(
                thread_id, run_id, task_id, task_run_id, job_ids
            )
        except Exception:
            logger.warning(
                f"[TASK_STEER] Handing resumes {job_ids} from run {run_id} to "
                f"task run {task_run_id} failed",
                exc_info=True,
            )
            return []

    async def confirm_resumes(self, run_id: str, job_ids: list[str]) -> None:
        from src.server.services.report_back.task_steer import confirm_resumes

        try:
            await confirm_resumes(run_id, job_ids)
        except Exception:
            logger.warning(
                f"[TASK_STEER] Confirming resumes {job_ids} for run {run_id} failed",
                exc_info=True,
            )

    async def release_resumes(
        self,
        thread_id: str,
        run_id: str,
        task_id: str,
        job_ids: list[str],
        *,
        counted: bool = True,
        final: bool = False,
    ) -> None:
        from src.server.services.report_back.task_steer import release_resumes

        try:
            await release_resumes(
                thread_id, run_id, task_id, job_ids, counted=counted, final=final
            )
        except Exception:
            logger.warning(
                f"[TASK_STEER] Releasing resumes {job_ids} for run {run_id} failed",
                exc_info=True,
            )


async def take_steers_ahead(
    thread_id: str, run_id: str, chat: OwnChat | None = None
) -> list[SteeredReport]:
    """Hold the steers sent before ``run_id``'s input, for its turn to open
    with them ahead of that input. A failed read or hold leaves them to the
    turn's first model call, which reads them after the input instead.
    ``chat`` is the bot's own chat the turn is in, whose steers have ids."""
    return await number_steers(
        chat, await _take_steers(thread_id, run_id, ahead_only=True), kind="ahead"
    )


async def _takeable(thread_id: str, run_id: str, *, ahead_only: bool) -> list[dict]:
    """The thread steers no live agent holds, oldest first: all of those sent
    before ``run_id``'s input, else a page."""
    from src.server.database.runs import steers as steers_db

    # Unbounded ahead of the input: a steer past a page would otherwise
    # be read after the newer input it was sent before.
    jobs = await steers_db.list_takeable_jobs(
        thread_id, ["steer"], run_id=run_id, limit=None if ahead_only else 50
    )
    return [job for job in jobs if job.get("before_run")] if ahead_only else jobs


async def _take_steers(
    thread_id: str, run_id: str, *, ahead_only: bool = False
) -> list[SteeredReport]:
    """Hold the thread steers no live agent holds, oldest first. A failed
    read or hold leaves them parked for the next call or the run's end."""
    from src.server.database.runs import steers as steers_db

    try:
        jobs = await _takeable(thread_id, run_id, ahead_only=ahead_only)
        if not jobs:
            return []
        held = set(
            await steers_db.hold_jobs(
                [str(job["hook_outbox_id"]) for job in jobs],
                owner=("run", run_id),
                ahead_of_input=ahead_only,
            )
        )
    except Exception:
        logger.warning(
            f"[REPORT_STEER] Taking steers for {thread_id} failed", exc_info=True
        )
        return []
    steers = [_steer_offer(job) for job in jobs if str(job["hook_outbox_id"]) in held]
    if steers:
        logger.info(
            f"[REPORT_STEER] Thread {thread_id} run {run_id} took {len(steers)} "
            f"steer(s)"
        )
    return steers


def _chat_message(steer: SteeredReport, kind: Kind) -> Message | None:
    """A steer as a message of a bot's own chat: one its user sent."""
    if (steer.sender or "user") != "user" or steer.origin:
        return None
    return user_message(
        steer_key(steer.job_id),
        kind,
        steer.content,
        shown=steer.shown.get("artifact_comments"),
        request_key=steer.request_key,
    )


async def number_steers(
    chat: OwnChat | None, steers: list[SteeredReport], *, kind: Kind = "steer"
) -> list[SteeredReport]:
    """``steers`` with the id of each the user sent in a bot's own chat.
    ``kind`` says how the turn reads them: ahead of its input, or as it runs."""
    if chat is None:
        return steers
    messages = [_chat_message(steer, kind) for steer in steers]
    refs = iter(await number_read(chat, [m for m in messages if m]))
    return [
        replace(steer, ref=next(refs)) if message else steer
        for steer, message in zip(steers, messages)
    ]


async def number_opening(chat: OwnChat, run_id: str, opener: Message) -> str | None:
    """The id of the message a fresh turn of a bot's own chat opens on.
    Numbered after the steers sent before it, which the turn reads first
    (:func:`take_steers_ahead`), so the chat's numbers run as it reads."""
    try:
        jobs = await _takeable(chat.thread_id, run_id, ahead_only=True)
    except Exception:
        logger.warning(
            f"[REPORT_STEER] Reading the steers ahead of {run_id} failed", exc_info=True
        )
        jobs = []
    ahead = [m for job in jobs if (m := _chat_message(_steer_offer(job), "ahead"))]
    return (await number_read(chat, [*ahead, opener]))[-1]


def _steer_offer(job: dict) -> SteeredReport:
    payload = job.get("payload") or {}
    cards = payload.get("widget_contexts") or []
    attached = build_widget_context_reminder(parse_widget_contexts(cards))
    shown = {
        "artifact_comments": payload.get("artifact_comments"),
        # A card is drawn from its text, so its raw data, up to 100 KB, stays
        # on the job's row and out of the conversation's state.
        "widget_contexts": [
            {k: v for k, v in c.items() if k != "data" or not c.get("text")}
            for c in cards
        ],
    }
    return SteeredReport(
        job_id=str(job["hook_outbox_id"]),
        content=payload.get("content") or "",
        kind="steer",
        attached=(attached or "").strip(),
        shown={key: part for key, part in shown.items() if part},
        sender=payload.get("sender") or "user",
        platform=payload.get("platform") or None,
        request_key=payload.get("request_key") or None,
        origin=payload.get("origin") or None,
        timestamp=payload.get("timestamp"),
        created_at=job.get("created_at"),
        user_id=payload.get("user_id"),
        member=MemberSender.of(payload),
    )


async def _overtaken_since_read(held: list[dict], run_id: str) -> set[str]:
    """The held analyst reports to give back because a newer run on the
    analyst's thread started between the offer's read and the hold: that run
    reports back when it ends, and its executor drops this one without
    tearing the pair down. Read once the hold is in, so a run starting later
    starts after delivery. A read that fails leaves the report to its
    executor, as ``_decide`` does; a failed release leaves it held for no
    message, which the run's finalize releases."""
    from src.server.database.runs import report_holds as report_holds_db
    from src.server.services.report_back.handoff.executor import overtaking_run

    async def overtaken(job: dict) -> bool:
        try:
            analyst_thread_id = analyst_thread_of(job.get("payload") or {})
            if not analyst_thread_id:
                raise KeyError(ANALYST_THREAD_FIELD)
            return await overtaking_run(job.get("run_id"), analyst_thread_id) is not None
        except Exception:
            logger.warning(
                f"[REPORT_STEER] Re-reading report job {job['hook_outbox_id']} "
                f"failed; leaving it to its executor",
                exc_info=True,
            )
            return True

    analyst = [job for job in held if job["hook_type"] == "report_back"]
    flags = await asyncio.gather(*(overtaken(job) for job in analyst))
    given_back = [
        str(job["hook_outbox_id"]) for job, flag in zip(analyst, flags) if flag
    ]
    if given_back:
        try:
            await report_holds_db.release_steered_report_jobs(given_back, run_id=run_id)
        except Exception:
            logger.warning(
                f"[REPORT_STEER] Releasing overtaken reports {given_back} failed",
                exc_info=True,
            )
    return set(given_back)


async def _alerts_settled_since_read(held: list[dict], run_id: str) -> set[str]:
    """The held alerts closed because they stopped being owed between the
    offer's read and the hold: a delivery elsewhere, a target that moved on,
    or a cancel that ends a wakeup outright (an archive, a workspace
    delete). A cancel the user makes is decided against the hold itself
    (the notice is too late once held), so it never reaches here. A failed
    read leaves them held, to be shown as read."""
    from src.server.database.runs import report_holds as report_holds_db

    types = alert_table().alerts
    alerts = [str(job["hook_outbox_id"]) for job in held if job["hook_type"] in types]
    if not alerts:
        return set()
    try:
        closed = set(await report_holds_db.close_unowed_held_alerts(alerts, run_id))
    except Exception:
        logger.warning(
            f"[REPORT_STEER] Re-reading held alerts {alerts} failed",
            exc_info=True,
        )
        return set()
    if closed:
        logger.info(
            f"[REPORT_STEER] Run {run_id} closed {len(closed)} alert(s) "
            f"settled since its read"
        )
    return closed


async def _stops_settled_since_read(held: list[dict], run_id: str) -> set[str]:
    """The held stop notices closed because their automation was resumed or
    deleted between the offer's read and the hold, as for alerts above. A
    failed read leaves them held, to be shown as read."""
    from src.server.database.agent_messages import (
        AUTOMATION_STOPPED_HOOK,
        close_resumed_held_stops,
    )

    stops = [
        str(job["hook_outbox_id"])
        for job in held
        if job["hook_type"] == AUTOMATION_STOPPED_HOOK
    ]
    if not stops:
        return set()
    try:
        closed = set(await close_resumed_held_stops(stops, run_id))
    except Exception:
        logger.warning(
            f"[REPORT_STEER] Re-reading held stop notices {stops} failed",
            exc_info=True,
        )
        return set()
    if closed:
        logger.info(
            f"[REPORT_STEER] Run {run_id} closed {len(closed)} stop notice(s) "
            f"whose automation was resumed since its read"
        )
    return closed


async def _stamp_held_notices(job_ids: list[str], run_id: str) -> None:
    """Stamp the notices among ``job_ids`` delivered to ``run_id`` ahead of
    the confirm that closes them, each by its own type: the alerts, and the
    background commands' ends. Raises when the read fails, or a stamp its
    type will not close without."""
    from src.server.database.runs import report_holds as report_holds_db

    by_type: dict[str, list[dict]] = {}
    for job in await report_holds_db.held_notice_jobs(job_ids, run_id):
        if _notice_stamp(job["hook_type"]) is not None:
            by_type.setdefault(job["hook_type"], []).append(job)
    for hook_type, jobs in by_type.items():
        await _notice_stamp(hook_type)(jobs, run_id)


def _notice_stamp(hook_type: str):
    """The delivery stamp of a notice of ``hook_type``: the base's, or the
    one its pack's alert brings; None for a type with none."""
    stamp = _NOTICE_STAMPS.get(hook_type)
    if stamp is None:
        alert = alert_table().alerts.get(hook_type)
        stamp = alert.stamp if alert is not None else None
    return stamp


async def _decide(
    job: dict, thread_id: str, live: GroupBot | None = None
) -> SteeredReport | NotOwed | None:
    """The report to steer, ``NotOwed`` to close it, or None to leave it to
    its executor (as is any job whose read fails). ``live`` is the bot the
    turn answers group chat calls as."""
    try:
        if job["hook_type"] == "task_report_back":
            return await _task_offer(job)
        if job["hook_type"] == "command_report_back":
            return await _command_offer(job)
        if job["hook_type"] in agent_message_rb.PIPELINES:
            return await _pipeline_offer(job, agent_message_rb.PIPELINES[job["hook_type"]])
        if job["hook_type"] in MENTION_HOOKS:
            return await _pipeline_offer(
                job, mention_rb.PIPELINE, verdict=partial(mention_rb.live_verdict, live=live)
            )
        offer = _ALERT_OFFERS.get(job["hook_type"])
        if offer is not None:
            return await offer(job)
        table = alert_table()
        alert = table.alerts.get(job["hook_type"])
        if alert is not None:
            # A pack's alert that no turn here can take in is its executor's.
            if job["hook_type"] not in table.running or alert.offer is None:
                return None
            return await alert.offer(job)
        return await _analyst_offer(job, thread_id)
    except Exception:
        logger.warning(
            f"[REPORT_STEER] Reading report job {job['hook_outbox_id']} "
            f"for {thread_id} failed; leaving it to its executor",
            exc_info=True,
        )
        return None


async def _task_offer(job: dict) -> SteeredReport | NotOwed | None:
    from src.server.services.report_back.subagent import TASK_PIPELINE

    payload = job.get("payload") or {}
    if not payload.get("task_run_id") or not payload.get("task_id"):
        return None
    return await _pipeline_offer(job, TASK_PIPELINE)


async def _command_offer(job: dict, *, own_turn: bool = True) -> SteeredReport | NotOwed | None:
    """A background command's notice. ``own_turn``: it may have posted a
    turn of its own, which a ``command_notice`` never does."""
    if not (job.get("payload") or {}).get("command_id"):
        return None
    return await _pipeline_offer(job, command_rb.COMMAND_PIPELINE, own_turn=own_turn)


async def _pipeline_offer(
    job: dict,
    pipeline: ReportPipeline,
    *,
    own_turn: bool = True,
    verdict: Callable[[dict], Awaitable[Any]] | None = None,
) -> SteeredReport | NotOwed | None:
    """A report-back's offer by its pipeline's verdict, or ``verdict`` where
    a live turn decides by its own, which answers None to leave the job be;
    None too when its own turn was admitted, which its executor recovers the
    job from."""
    from src.server.database.runs import lifecycle as tl_db

    job_id = str(job["hook_outbox_id"])
    if own_turn and await tl_db.find_run_by_request_key(pipeline.request_key(job_id)):
        return None
    verdict = await (verdict or pipeline.verdict)(job)
    if verdict is None or isinstance(verdict, NotOwed):
        return verdict
    return SteeredReport(
        job_id=job_id,
        content=verdict.message(steered=True),
        shown={"report_source": verdict.report_source},
    )


async def _analyst_offer(job: dict, thread_id: str) -> SteeredReport | None:
    from src.server.services.report_back.handoff.executor import (
        analyst_report_verdict,
        analyst_request_key,
        overtaking_run,
        report_message,
        summary_started,
    )
    from src.utils.cache.redis_cache import get_cache_client

    job_id = str(job["hook_outbox_id"])
    cache = get_cache_client()
    owed = await analyst_report_verdict(cache, job)
    # Nothing owed is the executor's to drop too: its drop owns the pair's
    # teardown, as its close does of a report the run's last message made.
    if (
        isinstance(owed, NotOwed)
        or not owed.steerable_into(thread_id)
        or owed.closed_by_message
    ):
        return None
    # Its summary run already started (the executor recovers the job from
    # there), or a newer run took the report over (the executor drops it).
    if await summary_started(
        cache, owed.dispatcher_thread_id, owed.analyst_thread_id, analyst_request_key(job_id)
    ):
        return None
    if await overtaking_run(job.get("run_id"), owed.analyst_thread_id):
        return None
    # A message the run sent this thread is still on its way, and may be the
    # one that closes the report: the executor takes the report after it.
    if owed.message_going:
        return None
    # A hand-off from this thread still waits on the analyst's: the run that
    # reads it reports back instead (the executor waits it out).
    from src.server.database.runs import steers as steers_db

    if await steers_db.has_live_hand_off(owed.analyst_thread_id, owed.dispatcher_thread_id):
        return None
    content, report_source = await report_message(owed, steered=True)
    return SteeredReport(
        job_id=job_id,
        content=content,
        shown={"report_source": report_source.model_dump(exclude_none=True)},
    )


# ---------------------------------------------------------------------------
# A run's ending, for the rows it still holds. A row is held from the step
# that took it in until the model call that reads it confirms it; a stop or a
# lost worker between the two leaves it held with its message already
# checkpointed, and settling it as unread would give back, or post again,
# what the thread already shows.
# ---------------------------------------------------------------------------


async def confirm_checkpointed_holds(thread_id: str, run_id: str) -> list[str]:
    """Close as delivered the rows ``run_id`` holds whose steering message
    reached its checkpoint, ahead of its finalize settling the rest. Never
    raises: a row left held is settled as unread, as before."""
    from src.server.database.runs import steers as steers_db

    try:
        held = await steers_db.list_held_jobs(thread_id, owner=("run", run_id))
        if not held:
            return []
        from src.server.services.history.reader import CheckpointHistoryReader

        state = await CheckpointHistoryReader.get_instance().aget_run_state(
            thread_id, run_id
        )
        return await _confirm_found(held, state, ("run", run_id))
    except Exception:
        logger.warning(
            f"[REPORT_STEER] Confirming checkpointed holds of run {run_id} failed",
            exc_info=True,
        )
        return []


async def confirm_checkpointed_task_holds(
    thread_id: str, task_id: str, task_run_id: str
) -> list[str]:
    """``confirm_checkpointed_holds`` for a task run, read from its task's
    checkpoint namespace."""
    from src.server.database.runs import steers as steers_db

    try:
        held = await steers_db.list_held_jobs(
            thread_id, owner=("task", task_run_id), task_id=task_id
        )
        if not held:
            return []
        from src.server.services.history.reader import CheckpointHistoryReader

        state = await CheckpointHistoryReader.get_instance().graph.aget_state(
            {"configurable": {"thread_id": thread_id, "checkpoint_ns": f"task:{task_id}"}}
        )
        return await _confirm_found(held, state, ("task", task_run_id))
    except Exception:
        logger.warning(
            f"[TASK_STEER] Confirming checkpointed holds of task run "
            f"{task_run_id} failed",
            exc_info=True,
        )
        return []


async def _confirm_found(held: list[str], state, owner: tuple[str, str]) -> list[str]:
    from harness.agent.middleware.steering import checkpointed_holds
    from src.server.database.runs import steers as steers_db

    messages = ((getattr(state, "values", None) or {}) if state else {}).get(
        "messages"
    )
    found = checkpointed_holds(messages or [], owner[1])
    ids = [job_id for job_id in held if job_id in found]
    if not ids:
        return []
    if owner[0] == "run":
        await _stamp_held_notices(ids, owner[1])
    closed = await steers_db.confirm_jobs(ids, owner=owner)
    if closed:
        logger.info(
            f"[REPORT_STEER] {owner[0]} {owner[1]} ended holding "
            f"{len(closed)} checkpointed row(s); confirmed them"
        )
    return closed


def _taken(job: dict) -> dict:
    payload = job.get("payload") or {}
    taken = {
        "job_id": str(job["hook_outbox_id"]),
        "content": payload.get("content") or "",
        "input_id": payload.get("input_id"),
        "sender": payload.get("sender"),
    }
    if payload.get(MEMBER_SENDER_KEY):
        taken[MEMBER_SENDER_KEY] = payload[MEMBER_SENDER_KEY]
    return taken
