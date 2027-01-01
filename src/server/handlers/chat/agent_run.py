"""The agent's turn workflow: an async SSE generator.

This module contains the ``astream_agent_workflow`` async generator.
Request preparation, persistence,
error handling, and streaming logic is delegated to ``request_prep`` and
``services.runs.admission``; the agent's own concerns (workspace session,
sandbox, background subagent orchestration, completion callback)
remain inline.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from dataclasses import replace
from datetime import datetime, timezone
from functools import partial
from typing import Any

from fastapi import HTTPException
from langgraph.types import Command

from harness.core.project_context import ProjectContext, run_with_project
from src.llms.llm import LLM
from src.llms.reasoning import PERSISTENT, PERSISTENT_TURN_S
from src.server.dependencies.usage_limits import outlast_burst_slot
from src.server.services.runs.executor import ABANDON_AFTER_META
from src.server import runtime
from src.server.database.conversation.threads_read import (
    read_thread_subagents_allowed,
)
from src.server.services.shared_workspaces.member_context import (
    for_turn as member_context_for_turn,
    replaced_turn_typed,
)
from src.server.services.shared_workspaces.turn import TurnIdentity
from src.server.services.agent_profiles import TurnBot
from src.server.services.forks.carry import ForkTurnStart
from src.server.services.forks.start import ThreadStart
from src.server.database import thread_posts as posts_db
from src.server.database.runs.hook_jobs import BOT_RUN_META
from src.server.services.report_back import mention as mention_rb
from src.server.services.thread_posts import bot_copies
from src.server.database.workspace import update_workspace_activity
from src.server.services.commands.mirror import mirror_computer
from src.server.database.computer_move import moving_with_computer
from src.server.services.computer_move import wait_out_computer_move
from src.server.services.computer_disk import TURN_MEASURE_MIN_INTERVAL_SECONDS
from src.server.services import agent_messages
from src.server.services.drive import former_memos
from src.server.services.computer_wait_actions import waited_already
from src.server.services.computer_wait import ComputerWait
from src.server.services.computer_watch import TurnComputerWatch
from src.server.services.computer_usage.causes import computer_cause, turn_cause
from src.server.services.idle_policy import use_of
from src.server.services.history.window import runs_held
from src.server.services.llm.claude_code import run_stamp
from src.server.services.runs.pending_input import (
    needs_resend,
    pending_input_stamp,
)
from src.server.services.runs.sse_producer import RunSSEProducer
from src.server.services.turn_awake import held_awake
from src.server.models.chat import (
    ChatRequest,
    MentionReport,
    serialize_hitl_response_map,
)
from src.server.services.background_registry_store import BackgroundRegistryStore
from src.server.services.runs import restart_drain
from src.server.services.runs.executor import LocalRunExecutor
from src.server.services.workspace_manager import WorkspaceManager
from src.observability import (
    chat_turn_phase_duration_ms,
    safe_record,
)
from src.server.utils.directive_context import (
    build_directive_reminder,
    parse_directive_contexts,
)
from src.server.utils.widget_context import (
    build_widget_context_reminder,
    parse_widget_contexts,
    serialize_widget_contexts_for_metadata,
)
from src.server.utils.credit_resume_context import build_credit_resume_update
from src.server.handlers.chat import pack_context
from src.server.models.chat_attachment import TurnAttachments
from src.server.services.chat_attachment_turns import (
    mark_sent as mark_attachments_sent,
    refuse_too_large,
    resolve_turn_attachments,
)
from src.server.database.conversation.queries import set_run_query_metadata
from src.server.database.pool import get_db_connection
from src.server.database.conversation.senders import UNTYPED_KEY
from src.server.utils.multimodal_context import (
    build_attachment_metadata,
    drop_gone_metadata,
)

from src.server.services.agent_build import build_agent_graph_with_session
from src.server.services.home_placement import HomeTurnStart
from harness.agent.middleware.compaction.brief import BRIEF_CONFIG_KEY
from harness.agent.middleware.credit_gate import run_with_credit_gate
from harness.agent.transcript.sender import escape_unrecorded

from .request_prep import (
    DISPATCH_STARTED_MARKER,
    _resolve_fork,
    build_graph_config,
    build_turn_context,
    with_persistent,
    turn_start_checkpoint_id,
    read_disk_notice,
    PriorThread,
    ensure_thread,
    make_thread,
    init_tracking,
    inject_inline_reminders,
    logger,
    normalize_request_messages,
    prepare_skill_contexts,
    process_hitl_response,
    provenance_metadata,
    retried_on_its_surface,
    serialize_context_metadata,
    surface_stamp,
    turn_skill_names,
    turn_surface,
    with_bot_surface,
    user_skill_commands,
)
from src.server.contracts.turn_kinds import (
    RUN_SPEED_META,
    UNWATCHED_RUN_META,
    announced,
)
from src.server.services import automation_delivery, automation_settlement
from src.server.services.credit_gate_port import build_run_credit_gate
from src.server.services.metered_charges import charge_owed
from src.server.services.report_back.handoff import carry
from src.server.contracts.handoff_keys import BOT_HANDS_TO_CONFIG_KEY, ORIGIN_THREAD_META
from src.server.contracts.group_chat import TEAMMATE_CALL_CONFIG_KEY
from src.server.database.runs.teammate_runs import TEAMMATE_RUN_META
from src.server.services.bots.teammate_turns import teammate_behind
from src.server.services.runs.admission import (
    RunScope,
    begin_run,
    dedup_retransmit_or_raise,
)
from src.server.services.artifacts.comments import CommentSendScope, stamp_send
from src.server.services.turn_origin import origin_thread_handles, read_saved_from_thread
from src.server.services.turn_runtime import TurnRoute

from .admission_gate import (
    agent_steer_of,
    behind_no_wait,
    steer_allowed,
    wait_or_steer,
)
from .attachments import attach_request_files
from .error_handling import handle_workflow_error
from .agent_change import cancel_tool_calls_it_lacks, opens_afresh, set_aside_card
from src.llms.claude_code import is_claude_code_model
from src.server.services.llm.clients import is_own_key_turn
from src.server.services.llm.config import apply_fetch_override, resolve_llm_config
from src.server.services.llm.subagents import run_effort
from src.server.services.llm import thread_model
from .thread_picks import ThreadPicks
from .steering import (
    needs_own_turn,
    open_with_steers_ahead,
    opening_message_ref,
    own_turn_fields,
    reads_stop_as_answer,
)
from .run_stream_reader import stream_from_log
from .computer_acquire import (
    ParkedForComputer,
    StoppedAwaitingComputer,
    acquire_session,
    close_without_computer,
)
from .detached import fire_and_forget as _fire_and_forget
from src.server.handlers.handoff_brief import brief_for_turn, brief_kept_at_head, brief_owed_at


def _turn_held(data: dict) -> str:
    """A ``turn_held`` frame. Id 0 like ``workspace_status``: it comes before
    the run has a stream to resume, so no cursor counts it."""
    return f"id: 0\nevent: turn_held\ndata: {json.dumps(data)}\n\n"


async def _admit_attachments(
    attachments: TurnAttachments,
    conn: Any,
    *,
    run_id: str,
    history: tuple[list, list] | None,
) -> None:
    """Stamp the turn's files sent in its START transaction, and correct the
    query row written there when one was no longer there to stamp, so the
    history shows what the agent is told."""
    if await mark_attachments_sent(attachments, conn) and history:
        entries, listed = history
        await set_run_query_metadata(
            conn,
            run_id,
            "attachments",
            drop_gone_metadata(entries, listed, attachments),
        )


async def _record_detected_skills(
    run_id: str,
    query_metadata: dict,
    skill_contexts: list[dict] | None,
    *,
    reused_row: bool = False,
) -> None:
    """START records a typed ``/command`` before the turn's tools are read, so
    its guess can name a skill the turn then refuses or miss one a direct-only
    server makes available. Correct the query row once the turn's own set
    picked the skills, so the history shows the skill the agent was given.
    ``reused_row``: START wrote no row (a retry), so ``query_metadata`` is not
    what the row holds and the row is written whatever it says. Best effort:
    a failed write leaves the history's guess and the turn runs."""
    detected = [{"type": "skills", "name": c["name"]} for c in skill_contexts or ()] or None
    if not reused_row and detected == query_metadata.get("additional_context"):
        return
    if detected is None:
        query_metadata.pop("additional_context", None)
    else:
        query_metadata["additional_context"] = detected
    try:
        async with get_db_connection() as conn:
            await set_run_query_metadata(conn, run_id, "additional_context", detected)
    except Exception:
        logger.warning(
            "[AGENT_CHAT] Could not record run %s's skills on its query row",
            run_id,
            exc_info=True,
        )


async def _resolve_origin_meta(request, thread_id: str) -> dict:
    """The watching Chief of Staff thread (+ dispatch generation) for this run's hooks.

    The dispatch POST carries them; follow-up turns (HITL resume, user
    continuation) inherit them from the previous attempt — the origin is a
    THREAD property, so the stamp must stay sticky or later completions
    would fall out of the Chief of Staff thread's serialization chain (and their
    gen-fenced teardowns out of their dispatch incarnation).
    """
    supplied = getattr(request, "origin_home_thread_id", None)
    if supplied:
        return {
            ORIGIN_THREAD_META: supplied,
            "origin_dispatch_gen": getattr(request, "origin_dispatch_gen", None),
        }
    from src.server.database.runs import lifecycle as tl_db

    # A read failure must PROPAGATE (failing the turn start): stamping None
    # on a transient error wouldn't just mis-key this run — inheritance is
    # sticky, so every later turn would inherit the None and the thread
    # would fall out of its report-back chain permanently.
    prev = await tl_db.get_latest_attempt(thread_id)
    meta = (prev.get("metadata") or {}) if prev is not None else {}
    if not meta.get(ORIGIN_THREAD_META):
        # Only a thread a dispatch started has an origin. A generation without
        # one is a report-back's, stamped by the summary turn that answered it
        # (in Home, or by the retired Flash agent before it), and is that
        # pair's, not the thread's.
        meta = {}
    return {
        ORIGIN_THREAD_META: meta.get(ORIGIN_THREAD_META),
        "origin_dispatch_gen": meta.get("origin_dispatch_gen"),
    }


def _artifact_hook(session, *, thread_id: str, project: ProjectContext | None):
    """The finalize's pre-terminal hook: upload the sandbox images the turn's
    saved messages still name, returning each one's URL for its row."""

    async def capture_artifacts(image_paths) -> dict[str, str]:
        if not (session and session.sandbox):
            return {}
        from src.server.services.persistence.image_capture import capture_images

        return await capture_images(
            image_paths, session.sandbox, thread_id, project=project
        )

    return capture_artifacts


async def astream_agent_workflow(
    request: ChatRequest,
    thread_id: str,
    run_id: str,
    user_input: str,
    user_id: str,
    route: TurnRoute,
    identity: TurnIdentity,
    is_byok: bool = False,
    config=None,
    dispatched: bool = False,
    from_server: bool = False,
    steerable: bool = True,
    run_metadata: dict | None = None,
    extra_configurable: dict | None = None,
    thread_picks: ThreadPicks | None = None,
    setup_over: asyncio.Event | None = None,
    bot: TurnBot | None = None,
):
    """Async generator that streams the agent's workflow events.

    ``run_id`` is generated at the handler entry in ``threads.py`` and is
    1:1 with ``conversation_response_id``. State (BTM, persistence, Redis
    stream key) is keyed by ``(thread_id, run_id)`` so concurrent turns
    on the same thread share no cross-turn state by construction.

    ``dispatched`` marks the call as an X-Dispatch=background invocation
    whose BTM placeholder was created upstream in ``threads.py``. It, a retry
    and ``steerable=False`` all make a running turn a 409 instead of a
    steer; see ``steer_allowed``. ``run_metadata`` is the caller's own START
    stamp on the run row, which the run's finalize hooks read.
    ``extra_configurable`` joins the graph config's ``configurable``, where
    the turn's tools read it.
    ``from_server`` says the server sent the request (its service token, or an
    automation firing in process), so the trace believes the origin it names.

    ``thread_picks`` holds explicit choices to keep once admitted.
    Automations never pass any. ``route`` comes
    from ``turn_route`` and has no default, so routing decides the workspace
    and the role in one place and no caller runs Home as an analyst by
    leaving one out. ``identity`` is the one the caller's own gates read,
    built here when it passes none.

    ``setup_over`` is set once the run's stream is yielding, which keeps the
    connection alive from there (``SetupKeepaliveResponse``).

    ``bot`` is the route's one read of the bot whose own conversation the
    thread is, which ``config`` was resolved under (``TurnBot``); the build
    and the run take the same one. A caller that passes none has it read
    here, once.
    """
    workspace_id = route.workspace_id
    # The workspace whose computer and folder the turn runs in: Home's
    # stand-in while the machine Home lives on can't be reached, else the
    # thread's own. The thread, its admission and its records stay Home's.
    runs_in = route.runs_in
    start_time = time.time()
    handler = None
    run_handle = None
    computer_wait: ComputerWait | None = None
    token_callback = None
    tool_tracker = None
    agent_graph = None
    turn_context = None
    persistent_since: float | None = None

    # Phase timing — collects wall-clock durations for each hot-path phase.
    # Emits a single structured summary line when the workflow starts.
    _phase_times: dict[str, float] = {}
    _phase_t0 = start_time

    def _mark_phase(name: str) -> None:
        nonlocal _phase_t0
        now = time.time()
        _phase_times[name] = (now - _phase_t0) * 1000  # ms
        _phase_t0 = now

    # Owns the burst lease, admission lock, and open START row until the
    # executor's done-callback is armed (transfer_to_executor below).
    scope = RunScope(user_id=user_id, burst_slot_id=request.burst_slot_id)
    comments: CommentSendScope | None = None
    try:
        if not runtime.agent_config:
            raise HTTPException(
                status_code=503,
                detail="Agent not initialized. Check server startup logs.",
            )
        identity.refuse_other_roles(request)

        # =====================================================================
        # Admission gate
        # =====================================================================
        # Per-thread asyncio.Lock that serializes the
        # ``wait_or_steer → start_run → start_run`` window.
        # Without this, two simultaneous cold POSTs on an idle thread both
        # see "no in-flight task" in ``wait_or_steer`` and both attempt
        # START; the loser now fails on the in_progress slot index instead
        # of admitting, but serializing here routes it to steering.
        manager = LocalRunExecutor.get_instance()
        admission_lock = await manager.get_admission_lock(thread_id)
        await admission_lock.acquire()
        scope.hold_admission(admission_lock)

        # Idempotency probe under the admission lock: a retransmitted
        # request_key resolves to its existing run HERE, before the steering
        # or fork paths below can act on the duplicate (raises
        # DuplicateRequestError → structured duplicate_request SSE).
        await dedup_retransmit_or_raise(
            thread_id, request.request_key, except_job_id=request.steer_job_id
        )

        # File comments go out as this send's message, taken under its key
        # here because admission needs the message; the scope gives them back
        # if the send fails before a run or a steer takes it.
        async with CommentSendScope(
            thread_id=thread_id,
            user_id=user_id,
            owner_id=route.owner_id,
            chief_of_staff=route.role == "chief_of_staff",
            timezone=request.timezone,
            reply_model=request.llm_model,
        ) as comments:
            request, user_input = await comments.take(
                request,
                user_input,
                make_thread=partial(
                    make_thread, request, thread_id, workspace_id, user_id
                ),
            )

            # =====================================================================
            # Early steering routing
            # =====================================================================
            # If a workflow is already running for this thread, route this POST
            # into it as a steer *before* any turn row is written. Detecting steering
            # here keeps ``conversation_queries`` clean — a steering message is
            # neither a run nor a turn (v4 identity model); its content is archived
            # on the owning response's metadata at finalize.
            workspace_manager = WorkspaceManager.get_instance()
            needs_startup = not workspace_manager.has_ready_session(runs_in)
            # When the workspace a running LocalRunExecution for this thread
            # works in was evicted/restarted, it holds a stale sandbox reference;
            # cancel it first so admission/steering routes against live state
            # only (this run isn't registered anywhere yet; its row commits at
            # START, below). Judged where that run works, not where this turn
            # would: a Home turn in the stand-in lives on when Home comes back.
            await manager.cancel_stale_workflow(
                thread_id,
                is_stale=lambda ws: not workspace_manager.has_ready_session(ws),
            )
            from src.server.services.thread_mutation import ThreadMutationRunner

            # A send held behind a thread mutation (a /compact, the hand-off at a
            # model switch) is told why it waits, as a cold start is. Not a
            # dispatch's primer or a steer probe, which read the first frame as
            # their answer.
            held_by = (
                None
                if dispatched or request.steer_only
                else await ThreadMutationRunner.get_instance().holding_verb(thread_id)
            )
            # One sent while its whole computer moves waits for the files to be
            # read, which is most often seconds.
            if not (dispatched or request.steer_only) and await moving_with_computer(runs_in):
                yield _turn_held({"status": "held", "reason": "move"})
                await wait_out_computer_move(runs_in)
                yield _turn_held({"status": "released"})
            picks = thread_picks or ThreadPicks()
            # Who wrote this send, fixed now: the turn it opens and the steer
            # it may become both name them by it.
            written_by = await identity.message_sender(request)
            widget_ctxs = parse_widget_contexts(request.additional_context)
            own_turn_only = needs_own_turn(request)
            # Goes on from the turn that waits for its computer, or edits it.
            past_wait = bool(
                request.resumes_run_id
                or request.retry_of_run_id
                or request.fork_from_turn is not None
                or request.hitl_response
            )
            # Admit a fresh turn, steer the running one, or 409 — see
            # ``wait_or_steer``; who may steer at all is ``steer_allowed``.
            admit = partial(
                wait_or_steer,
                manager,
                thread_id,
                user_input,
                user_id,
                steer_only=request.steer_only,
                platform=request.platform,
                device=request.device,
                request_key=request.request_key,
                workspace_id=workspace_id,
                steer_job_id=request.steer_job_id,
                # A hand-off into a running turn answers the dispatch primer
                # with ``HandOffSteered``: that run's id and the steer's.
                agent=agent_steer_of(request, dispatched=dispatched, run_id=run_id),
                can_steer=steer_allowed(
                    request, dispatched=dispatched, steerable=steerable
                ),
                artifact_comments=request.artifact_comments,
                widget_contexts=serialize_widget_contexts_for_metadata(widget_ctxs),
                shared=identity.shared,
                written_by=written_by,
                checked_computer_id=request.checked_computer_id,
                on_model=(request.llm_model or None) if dispatched else None,
                own_turn=own_turn_fields(request) if request.next_turn or own_turn_only else None,
                own_turn_only=own_turn_only,
                joins_waiting=steerable
                and not dispatched
                and not reads_stop_as_answer(request.platform),
                past_wait=past_wait,
            )
            if held_by is None:
                ready, steering_event = await admit()
            else:
                yield _turn_held({"status": "held", "reason": held_by})
                ready, steering_event = await admit()
                yield _turn_held({"status": "released"})
            # Admitted as a turn or a steer: the user writing starts the
            # thread's agent-message counts again. Off the turn's path, since
            # a missed reset only refuses a message sooner.
            if agent_messages.written_by_user(request):
                _fire_and_forget(
                    agent_messages.note_user_wrote(thread_id), name="agent_messages.user_wrote"
                )
            if not ready:
                # Steered: the running turn, or the turn it becomes, has it.
                # A hand-off naming a model steers only a turn running on
                # it, so the thread keeps that model as a turn it started
                # would.
                if dispatched and steering_event:
                    await picks.after_admission(
                        thread_id, user_id, workspace_id, steered=True
                    )
                await comments.admitted()
                await scope.release_slot()
                # Release admission immediately — no workflow will register
                # under this lock, so holding it would needlessly block any
                # follow-up POST.
                scope.release_admission()
                if steering_event:
                    yield steering_event
                return

            # A turn that settled between the route's check and this
            # admission is part of the history this run starts on, and one
            # that starts from here to START refuses it there.
            persistent_horizon = await thread_model.refuse_late_hosted_persistent(
                # A workspace bot's model is its editors', as the route's check reads it.
                thread_id, config, fall_back=from_server or dispatched or identity.bot_conversation
            )

            # =====================================================================
            # Database Persistence Setup
            # =====================================================================

            if comments.made_thread:
                prior_thread = PriorThread()
            else:
                prior_thread = await ensure_thread(
                    request,
                    thread_id,
                    workspace_id,
                    user_id,
                    initial_query=user_input,
                    row_ensured=comments.row_ensured,
                )
            await identity.begin(thread_id)
            # /retry builds its attempt with no surface: it runs where the
            # attempt it retries did, under the same rules.
            request, inherits_rules = await retried_on_its_surface(request)
            # The attempts this turn may continue, read once for all it carries.
            prior = await carry.prior_attempt(request, thread_id)
            disk_free_mb, disk_known = await read_disk_notice(runs_in)
            # Read once: the prompt states only what ``stated`` keeps, and a
            # shared turn's member context reads the rest.
            own_profile = await identity.own_profile()
            user_profile = identity.stated(own_profile)
            home = await HomeTurnStart.read(
                user_id, route, retry=bool(request.retry_of_run_id)
            )
            fork_start = ForkTurnStart.read(prior_thread.fork, request, prior_thread.title)
            saved_from = await read_saved_from_thread(request, user_id)
            origin_handles = await origin_thread_handles(request, saved_from, user_id)
            turn_context = build_turn_context(
                request,
                prior_thread,
                user_profile=user_profile,
                disk_free_mb=disk_free_mb,
                disk_known=disk_known,
                inherits_rules=inherits_rules,
                sent_at=start_time,
                carried_unwatched=carry.carried_unwatched(request, prior),
                home_away=home.away,
                home_back=home.back,
                saved_from_thread_id=saved_from,
                own_data=not identity.shared,
                origin_handles=origin_handles,
            )

            query_type, fork = _resolve_fork(request=request, thread_id=thread_id)
            is_checkpoint_replay = bool(request.checkpoint_id and not request.messages)

            # Resolve LLM config (pre-resolved by the route handler, fallback for
            # standalone use). Ahead of the metadata below on purpose: that block
            # records the model and the detected slash command, and both are read
            # off this config. Resolved late, the standalone path would stamp a
            # skill the turn then refuses, because activation gates on the
            # resolved registry while the metadata had nothing to gate on. The
            # route already resolves before this generator runs, so this only
            # moves the standalone path onto the ordering production has.
            # One read of the bot for the turn: the scope its config is
            # resolved under is the one it is built and run with. The route's
            # read stands even when the bot was deleted since: the turn runs
            # as the bot it was admitted as, as it would had the delete
            # landed just after START, not as an ordinary agent on a config
            # resolved under the bot's profile.
            if bot is None:
                bot = await TurnBot.read(
                    prior_thread.bot_id, user_id=identity.owner, chat=prior_thread.chat
                )
            if config is None:
                # Under the bot's profile, as the route's resolve
                # (``thread_resolver``): the roster names its parts' sets.
                with bot.scope.bound():
                    config = await resolve_llm_config(
                        runtime.agent_config,
                        user_id,
                        request.llm_model,
                        is_byok,
                        reasoning_effort=getattr(request, "reasoning_effort", None),
                        speed=getattr(request, "speed", None),
                        # A firing resolves here, not in the thread route.
                        use="automation" if (run_metadata or {}).get("automation_id") else "chat",
                        thread_id=thread_id,
                        enabled_subagents=request.subagents_enabled,
                        workspace_id=workspace_id,
                        identity=identity,
                        role=route.role,
                    )

            # Persist query start
            feedback_action = None
            query_content = user_input
            effective_model = config.llm.name if config and config.llm else None
            effective_effort = (
                run_effort(getattr(config, "llm_client", None), effective_model)
                if effective_model
                else None
            )
            # A persistent turn's clock: from this turn's start, or from the
            # start of the turn a restart stopped, which this one carries on.
            if effective_effort == PERSISTENT:
                persistent_mode = LLM.get_model_config().get_persistent_mode(effective_model)
                if persistent_mode:
                    persistent_since = carry.carried_persistent_since(request, prior) or start_time
                    turn_context = with_persistent(
                        turn_context,
                        persistent_mode,
                        datetime.fromtimestamp(
                            persistent_since + PERSISTENT_TURN_S, tz=timezone.utc
                        ),
                    )
            # Off the resolved credential, not off ``is_byok``: that flag answers
            # which ladder to try, and an automation with only an OAuth token
            # passes it false while still paying its own vendor bill.
            own_key = is_own_key_turn(config)
            query_metadata = {
                # The resolved one: a request may name a former Home row.
                "workspace_id": workspace_id,
                **home.query_metadata(),
            }
            if effective_model:
                query_metadata["llm_model"] = effective_model
            query_metadata.update(provenance_metadata(request))

            # Extract attachment and context metadata for display in history
            # (skipped for HITL resumes)
            turn_attachments = TurnAttachments()
            # The history's entries and the files they were built from.
            attachment_history: tuple[list, list] | None = None
            pack_added = pack_context.read(request)
            if request.additional_context and not request.hitl_response:
                # Resolved once, for this user, before anything reads them; a
                # retry resolves the same uploaded ids again.
                turn_attachments = await resolve_turn_attachments(
                    request.additional_context, user_id
                )
                await refuse_too_large(turn_attachments, user_id, runs_in)
                # A retry writes no query row, so a second upload would be
                # stored for nothing.
                if turn_attachments and not request.retry_of_run_id:
                    query_metadata["attachments"] = await build_attachment_metadata(
                        turn_attachments, thread_id
                    )
                    attachment_history = (
                        query_metadata["attachments"],
                        list(turn_attachments.files),
                    )
                if widget_ctxs:
                    query_metadata["widget_contexts"] = (
                        serialize_widget_contexts_for_metadata(widget_ctxs)
                    )
                # The server's own keys win: a reader of the row takes each
                # one as the server wrote it.
                for key, value in pack_added.metadata.items():
                    if key in query_metadata:
                        logger.warning(
                            "Dropped a pack's chat context value for %r: the "
                            "query row already holds that key",
                            key,
                        )
                    else:
                        query_metadata[key] = value
            if not request.hitl_response:
                # A mention's files, found from its post (the report is the
                # server's), as uploaded files the turn places alike; its
                # row shows them from the report, so the query row lists
                # none of them, and none is an upload to stamp sent.
                posted = await mention_rb.turn_files(
                    request.report_source,
                    user_id,
                    prior_thread.bot_id,
                    workspace_id,
                    runs_in,
                    owner_id=identity.owner,
                )
                if posted:
                    await refuse_too_large(posted, user_id, runs_in)
                    turn_attachments = TurnAttachments(
                        turn_attachments.files + posted.files,
                        turn_attachments.missing + posted.missing,
                    )

            # Persist lightweight additional_context + slash command fallback
            # (serialize_context_metadata's slash-command branch already guards
            # on `not request.hitl_response`, so this is safe to call always.)
            if not request.hitl_response:
                serialize_context_metadata(
                    request,
                    query_metadata,
                    user_input,
                    extra_commands=user_skill_commands(config),
                    allowed_skills=turn_skill_names(config, bot.scope),
                )

            if request.artifact_comments:
                query_metadata["artifact_comments"] = (
                    request.artifact_comments.model_dump(mode="json")
                )

            if request.hitl_response:
                prepared = process_hitl_response(request)
                feedback_action = prepared.feedback_action
                query_content = prepared.query_content
                query_metadata.update(prepared.metadata)

            # =====================================================================
            # START txn (v4): query row + in_progress run row + thread projection
            # in one transaction (begin_run owns the attempt-chain derivation).
            # =====================================================================
            # Resolved ONCE and reused by the tracker re-mark below: the raw
            # request field is empty on public follow-ups (HITL resume, user
            # continuation), and stamping the durable row with the inherited gen
            # while re-marking the tracker with None would make a live admitted
            # run read as unadmitted to the fenced-teardown probe.
            # A firing's turn is not started on a process that is draining:
            # its executor hands the firing to the next process instead.
            if (run_metadata or {}).get("automation_execution_id") and restart_drain.draining():
                raise restart_drain.Draining()
            origin_meta = await _resolve_origin_meta(request, thread_id)
            carried = carry.carried_pair(request, prior)
            firing = carry.carried_firing(request, prior)
            unsent = pending_input_stamp(request)
            computer_wait = ComputerWait.begin(
                parks=bool(unsent)
                and not needs_resend(unsent)
                and not reads_stop_as_answer(request.platform)
                and not (
                    firing or (run_metadata or {}).get("automation_execution_id")
                ),
                continues=carry.carried_wait(request, prior),
                latest=prior.latest,
                waited=await waited_already(
                    request,
                    thread_id,
                    prior.latest,
                    retried=prior.retried,
                    handed_off=dispatched,
                ),
                resumes=request.resumes_run_id,
                without_computer=bool(request.without_computer),
            )
            # The group chat call the turn answers: its own, or the one of the
            # turn it continues, whose calls it then takes over. A delivery
            # of another call continues nothing.
            answering, calls_of, teammate = {}, None, None
            if prior_thread.bot_id:
                carried_call = carry.carried_mention(request, prior)
                answering = mention_rb.run_metadata(request.report_source) or carried_call
                if mention_rb.answers(answering) == mention_rb.answers(carried_call):
                    calls_of = carry.carried_run(request, prior)
                if not identity.shared:
                    teammate = await teammate_behind(
                        request, prior, answering, thread_id=thread_id, owner_id=user_id
                    )
            # A resume or a retry names no automation run of its own: it sends for
            # the one the turn it continues sent for.
            if automation_delivery.delivery_of_turn(extra_configurable or {}) is None:
                sends_for = carry.carried_delivery(request, prior)
                if sends_for:
                    extra_configurable = {**(extra_configurable or {}), **sends_for}
            # Before START, which writes an edited or regenerated turn's query
            # row anew, without the origin that tells whether a person typed it.
            replaced_typed = await replaced_turn_typed(identity, request, thread_id)
            if replaced_typed is False:
                # A retry of this attempt reads the row START writes, not the
                # turn it replaced.
                query_metadata[UNTYPED_KEY] = True
            admit_files = (
                partial(
                    _admit_attachments,
                    turn_attachments,
                    run_id=run_id,
                    history=attachment_history,
                )
                if turn_attachments
                else None
            )
            if calls_of:
                admit_files = partial(
                    posts_db.take_over_calls,
                    bot_id=prior_thread.bot_id,
                    from_run=calls_of,
                    run_id=run_id,
                    answering=mention_rb.answers(answering),
                    then=admit_files,
                )
            start_wait = computer_wait.in_start(
                run_id, picks.in_start(thread_id, admit_files)
            )
            run_handle = await begin_run(
                request,
                scope=scope,
                thread_id=thread_id,
                run_id=run_id,
                workspace_id=workspace_id,
                identity=identity,
                is_byok=is_byok,
                query_content=query_content,
                query_type=query_type,
                feedback_action=feedback_action,
                query_metadata=query_metadata,
                fork=fork,
                is_checkpoint_replay=is_checkpoint_replay,
                run_horizon=persistent_horizon,
                extra_run_metadata={
                    **origin_meta,
                    **carried,
                    **surface_stamp(
                        request,
                        prior_thread,
                        inherits_rules=turn_context.inherits_rules,
                    ),
                    **automation_delivery.turn_metadata(extra_configurable),
                    # Recorded once, here, either way: a restart's resume
                    # reads it off the run, to keep one of a watched turn
                    # watched, and a run without it predates the stamp.
                    UNWATCHED_RUN_META: turn_context.unwatched,
                    **run_stamp(config),
                    # Per attempt, since a retry or an automation's turn may
                    # run another model than the turn's query row recorded.
                    **({"llm_model": effective_model} if effective_model else {}),
                    **({"reasoning_effort": effective_effort} if effective_effort else {}),
                    RUN_SPEED_META: config.run_speed,
                    **(
                        {carry.PERSISTENT_SINCE_META: persistent_since}
                        if persistent_since is not None
                        else {}
                    ),
                    **firing,
                    # The bot whose own conversation this is, for the
                    # after-turn work only such a thread has.
                    **({BOT_RUN_META: prior_thread.bot_id} if prior_thread.bot_id else {}),
                    # A turn that answers a call owes the group chat an answer.
                    **answering,
                    **({TEAMMATE_RUN_META: teammate} if teammate else {}),
                    **home.run_metadata(),
                    **computer_wait.run_metadata(),
                    **identity.stamp(run_metadata),
                },
                in_start=home.in_start(
                    user_id,
                    run_id,
                    start_wait if past_wait else behind_no_wait(run_id, start_wait),
                ),
                runs_in=home.moved_off,
            )
            if firing:
                await automation_settlement.take_over_firing(
                    firing["automation_execution_id"], run_id
                )
            await comments.admitted()
        if not is_checkpoint_replay:
            logger.debug(
                f"[AGENT_CHAT] Run started: workspace_id={workspace_id} "
                f"thread_id={thread_id} query_type={query_type} "
                f"turn_index={run_handle.turn_index}"
            )

        if dispatched:
            # Durable receipt (v4 2.4c): the dispatch handler is priming this
            # generator and returns its 200 response only once the START txn
            # above has committed. The marker never reaches the SSE stream.
            yield DISPATCH_STARTED_MARKER

        await picks.after_admission(thread_id, user_id, workspace_id)

        # =====================================================================
        # Token and Tool Tracking
        # =====================================================================

        token_callback, tool_tracker = init_tracking(thread_id)
        # Whatever servers are configured now, so calls left by one the
        # operator since turned off or removed are still charged; one indexed
        # probe when nothing is owed.
        await charge_owed(user_id, thread_id, workspace_id)

        # Runtime credit gate (None when platform gating is inactive): the
        # run's spend meter, lease, and refresher. Admission above is its
        # seed verdict; the stream wrapper below owns its lifetime.
        credit_gate = build_run_credit_gate(
            identity.recorded_as,
            run_id,
            token_callback,
            tool_tracker,
            effective_model,
            is_byok=own_key,
            sender=user_id,
        )

        _mark_phase("db_setup")

        # =====================================================================
        # Session and Graph Setup
        # =====================================================================

        # Propagate fetch model override to tool context
        apply_fetch_override(config)

        _mark_phase("pre_session")

        sandbox_id = None

        # ``workspace_manager`` and ``needs_startup`` were resolved above for
        # the pre-steering stale-cancel hook. Reuse them — recomputing here
        # would race with a concurrent reconnect that could flip the state.
        #
        # The branch below emits an early "Starting workspace..." SSE pair so
        # the frontend can show a spinner instead of a silent wait. This is
        # broader than the old `ws_status == "stopped"` check — it also fires
        # on server-restart cold starts (workspace running in Daytona but no
        # session in memory). The extra "starting/ready" SSE pair is harmless.
        # A cancel during the wait ends it here, on whichever worker the
        # cancel lands, rather than once the provider answers, and so does
        # this process's drain, which leaves the turn to the next process.
        turn_cause_name, turn_client = turn_cause(
            run_handle.origin,
            platform=request.platform,
            delegated=bool(getattr(request, "origin_home_thread_id", None)),
        )
        if (placement := home.frame()) is not None:
            yield placement
        session = None
        async with contextlib.aclosing(
            acquire_session(
                manager,
                workspace_manager,
                thread_id=thread_id,
                run_id=run_id,
                workspace_id=workspace_id,
                runs_in=runs_in,
                user_id=user_id,
                needs_startup=needs_startup,
                skills_signature=config.skills_signature,
                shared=identity.shared,
                wait=computer_wait,
            )
        ) as acquiring:
            while True:
                # Each step under the turn's cause, which the acquire's tasks
                # copy in; no yield may sit inside the block.
                with computer_cause(turn_cause_name, client=turn_client):
                    try:
                        frame = await anext(acquiring)
                    except StopAsyncIteration:
                        break
                if isinstance(frame, str):
                    yield frame
                else:
                    session = frame

        _mark_phase("session")

        if route.role == "chief_of_staff":
            # Home is often the workspace whose turn recreated the sandbox,
            # and its agent reads and edits the other workspaces' folders.
            await workspace_manager.restore_sibling_folders(session, runs_in)

        # Fire-and-forget: update workspace activity (conditional SQL, skip if <60s)
        _fire_and_forget(
            update_workspace_activity(runs_in, use=use_of(turn_cause_name)),
            name=f"update_activity_{runs_in[:8]}",
        )
        # A person's former memos are filed into their Drive wherever it is
        # reached: here for their agent, at the Drive's page for them.
        _fire_and_forget(former_memos.settle(user_id, runtime.store), name="former_memos")

        registry_store = BackgroundRegistryStore.get_instance()
        background_registry = await registry_store.get_or_create_registry(thread_id)

        # Stamp the current turn's run_id on the registry so newly-registered
        # subagents inherit it (spawned_run_id). The collector filters by this
        # to avoid claiming subagents that belong to prior turns.
        background_registry.current_run_id = run_id

        # Build graph with the workspace's session
        # Note: agent.md is injected by the runtime-context baseline middleware
        # on every model call, ensuring it's always the latest content.
        from src.packs import TurnIds
        from src.server.services.thread_agent import AgentInputs
        from src.server.services.wakeups.cancel_notice import ThreadCancelNotices

        # The member's own context, on a shared turn they typed where it may
        # reach them.
        member_context = await member_context_for_turn(
            identity, request, written_by, own_profile,
            thread_id=thread_id, replaced_typed=replaced_typed,
        )
        # What shapes the prompt and the tools, read as a call between turns
        # reads it. Its project is resolved once and used three times: the
        # agent build mounts the workspace's memory off it, the post-turn
        # reconcile materialises that folder's skills, and the run's own task
        # binds it for the path layer.
        inputs = await AgentInputs.read(
            session,
            identity=identity,
            workspace_id=runs_in,
            thread_id=thread_id,
            role=route.role,
            user_profile=user_profile,
            acting_for=workspace_id,
            member_context=member_context,
            fork=prior_thread.fork,
            bot=bot,
            answers=mention_rb.answers(answering),
            call=mention_rb.call_of(answering),
            teammate=teammate,
            ask_every_order=computer_wait.asks_orders,
        )
        from src.server.services.report_back.steer import SteeredReportInbox

        # In its own chat each message has an id the bot may quote it by.
        own_chat = inputs.own_chat(run_handle.turn_index)
        if isinstance(inbox := background_registry.report_inbox, SteeredReportInbox):
            # A call to the bot it is, and a steer's id, which only a bot
            # that answers in messages takes in mid-turn; told every turn.
            inbox.bind_turn(run_id, inputs.bot.group_bot if own_chat else None, own_chat)
        project = inputs.project
        # In a bot's own conversation the server states how that chat is drawn.
        turn_context = with_bot_surface(turn_context, request, inputs.bot)
        if message_ref := await opening_message_ref(
            request,
            own_chat,
            run_id,
            query_content or "",
            [file.name for file in turn_attachments.files],
            again=is_checkpoint_replay or bool(request.retry_of_run_id),
        ):
            turn_context = replace(turn_context, message_ref=message_ref)
        # One relay session per directly bound server, held for the run.
        direct_mcp = inputs.direct_mcp
        # A fork's first message: its scratchpad is seeded before the agent
        # reads it, the fork is titled after it, and its row says so.
        turn_context = await fork_start.begin(
            turn_context,
            sandbox=session.sandbox,
            layout=session.sandbox.workspace(project) if session.sandbox and project else None,
            scratchpad=config.feature_enabled("scratchpad"),
            thread_id=thread_id,
            user_id=user_id,
            message=user_input,
            timezone=request.timezone,
            reply_model=config.llm.name if config.llm else None,
        )

        # The user's other computers this turn's calls run on, which its end
        # backs up beside its own.
        reached_computers: set[str] = set()
        # Under the turn's cause, which its reach to other computers keeps.
        with computer_cause(turn_cause_name, client=turn_client):
            agent_graph = await build_agent_graph_with_session(
                session=session,
                config=config,
                # Optional structural gate: builds the agent without
                # Task/TaskOutput. Task report-back turns don't set it (they
                # need TaskOutput to fetch the result); their re-announce
                # recursion is handled by the outbox's ledger arbitration.
                disable_subagents=bool(request.disable_subagents),
                operation_callback=None,
                # I2: the run's fenced session-bound saver when the WriterGuard
                # is active; the global pooled saver otherwise.
                checkpointer=run_handle.checkpointer,
                background_registry=background_registry,
                # I2 (2.4e): the guard doubles as the task-namespace fence —
                # each background subagent takes exclusive N(thread, task:id) on
                # the run's pinned session before it may write.
                namespace_owner=run_handle.guard,
                **inputs.build_kwargs(
                    turn=TurnIds(
                        user_id=user_id,
                        workspace_id=workspace_id,
                        thread_id=thread_id,
                        run_id=run_id,
                        turn_index=run_handle.turn_index,
                        runs_in=home.moved_off,
                    )
                ),
                turn_context=turn_context,
                # A port, not a value: the switch can flip mid-turn from any
                # worker, so the agent re-reads the row on every call.
                subagent_switch=partial(read_thread_subagents_allowed, thread_id),
                window_coverage=partial(
                    runs_held, thread_id, start=ThreadStart.of(prior_thread.fork)
                ),
                cancel_notices=ThreadCancelNotices(thread_id, turn_context.tool_timezone),
                reached_computers=reached_computers,
                computer_watch=(
                    None
                    if computer_wait.offline
                    else TurnComputerWatch(
                        thread_id=thread_id,
                        run_id=run_id,
                        pauses=not reads_stop_as_answer(request.platform),
                    )
                ),
            )

        _mark_phase("graph_build")

        base_checkpoint_id = await turn_start_checkpoint_id(
            thread_id, request, getattr(agent_graph, "checkpointer", None)
        )
        on_claude_code = is_claude_code_model(effective_model)
        cancelled_calls = []
        if request.hitl_response and not request.checkpoint_id:
            # A Home thread the retired Flash agent ran may be waiting on a
            # step only Flash had, a thread Claude Code paused on one only its
            # graph runs, and a thread another model paused on one Claude
            # Code's graph lacks. A resume has no base: the route refused one
            # whose pause is off the branch, so the newest checkpoint is the
            # pause it answers.
            cancelled_calls = await cancel_tool_calls_it_lacks(
                agent_graph,
                thread_id,
                user_id=user_id,
                by_name=route.role == "chief_of_staff" and not on_claude_code,
                claude_code=on_claude_code,
            )
        elif request.set_aside_card_of:
            # A report-back past a question or approval the user left.
            cancelled_calls = await set_aside_card(
                agent_graph,
                thread_id,
                card_run_id=request.set_aside_card_of,
                run_id=run_id,
                user_id=user_id,
                claude_code=on_claude_code,
            )
        # Read where the turn starts, so an edit or a regenerate is briefed
        # on the history it runs from. The client shows the turn held while
        # one is written, as at a switch.
        handoff_brief = None
        if on_claude_code and (
            owed := await brief_owed_at(agent_graph, thread_id, request.checkpoint_id or base_checkpoint_id)
        ) is not None and (handoff_brief := await brief_kept_at_head(agent_graph, thread_id, owed)) is None:
            yield _turn_held({"status": "held", "reason": "brief"})
            handoff_brief = await brief_for_turn(
                owed, session, inputs, user_id=user_id, route=route, reader=effective_model,
                after=prior.latest,
            )
            yield _turn_held({"status": "released"})

        if session.sandbox:
            sandbox_id = getattr(session.sandbox, "sandbox_id", None)

        messages = normalize_request_messages(request)

        # =====================================================================
        # Skill Context Resolution (body injection happens in SkillsMiddleware)
        # =====================================================================
        # Resolve which skills this turn activates — from additional_context or a
        # leading /<command> in the message (stripped in place). The SKILL.md body
        # is injected by SkillsMiddleware at turn entry, which dedups against bodies
        # already live in the thread so a re-sent skill isn't pasted every turn.
        #
        # Only set on normal turns: HITL resumes and checkpoint replays carry no new
        # user message, so the middleware must not inject (mirrors the prior guard).
        if not request.hitl_response and not is_checkpoint_replay:
            skill_contexts = prepare_skill_contexts(
                messages,
                request,
                extra_commands=user_skill_commands(config),
                allowed_skills=turn_skill_names(
                    config,
                    inputs.scope,
                    mcp_registry=inputs.tool_view.mcp_registry,
                    direct_tools=inputs.direct_mcp.tools,
                ),
            )
            if not request.additional_context:
                await _record_detected_skills(
                    run_id,
                    query_metadata,
                    skill_contexts,
                    # START chained a retry onto the failed attempt's query
                    # row, or refused it; it wrote none.
                    reused_row=bool(request.retry_of_run_id),
                )
        else:
            skill_contexts = None
        skill_dirs = (
            config.skills.local_skill_dirs()
            + ([config.user_skill_dir] if config.user_skill_dir else [])
            if skill_contexts
            else None
        )

        # Multimodal Context Injection
        messages = await attach_request_files(
            messages, turn_attachments, session, effective_model, config, project=project,
            saves=not inputs.scope.saves_nothing,
        )
        if (
            prior_thread.bot_id
            and isinstance(request.report_source, MentionReport)
            and not inputs.scope.saves_nothing
        ):
            await bot_copies.record_copied(turn_attachments, prior_thread.bot_id, runs_in)

        # Build input state or resume command
        if request.hitl_response:
            # Structured HITL resume payload.
            # Pydantic validates this into HITLResponse models, but LangChain's
            # HumanInTheLoopMiddleware expects plain dicts (subscriptable).
            resume_payload = serialize_hitl_response_map(
                request.hitl_response, escape=escape_unrecorded if identity.shared else None
            )
            input_state = Command(
                resume=resume_payload,
                # None for a resume that was not credit-paused, which is what
                # ``update`` defaults to anyway.
                update=await build_credit_resume_update(thread_id, run_id),
            )
            logger.info(
                f"[AGENT_RESUME] thread_id={thread_id} "
                f"hitl_response keys={list(request.hitl_response.keys())}"
            )
        elif is_checkpoint_replay:
            # Checkpoint replay/regenerate: no new messages, resume from checkpoint_id.
            # LangGraph will re-execute from the specified checkpoint state.
            input_state = None
            logger.info(
                f"[AGENT_REPLAY] thread_id={thread_id} "
                f"checkpoint_id={request.checkpoint_id} (regenerate/retry)"
            )
        else:
            input_state = {
                "messages": messages,
                "current_agent": "main",  # For FileOperationMiddleware SSE events
            }
            # Skill tools auto-load via SkillsMiddleware (sets loaded_skills in state).
        # A step another model's graph left is one Claude Code's cannot carry
        # on: the turn opens afresh on the history there, on the brief, as a
        # regenerate of a turn's start does, keeping a resume's update.
        if on_claude_code and not isinstance(input_state, dict) and await opens_afresh(
            agent_graph, thread_id, request.checkpoint_id
        ):
            resumed = input_state.update if isinstance(input_state, Command) else None
            input_state = {"messages": [], **(resumed or {})}

        # =====================================================================
        # Inline Context Injection (directive + widget + the packs')
        # =====================================================================
        # Each appends a <system-reminder> to the last user message, in order.
        # Widget image bytes ride MultimodalContext(type='image') above. The
        # target is None on HITL-resume / checkpoint-replay (input_state is a
        # Command / None there), so injection is skipped on those turns.
        directives = parse_directive_contexts(request.additional_context)
        inline_target = (
            input_state["messages"]
            if isinstance(input_state, dict) and input_state.get("messages")
            else None
        )
        inject_inline_reminders(
            inline_target,
            [
                build_directive_reminder(directives),
                build_widget_context_reminder(widget_ctxs),
                *pack_added.reminders,
            ],
        )

        if inline_target is not None and written_by is not None:
            written_by.stamp(inline_target)
        if inline_target is not None:
            stamp_send(inline_target, request.artifact_comments)

        # =====================================================================
        # Save user request to system thread directory (non-critical)
        # =====================================================================
        # Not in a shared workspace, where the folder is everyone's disk and
        # nothing reads the copy.
        if not request.hitl_response and session.sandbox and project and not identity.shared:
            short_id = thread_id[:8]
            try:
                # The project is passed explicitly: this runs on the request
                # task, before ``run_with_project`` binds the turn's, so there
                # is no bound project for the sandbox to resolve against.
                request_path = (
                    f"{session.sandbox.workspace(project).thread_dir(short_id)}"
                    "/request.md"
                )
                _fire_and_forget(
                    session.sandbox.awrite_file_text(request_path, user_input),
                    name=f"write_request_{short_id}",
                )
            except Exception:
                pass  # normalize_path is sync, can still throw

        # =====================================================================
        # LangSmith Tracing Configuration
        # =====================================================================

        graph_config = build_graph_config(
            thread_id=thread_id,
            user_id=user_id,
            workspace_id=workspace_id,
            timezone_str=turn_context.tool_timezone,
            token_callback=token_callback,
            request=request,
            effective_model=effective_model,
            skill_contexts=skill_contexts,
            skill_dirs=skill_dirs,
            run_id=run_id,
            turn_index=run_handle.turn_index,
            surface=turn_surface(request, prior_thread),
            extra_configurable=extra_configurable,
            base_checkpoint_id=base_checkpoint_id,
            from_server=from_server,
            job_env=pack_added.job_env,
            turn_origin=turn_context.origin,
        )
        # Propagate run_id to LangGraph via the top-level config key; it
        # lands on ExecutionInfo.run_id and CheckpointMetadata.run_id so
        # LangSmith / checkpoint inspection can correlate by this UUID.
        graph_config["run_id"] = run_id
        if handoff_brief is not None:
            graph_config["configurable"][BRIEF_CONFIG_KEY] = handoff_brief
        if inputs.bot is not None and inputs.bot.hands_to:
            # Where a hand-off naming no workspace goes (``delegate_to_analyst``).
            graph_config["configurable"][BOT_HANDS_TO_CONFIG_KEY] = inputs.bot.hands_to
        if teammate:
            # A teammate's call, and what it set off, runs as the owner, with none of their say.
            graph_config["configurable"][TEAMMATE_CALL_CONFIG_KEY] = teammate
        steer_input_id = await open_with_steers_ahead(
            thread_id, run_id, request, input_state, own_chat
        )
        if steer_input_id:
            graph_config["configurable"]["steer_input_message_id"] = steer_input_id

        # A persistent turn runs to its own deadline rather than the global
        # cap, with nobody watching by design, so its time limit, the reaper
        # and its burst slot all wait that long.
        persistent_run_s = (
            max(60, int(persistent_since + PERSISTENT_TURN_S - time.time()))
            if persistent_since is not None
            else None
        )
        handler = RunSSEProducer(
            thread_id=thread_id,
            run_id=run_id,
            workflow_timeout=persistent_run_s,
            token_callback=token_callback,
            tool_tracker=tool_tracker,
            agent_config=config,
            turn_index=run_handle.turn_index,
            announced={
                **announced(query_metadata),
                # The sender's own name: a workspace bot's prompt states none.
                **identity.announced(own_profile),
                **_announced_model(effective_model, effective_effort),
                # What `la` shows the thread by in the hints it prints.
                **({"handle": prior_thread.handle} if prior_thread.handle else {}),
            },
            # A turn the server posted in a messages bot's conversation is
            # news only if it posts or takes in the person's message, which
            # the producer records and the finalize checks.
            shown_only_if_posted=inputs.bot is not None
            and inputs.bot.shows_only_posts(query_type, request.platform),
        )

        # =====================================================================
        # Background Execution with Completion Callback
        # =====================================================================

        # ``manager`` was acquired at the top of this handler for the early
        # steering-routing check; reuse it here. ``cancel_stale_workflow``
        # already ran there so steering routed against live state.

        # Runs inside _finalize_run, before the terminal txn that records
        # what it captured.
        capture_artifacts = _artifact_hook(
            session, thread_id=thread_id, project=project
        )

        # Post-finalize side effects only (v4): the durable terminal write —
        # response row, usage, projection — already happened in BTM's
        # _finalize_run before this callback fires. A failure here is logged
        # by the caller and never changes the run's outcome.
        async def on_background_workflow_complete(task_info):
            # Report-back moved to the hook outbox (1.7): finalize
            # enqueues a durable report_back job, so a crash right here can
            # no longer drop the dispatch. This callback keeps only
            # best-effort sandbox housekeeping.

            # Post-completion sandbox housekeeping. Reconcile BEFORE the
            # backup — the reconcile mutates the skills ledger and dirs, and
            # the file backup should capture the converged state.
            ws_manager = WorkspaceManager.get_instance()
            # What the Chief of Staff wrote on another computer has no turn of
            # that computer's own to sweep it, so the mirror is owed until one
            # succeeds, as a command's end there owes it.
            for computer_id in sorted(reached_computers):
                await mirror_computer(computer_id)
            if computer_wait.offline:
                # The turn never reached its own, so nothing there moved.
                return
            if session and session.sandbox:
                # The run is terminal, so a settle may move the folder now: the
                # pass reads it under the folder hold, not from the turn start.
                await ws_manager.reconcile_skills_if_running(
                    runs_in, route.owner_id, source="post_turn"
                )
            try:
                # Any project on the machine may have changed, not only this
                # one: the sweep finds which, and mirrors those.
                await ws_manager.backup_changed_projects(
                    runs_in, session=session
                )
            except Exception as e:
                logger.warning(
                    f"[AGENT_COMPLETE] file backup failed for {thread_id}: {e}"
                )
            # A turn is what fills the shared disk, so its end is when the
            # reading the warning and the next turn's context rely on moves.
            if session and session.computer_id:
                await ws_manager.refresh_computer_disk(
                    session.computer_id,
                    min_age_s=TURN_MEASURE_MIN_INTERVAL_SECONDS,
                )

        # Start workflow in background with event buffering
        await manager.start_run(
            thread_id=thread_id,
            run_id=run_id,
            # The project and the turn's agent parts are bound outermost, in
            # the run's own task: a graph node runs in a task created from the
            # caller's context, so a ContextVar set inside the graph would not
            # reach the next node.
            workflow_generator=inputs.scoped(run_with_project(
                project,
                run_with_credit_gate(
                    credit_gate,
                    # A Mac the turn runs on stays out of idle sleep until the
                    # turn ends, between its calls as well as in them.
                    held_awake(
                        lambda: getattr(getattr(session, "sandbox", None), "runtime", None),
                        # Relay sessions for direct tools open and close with the
                        # run, in the run's task, not with this request's generator.
                        direct_mcp.drive(
                            handler.stream_workflow(
                                graph=agent_graph,
                                input_state=input_state,
                                config=graph_config,
                                settled_results=cancelled_calls,
                            )
                        ),
                    ),
                ),
            )),
            metadata={
                "workspace_id": workspace_id,
                "runs_in": runs_in,
                "user_id": user_id,
                "recorded_as": identity.recorded_as,
                "sandbox_id": sandbox_id,
                "sandbox": session.sandbox if session else None,
                # Its session is its own and never in the cache, whose lack
                # of one reads as a computer gone from under the run.
                "own_session": computer_wait.offline,
                "started_at": datetime.now().isoformat(),
                "start_time": start_time,
                "is_byok": is_byok,
                "burst_slot_id": request.burst_slot_id,
                **(
                    {ABANDON_AFTER_META: persistent_run_s}
                    if persistent_run_s is not None
                    else {}
                ),
                "locale": request.locale,
                "timezone": turn_context.tool_timezone,
                "handler": handler,
                "token_callback": token_callback,
                "run_handle": run_handle,
                "artifact_hook": capture_artifacts,
            },
            completion_callback=on_background_workflow_complete,
            graph=agent_graph,
            # Manager owns burst slot release from registration on
            on_registered=scope.transfer_to_executor,
        )
        if persistent_run_s is not None:
            await outlast_burst_slot(user_id, request.burst_slot_id, run_s=persistent_run_s)
        # Admission complete — release the lock so concurrent POSTs can
        # see the new RUNNING LocalRunExecution via ``wait_or_steer`` and route
        # to steering instead of contending here.
        scope.release_admission()

        _mark_phase("workflow_start")
        total_ms = (time.time() - start_time) * 1000
        phases = " ".join(f"{k}={v:.0f}ms" for k, v in _phase_times.items())
        llm_def = config.llm_definition
        model_tag = (
            f"{llm_def.provider}/{llm_def.model_id}"
            if llm_def
            else config.llm.name
            if config.llm
            else "unknown"
        )
        logger.info(
            f"[AGENT_TIMING] thread_id={thread_id} model={model_tag} total={total_ms:.0f}ms ({phases})"
        )

        # Attach phase timings as attributes on the active chat.turn span so
        # traces show the same breakdown the log line does, and emit one
        # histogram sample per phase so dashboards can render the breakdown.
        from opentelemetry import trace as _otel_trace

        _span = _otel_trace.get_current_span()
        if _span is not None and _span.is_recording():
            for _k, _v in _phase_times.items():
                _span.set_attribute(f"chat.turn.phase.{_k}_ms", _v)
            _span.set_attribute("chat.turn.total_ms", total_ms)
        # ``mode`` keeps tracing's turn label: a reader outside this process
        # matches it by exact value.
        for _k, _v in _phase_times.items():
            safe_record(chat_turn_phase_duration_ms, _v, {"phase": _k, "mode": "ptc"})

        # Stream-backed first-connect: read from workflow:stream:{tid}:{rid}
        # via XREAD BLOCK. The workflow runs as a fully detached background
        # task — disconnect cannot reach it.
        async for event in stream_from_log(thread_id, run_id, last_event_id=None):
            if setup_over is not None:
                setup_over.set()
            yield event

    except (StoppedAwaitingComputer, ParkedForComputer):
        status = await close_without_computer(
            scope, comments, manager, thread_id, run_id,
            wait=computer_wait, request=request,
        )
        if status:
            async for event in stream_from_log(thread_id, run_id, last_event_id=None):
                if setup_over is not None:
                    setup_over.set()
                yield event

    except (asyncio.CancelledError, GeneratorExit):
        if scope.slot_owned:
            logger.warning(
                f"[AGENT_CHAT] Generator cancelled before workflow started: "
                f"thread_id={thread_id} workspace_id={workspace_id}"
            )
            if computer_wait is not None and computer_wait.parked:
                # Its reader left while it waited for a machine that is
                # away: the message still goes once the machine is back.
                await close_without_computer(
                    scope, comments, manager, thread_id, run_id,
                    wait=computer_wait, request=request,
                )
            else:
                await scope.fail_open("client disconnected during setup")
                if comments is not None:
                    await comments.run_never_began()
        else:
            logger.warning(
                f"[AGENT_CHAT] Generator cancelled (client disconnect?): "
                f"thread_id={thread_id} workspace_id={workspace_id}"
            )
        raise

    except Exception as e:
        # Pre-START on the dispatched path: the primer at the HTTP boundary
        # is still driving this generator, so admission/dedup failures must
        # surface raw as HTTP errors — never SSE frames into a stream whose
        # run was never dispatched (nothing durable exists yet).
        if dispatched and run_handle is None:
            raise
        # A firing refused for a drain never started: its executor hands it on.
        if isinstance(e, restart_drain.Draining):
            raise
        # A resend carries these comments again under a key of its own, so they
        # wait again before the frame asking for it goes out.
        if (
            comments is not None
            and scope.owned_run_handle is not None
            and needs_resend(pending_input_stamp(request))
        ):
            await comments.run_never_began()
        # =====================================================================
        # Error Recovery with Retry Logic
        # =====================================================================
        # The scope encodes ownership: its owned_run_handle is non-None only
        # while this generator still owns the run (pre-handoff). After
        # start_run, BTM's _finalize_run owns the terminal write and a
        # finalize here would race it.
        async for event in handle_workflow_error(
            e,
            thread_id=thread_id,
            user_id=user_id,
            workspace_id=workspace_id,
            handler=handler,
            token_callback=token_callback,
            scope=scope,
            start_time=start_time,
            request=request,
            is_byok=is_byok,
            turn_context=turn_context,
        ):
            yield event

        raise

    finally:
        # Backstop for any error path that bypassed the normal release
        # (e.g., exception before start_run); idempotent on the scope.
        scope.release_admission()


def _announced_model(name: str | None, effort: str | None = None) -> dict[str, str]:
    """The model a run starts on, named on its stream's first frame
    (its catalog name, and the name a reader is shown), so a client can say
    which model answered, and the reasoning level its client sends
    (``none`` is off), left out for a model with no levels."""
    if not name:
        return {}
    from src.llms.llm import LLM

    entry = LLM.get_model_config().get_model_config(name) or {}
    named = {"model": name, "model_name": entry.get("display_name") or name}
    return {**named, "reasoning_effort": effort} if effort else named
