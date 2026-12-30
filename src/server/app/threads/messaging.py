"""Thread messaging: send/stream SSE, reconnect/replay, control, retry, mux."""

import json
from dataclasses import dataclass
from typing import Annotated, Literal, Optional
from uuid import UUID, uuid4

import asyncio

from fastapi import Depends, Header, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse

from harness.config.agent import RunModel
from src.config.settings import get_sse_keepalive_interval
from src.server.services.llm.subagents import run_effort
from src.server.utils.api import (
    CurrentUserId,
    database_unavailable,
    is_server_request,
    service_token_matches,
)
from src.server.models.chat import ChatRequest, MentionReport
from src.server.models.workflow import RetryRequest
from src.server.database.conversation import (
    get_thread_auth_meta,
    get_thread_by_id,
    get_thread_owner_id,
    lookup_thread_by_external_id,
    get_replay_thread_data,
)
from src.server.contracts.group_chat import refuse_chat_conversation
from src.server.contracts.group_chat import refuse_turn as refuse_group_chat_turn
from src.server.contracts.run_times import run_completed_at
from src.server.contracts.status import to_public
from src.server.contracts.turn_kinds import ANNOUNCED_KEYS
from src.server.database.pool import DATABASE_UNAVAILABLE
from src.server.contracts.handoff_keys import ORIGIN_THREAD_META, report_back_meta
from src.server.services.prompt_suggestion import store as prompt_suggestion_store
from src.server.services.shared_workspaces.access import ThreadWatch, thread_access, turn_access
from src.server.services.shared_workspaces.turn import TurnIdentity
from src.server.services.shared_workspaces.viewer import name_steer_senders
from src.server.database.shared_workspaces import is_holder
from src.server.services.shared_workspaces.turns import (
    refuse_crossing_workspaces,
    refuse_others_retry,
    refuse_others_turns,
    stop_target,
)
from src.server.dependencies import cli_approval
from src.server.dependencies.principal import (
    Principal,
    ReadUserId,
    RunPrincipal,
    RunUserId,
    stamp_origin,
)
from src.server.services.platform_client import quota_service_unavailable
from src.server.dependencies.usage_limits import ChatAuthResult, ChatLimit, ChatLimiter

from src.observability import (
    observe_background_chat_turn,
    observe_chat_stream,
    metrics_enabled,
    observe_replay_build,
    safe_add,
    sse_reconnects,
)

from src.server.utils.replay_response import replay_response

# The process handles the lifespan sets at startup
from src.server import runtime
from src.utils.refusals import refused

from ._deps import (
    SSE_HEADERS,
    _get_service_token,
    _get_service_rollover_token,
    _track_task,
    logger,
    router,
)


def _automation_configurable(request: ChatRequest) -> Optional[dict]:
    """The automation runs a report-back turn sends for, as its config carries
    them; None when the request names none. Only an internal request keeps the
    fields."""
    from src.server.services import automation_delivery

    run = automation_delivery.read_stamp(request.automation_delivery)
    if run is None:
        return None
    earlier = automation_delivery.read_stamps(request.automation_earlier_runs)
    return automation_delivery.turn_configurable(run, earlier)


async def _assert_stream_transport_ready() -> None:
    """503 before any durable row when the Redis event transport is down (I6).

    Every chat consumer — first connect included — tails the Redis stream
    (``stream_from_log``), so a deployment without Redis event storage can
    never deliver a live turn: refuse admission outright instead of
    committing a 200 to a stream nothing will ever write. When Redis IS
    configured, a PING failure here means the run's very first buffered
    event would finalize it failed(transport_lost); refusing admission is
    strictly cheaper.
    """
    from src.server.services.runs.executor import LocalRunExecutor
    from src.utils.cache.redis_cache import get_cache_client

    manager = LocalRunExecutor.get_instance()
    if not (manager.enable_storage and manager.event_storage_backend == "redis"):
        raise HTTPException(
            status_code=503,
            detail={
                "code": "transport_unavailable",
                "message": (
                    "This deployment is configured without the Redis "
                    "event-stream transport; live chat streaming is "
                    "unavailable."
                ),
            },
        )
    try:
        cache = get_cache_client()
        if cache.enabled and cache.client and await cache.client.ping():
            return
    except Exception:
        pass
    raise HTTPException(
        status_code=503,
        detail={
            "code": "transport_unavailable",
            "message": (
                "The event-stream transport is temporarily unreachable; "
                "retry shortly."
            ),
        },
        headers={"Retry-After": "3"},
    )


async def _consume_background_gen(
    gen,
    label: str,
    thread_id: str,
    run_id: str,
) -> bool:
    """Drain an async generator in the background, cleaning up Redis on failure."""
    _ok = True
    _error_text: str | None = None
    try:
        async for _ in gen:
            pass
    except Exception as exc:
        _ok = False
        _error_text = f"{type(exc).__name__}: {exc}"
        logger.error(
            f"[{label}] Background workflow failed: thread_id={thread_id} run_id={run_id}",
            exc_info=True,
        )
    finally:
        # Ownership check: if BTM still drives this exact run's workflow
        # task, this generator was only a dead tail (e.g. the stream
        # consumer failed after handoff). The executor owns the ledger row
        # and all terminal transport — finalizing here would terminalize a
        # row whose graph is still checkpointing, and BTM would later lose
        # its own CAS.
        _btm_live = False
        try:
            from src.server.services.runs.executor import (
                LocalRunExecutor,
            )

            _btm_live = await LocalRunExecutor.get_instance().is_run_live(
                thread_id, run_id
            )
        except Exception:
            pass
        if not _ok and _btm_live:
            logger.warning(
                f"[{label}] stream consumer died but the run's executor is "
                f"still live: thread_id={thread_id} run_id={run_id}; leaving "
                f"the run to its owner"
            )

        # When the generator raised before reaching start_run, the
        # frontend already received {status: dispatched, run_id} and
        # navigated to workflow:stream:{tid}:{rid} — but no events will
        # ever land. The coordinator is the last-resort owner (I6): it
        # settles a still-in_progress row and writes the terminal frames a
        # reconnected client needs; it never raises.
        if not _ok and not _btm_live:
            # This generator was already primed past START (2.4c) — the run
            # row exists, so the coordinator's reconcile (here, or the real
            # owner's finalize) enqueues the durable watch_clear on the
            # report-back ordering chain, which owns any pair teardown. No direct
            # report-back clear here: it would run OFF-CHAIN against a live
            # admission (round-19 P1).
            from src.server.services.runs.coordinator import RunCoordinator

            await RunCoordinator.get_instance().reconcile_orphaned_dispatch(
                thread_id, run_id, error_text=_error_text, label=label
            )

    return _ok


# =============================================================================
# THREAD MESSAGES (SSE streams)
# =============================================================================


@dataclass(frozen=True)
class AdmittedTurn:
    """A turn's body as its caller may send it, with the admission it holds.

    Built in one order: the caller's scope and path checks, the body cleared
    of the server-only fields, what the body itself asks, the user's OK for a
    computer's turn on another computer, the origin the server states, and
    last the admission, so a refused or declined body never holds a burst
    slot or leaves a run.
    """

    thread_id: str
    body: ChatRequest
    auth: ChatAuthResult


async def _admit(
    principal: Principal,
    raw_request: Request,
    body: ChatRequest,
    thread_id: str | None,
    limit: ChatLimit,
    *,
    from_path: bool = False,
) -> AdmittedTurn:
    body = _client_body(body, raw_request, user_id=principal.user_id)
    checked = await cli_approval.admit_turn(
        raw_request, principal, body, thread_id, from_path=from_path
    )
    if checked is not None:
        body = body.model_copy(update={"checked_computer_id": checked})
    body = stamp_origin(principal, raw_request, body)
    return AdmittedTurn(
        thread_id=thread_id or str(uuid4()),
        body=body,
        auth=await limit(principal.user_id),
    )


async def _admit_new_thread(
    request: ChatRequest, raw_request: Request, principal: RunPrincipal, limit: ChatLimiter
) -> AdmittedTurn:
    """A new thread's first turn; an external id + platform already known
    resolves to that thread."""
    thread_id = None
    # Cleared before the lookup too: only a channel gateway names an external id.
    request = _client_body(request, raw_request, user_id=principal.user_id)
    if request.external_thread_id and request.platform:
        thread_id = await lookup_thread_by_external_id(
            request.platform, request.external_thread_id, principal.user_id
        )
        if thread_id:
            logger.info(
                f"[CHAT] Resolved external_thread_id={request.external_thread_id} "
                f"platform={request.platform} -> thread_id={thread_id}"
            )
    return await _admit(principal, raw_request, request, thread_id, limit)


async def _admit_thread_turn(
    thread_id: str,
    request: ChatRequest,
    raw_request: Request,
    principal: RunPrincipal,
    limit: ChatLimiter,
) -> AdmittedTurn:
    return await _admit(principal, raw_request, request, thread_id, limit, from_path=True)


@router.post("/messages")
async def send_new_thread_message(
    turn: Annotated[AdmittedTurn, Depends(_admit_new_thread)], raw_request: Request
):
    """
    Create a new thread and send the first message. Returns an SSE stream.

    The server creates a new thread_id and returns it in SSE events.
    If external_thread_id + platform are provided, resolves to an existing thread first.
    """
    return await _handle_send_message(turn.body, turn.auth, turn.thread_id, raw_request)


@router.post("/{thread_id}/messages")
async def send_thread_message(
    turn: Annotated[AdmittedTurn, Depends(_admit_thread_turn)], raw_request: Request
):
    """
    Send a message to an existing thread. Returns an SSE stream.
    """
    return await _handle_send_message(turn.body, turn.auth, turn.thread_id, raw_request)


# Fields only the server's own requests set. A user's copy would post a system
# message, label their message as a report-back or a wakeup (whose turn may end
# without a reply) or as file comments it does not carry, forge a report-back
# watch's cleanup, or settle a parked steer as its own turn; ``surface_rules``
# is a channel gateway's, whose text rides the operator role on providers with
# a native channel. ``set_aside_card_of`` sets aside a card the user has not
# answered, which only a report-back's turn decides. ``external_thread_id`` is
# a channel gateway's too: a ``(platform, external_id)`` pair is unique across
# every user, so only a channel gateway stamps it.
_SERVER_ONLY_FIELDS = (
    "query_type",
    "set_aside_card_of",
    *ANNOUNCED_KEYS,
    # Either name a client sends fills this one field
    # (``ChatRequest.report_back_analyst_thread_id``), so clearing it here
    # clears both.
    "report_back_analyst_thread_id",
    ORIGIN_THREAD_META,
    "origin_dispatch_gen",
    "automation_delivery",
    "automation_earlier_runs",
    "disable_subagents",
    "surface_rules",
    "external_thread_id",
    "steer_job_id",
    "about_tasks",
    "artifact_comments",
    "checked_computer_id",
    "without_computer",
    "resumes_run_id",
    "waited_s",
)


def _client_body(
    request: ChatRequest, raw_request: Request, *, user_id: str | None = None
) -> ChatRequest:
    """``request`` with the server-only fields cleared, unless the server sent it.

    Cleared as the body enters, before the route settles anything: a
    regenerate of a turn that never started takes the type the turn's row
    stored, a report-back's ``system``, which a strip after it would clear.
    """
    if is_server_request(raw_request):
        return request
    cleared = {name: None for name in _SERVER_ONLY_FIELDS if getattr(request, name)}
    if cleared:
        route = getattr((getattr(raw_request, "scope", None) or {}).get("route"), "path", "?")
        refused(
            logger,
            "chat.server_only_fields",
            "chat request from user %s on %s: dropped %s, which only the server's "
            "own requests (X-Service-Token) may set",
            user_id,
            route,
            ", ".join(sorted(cleared)),
            key=(user_id, route),
        )
    return request.model_copy(update=cleared) if cleared else request


# What /retry's validation answers when the thread's latest attempt is not the
# failed run it names: also what a retransmit's own first copy looks like.
_RETRY_VALIDATION_CODES = frozenset({"stale_retry", "running", "not_retryable"})


async def _reject_duplicate_request(
    thread_id: str,
    request_key: str,
    user_id: str,
    *,
    except_job_id: str | None = None,
) -> None:
    """409 if this request_key already reached a run, as its own turn or as
    a steer into another: a retransmit.

    Route-level twin of the in-generator ``dedup_retransmit_or_raise``:
    classifying here answers with a clean HTTP 409 before a thread is
    minted, a fork truncates the rows holding the key, or a steering path
    consumes the duplicate. Discloses the existing run's identity only to
    the owning user. ``except_job_id`` is the parked steer a server-posted
    turn carries, which is that turn's own message, not a copy of it.
    """
    from src.server.services.runs.admission import run_named_by_key
    from src.server.services.runs.pending_input import can_retry

    keyed = await run_named_by_key(
        thread_id, request_key, except_job_id=except_job_id
    )
    if keyed is None:
        return
    existing = keyed.run
    existing_thread = str(existing["conversation_thread_id"])
    owner_id = await get_thread_owner_id(existing_thread)
    detail: dict = {
        "code": "duplicate_request",
        "message": (
            "This request was already accepted; reconnect to the existing "
            "run instead of resending."
        ),
    }
    # Fail closed: an unresolvable owner (thread deleted mid-probe) gets the
    # bare conflict, never another user's run identity. In a shared
    # workspace the run is disclosed to the member who sent it.
    if owner_id is not None and (
        owner_id == user_id
        or (is_holder(owner_id) and existing.get("user_id") == user_id)
    ):
        detail.update(
            thread_id=existing_thread,
            run_id=str(existing["conversation_response_id"]),
            run_status=existing["status"],
            turn_index=existing.get("turn_index"),
            retryable=can_retry(existing),
        )
        # A steer's run is another message's turn, not one to retry or adopt.
        if keyed.steered:
            detail["steered"] = True
    raise HTTPException(status_code=409, detail=detail)


async def _settle_against_branch(
    thread_id: str, request: ChatRequest, user_id: str
) -> ChatRequest:
    """A fork or HITL answer checked against the thread's branch.

    A retransmit whose first copy started after the duplicate probe finds
    that copy's run there and reads it as a change its view never saw. Its
    key names the run, so it gets the duplicate answer, not a refusal.
    """
    from src.server.handlers.checkpoint_handler import (
        settle_fork_request,
        settle_resume_request,
    )
    from src.server.services.history.branch import read_borrowing

    try:
        # Checked on its own: a request naming no checkpoint skips the
        # settle below, and a borrowed turn has no rows here to rewrite.
        # Before the settle, whose branch lists only the fork's own turns: a
        # borrowed turn's number can ride the snapshot's own checkpoint,
        # which forks a real turn.
        if request.fork_from_turn is not None:
            borrow = await read_borrowing(thread_id)
            if borrow is not None:
                borrow.require_own(request.fork_from_turn)
        if request.fork_from_turn is not None and request.checkpoint_id:
            return await settle_fork_request(thread_id, request)
        if request.hitl_response:
            return await settle_resume_request(thread_id, request)
        return request
    except HTTPException as refused:
        if refused.status_code == 409 and request.request_key:
            await _reject_duplicate_request(
                thread_id,
                request.request_key,
                user_id,
                except_job_id=request.steer_job_id,
            )
        raise


async def _handle_send_message(
    request: ChatRequest, auth: ChatAuthResult, thread_id: str,
    raw_request: Request | None = None,
    *,
    retry_of_run_id: str | None = None,
):
    """Shared logic for both POST /threads/messages and POST /threads/{id}/messages.

    Those routes pass an :class:`AdmittedTurn`'s body, already cleared of the
    server-only fields and held to what the caller may ask; /retry builds its
    request from the stored rows.

    ``retry_of_run_id`` is retry provenance and route-internal: only the
    /retry route passes it. Whatever the public body carried is overwritten
    — a forged value could chain a new attempt onto an arbitrary failed run.
    """
    from src.server.handlers.chat import astream_agent_workflow
    from src.server.handlers.chat.image_intake import inline_image_urls
    from src.server.handlers.chat.error_handling import end_after_failure_frame
    from src.server.handlers.chat.setup_keepalive import SetupKeepaliveResponse
    from src.server.services.turn_runtime import (
        named_workspace_id,
        requested_workspace,
        turn_route,
    )

    # Canonical run_id generation site. Each POST gets a fresh UUID that
    # flows through every downstream key: BTM ``(tid, rid)``, persistence
    # service, ``workflow:stream:{tid}:{rid}``, LangGraph ``config["run_id"]``
    # → ``CheckpointMetadata.run_id``, and the SSE ``metadata`` event the
    # frontend sees as the first event of the stream. 1:1 with
    # ``conversation_response_id``.
    run_id = str(uuid4())

    user_id = auth.user_id
    is_byok = auth.is_byok
    workspace_id = request.workspace_id

    from src.server.services.runs.admission import RunScope

    # HTTP-window owner of the burst lease: every pre-generator failure and
    # dispatch-priming exit that doesn't hand the run to an executor releases
    # through this scope (idempotent). The generator carries its own scope
    # for the window it owns — same layering as before, one vocabulary.
    scope = RunScope(user_id=user_id, burst_slot_id=auth.burst_slot_id)

    try:
        # Retry provenance: force the route-supplied value over anything in
        # the public body (see docstring).
        if request.retry_of_run_id != retry_of_run_id:
            request = request.model_copy(update={"retry_of_run_id": retry_of_run_id})

        # Burst slot: server-stamped from the admission dependency; never
        # trust a client-sent value (see ChatRequest.burst_slot_id).
        if request.burst_slot_id != auth.burst_slot_id:
            request = request.model_copy(
                update={"burst_slot_id": auth.burst_slot_id}
            )

        # Idempotency: a request_key that already produced a run is a
        # retransmit — classify it before any durable work happens for
        # this copy (thread creation, fork truncation, steering).
        if request.request_key:
            await _reject_duplicate_request(
                thread_id,
                request.request_key,
                user_id,
                except_job_id=request.steer_job_id,
            )

        # 403 guard: require BYOK, OAuth, or platform access (tier >= 0).
        # All flags are pre-checked by chat_limit_for — no DB calls here.
        # A tier nobody could read is an outage, not a missing provider: telling
        # a paying user to set one up sends them to the setup wizard for it.
        from src.config.settings import HOST_MODE
        needs_plan = HOST_MODE == "platform" and not auth.is_byok and not auth.has_oauth
        if needs_plan and auth.access_tier is None:
            raise quota_service_unavailable()
        if needs_plan and auth.access_tier < 0:
            # A flagged subscription does not count as a provider, but it is
            # the user's, and reconnecting it is the fix rather than setup.
            from src.server.database.oauth_tokens import flagged_oauth_connection
            from src.server.services.llm.availability import raise_oauth_reauth_required
            from src.server.services.oauth_providers import SUBSCRIPTIONS

            flagged = await flagged_oauth_connection(user_id) if auth.own_subscriptions else None
            subscription = SUBSCRIPTIONS.get(flagged["provider"]) if flagged else None
            if subscription is not None:
                raise_oauth_reauth_required(subscription, None, flagged["last_error_code"])
            raise HTTPException(
                status_code=403,
                detail={
                    "message": "No provider configured. Set up an API key or connect via OAuth.",
                    "type": "no_provider",
                    "link": {"url": "/setup/method", "label": "Set up provider"},
                },
            )

        # Reject an unauthenticated background dispatch up front, before the
        # owner lookup, workspace/LLM resolution, and credit check below — a
        # request that will 403 anyway shouldn't do that work first. In oss mode
        # with no INTERNAL_SERVICE_TOKEN configured there is nothing to
        # authenticate against, so the self-dispatch is trusted; a configured
        # token is enforced in every mode. Past this check a dispatch is
        # always the server's own, so ``is_dispatch`` alone says so below.
        _req_token = (raw_request.headers.get("X-Service-Token", "") if raw_request else "")
        _svc_token = _get_service_token()
        _svc_rollover = _get_service_rollover_token()
        is_internal = is_server_request(raw_request)
        is_dispatch = bool(
            raw_request and raw_request.headers.get("X-Dispatch") == "background"
        )
        if is_dispatch and not is_internal:
            raise HTTPException(
                status_code=403,
                detail=(
                    "Background dispatch requires internal service auth. "
                    "Configure INTERNAL_SERVICE_TOKEN and send it as "
                    "X-Service-Token."
                ),
            )

        # IDOR guard: an existing thread must belong to the caller. A brand-new
        # thread_id has no owner yet -> creation proceeds. The internal report-back
        # dispatch sets X-User-Id to the owner, so it passes. The same row also
        # gives the workspace when the request names none, and the thread's model.
        thread_meta = await get_thread_auth_meta(thread_id) if thread_id else None
        owner_id = thread_meta["user_id"] if thread_meta else None
        reached = None
        if owner_id is not None and owner_id != user_id:
            # A shared workspace's member sends into any of its threads they
            # reach; a call's delivery is sent as its caller.
            reached = await thread_access(thread_id, user_id, meta=thread_meta)
        from src.server.models.bot import conversation_bot_id

        if is_holder(owner_id) and conversation_bot_id(thread_meta) is not None:
            # A workspace bot's model and tuning are its editors'
            # (``/workspace-bots``): a member's turn runs on them and saves
            # none of its own on the thread.
            request = request.model_copy(
                update={"llm_model": None, "reasoning_effort": None, "speed": None}
            )
        # No turn of any kind (a message, a steer, an edit, an answer, a
        # retry) runs in a group chat: refused before the send touches it.
        refuse_group_chat_turn(thread_meta)
        if not is_dispatch:
            # The chat's calls alone run turns there, dispatched by the server.
            refuse_chat_conversation(thread_meta)

        if request.require_side_chat and not (thread_meta and thread_meta.get("is_side_chat")):
            raise HTTPException(status_code=404, detail="Side chat no longer available.")
        if thread_meta is None and isinstance(request.report_source, MentionReport):
            # A call's conversation went with its group chat.
            raise HTTPException(status_code=404, detail="Thread not found")

        # A fork deletes rows from the turn it replaces, and that turn is the
        # one its checkpoint forks, not the number the client counted. Every
        # later reader (the truncation, the regenerate's turn, the prior-turn
        # read) takes it from the request, so it is settled here, once, with
        # the branch tip it was read off for START to hold it to.
        request = await _settle_against_branch(thread_id, request, user_id)
        if is_holder(owner_id):
            from src.server.handlers.checkpoint_handler import first_turn_replaced

            await refuse_others_turns(
                thread_id,
                request,
                user_id,
                replaced=await first_turn_replaced(thread_id, request),
            )

        workspace_id = named_workspace_id(workspace_id, thread_meta)

        # Validate that agent_config is initialized
        if not hasattr(runtime, "agent_config") or runtime.agent_config is None:
            raise HTTPException(
                status_code=503,
                detail="Agent not initialized. Check server startup logs.",
            )

        # A turn naming Home's id, or any turn on a thread in Home, runs in
        # Home. The workspace guard comes first: it pairs with the thread
        # guard above. Home is bound once the admission gates below pass.
        workspace = await requested_workspace(user_id, workspace_id)
        route = turn_route(user_id, workspace)
        refuse_crossing_workspaces(thread_meta, route.workspace_id, route.owner_id)
        workspace_id = route.workspace_id
        identity = await TurnIdentity.of(user_id, route.owner_id, meta=thread_meta)
        # Here as well as in the workflow: the stream answers 200 before the
        # workflow runs, and this refusal is the request's 422.
        identity.refuse_other_roles(request)

        user_input = request.message_text()

        logger.info(
            f"[AGENT_CHAT] New request: "
            f"workspace_id={workspace_id} thread_id={thread_id} user_id={user_id} "
            f"role={route.role}"
        )

        # Resolve LLM config eagerly — credit check must happen before SSE stream starts
        from src.server.handlers.chat.thread_picks import ThreadPicks
        from src.server.services.llm import thread_model
        from src.server.services.thread_agent import thread_resolver
        from src.server.services.report_back.handoff import carry
        from src.server.services.agent_profiles import TurnBot
        from src.server.models.bot import conversation_bot_id
        from src.server.dependencies.usage_limits import enforce_credit_limit
        from harness.config.agent import CredentialSource

        # A turn naming no model runs the thread's own, the last one a client
        # named for it. Read here rather than in the resolver so automation
        # turns, which never pass through this route, keep their own model.
        requested_model = request.llm_model or None
        held_model = thread_meta.get("llm_model") if thread_meta else None
        thread_picks = ThreadPicks.for_send(request, thread_meta, dispatched=is_dispatch)

        # The bot whose own conversation it is, read once for the turn: its
        # config is resolved under the scope its agent is built and run with.
        turn_bot = await TurnBot.of_thread(thread_meta, user_id=identity.owner)
        speed, use = await carry.turn_speed(
            request, thread_meta, thread_id, resent=is_dispatch and retry_of_run_id is not None
        )
        # Likewise a turn naming no effort or speed runs the thread's own
        # (``thread_resolver`` says when the row decides).
        resolve = thread_resolver(
            user_id,
            thread_id,
            route,
            identity=identity,
            thread=thread_meta,
            is_byok=is_byok,
            reasoning_effort=getattr(request, "reasoning_effort", None),
            speed=speed,
            use=use,
            enabled_subagents=request.subagents_enabled,
            bot=turn_bot,
        )

        # A report-back or a channel message has nobody at a client to
        # reconnect an account, and a refusal would drop it. A person's send
        # names no model while its client has not read the thread yet, and
        # gets the refusal rather than an answer from a model it never chose.
        from_service = (
            service_token_matches(
                _req_token, _svc_token, _svc_rollover, request=raw_request
            )
            or is_dispatch
        )
        # A workspace bot's model is its editors', which no caller can
        # change: one their account cannot run gives way to theirs for the turn.
        fall_back = from_service or identity.bot_conversation
        config = await thread_model.resolve_turn_config(
            user_id,
            thread_id,
            named=requested_model,
            held=held_model,
            fall_back=fall_back,
            resolve=resolve,
        )

        await thread_model.refuse_late_hosted_persistent(
            thread_id, config, fall_back=fall_back
        )

        # is_byok is True only when the stamped credential_source confirms the user
        # supplied their own key (OAUTH or BYOK), not merely that a client object exists.
        is_byok = config.credential_source in (CredentialSource.OAUTH, CredentialSource.BYOK)

        # Credit check: always ask, whoever's key this is. Which pools apply to
        # an own-key turn is the quota service's call, not ours, and so is what
        # the surface the turn came from means for it.
        await enforce_credit_limit(identity.recorded_as, byok=is_byok, surface=request.platform)

        # I6: Redis down at START = 503 before any durable row. Ordered after
        # the auth/authz/credit gates (their statuses are more meaningful and
        # leak nothing about infra), before anything durable happens. Without
        # the transport the run's first buffered event would kill it as
        # failed(transport_lost) anyway — refuse cheaply instead.
        await _assert_stream_transport_ready()

        request = await inline_image_urls(request)

        route = await route.bind(
            user_id, workspace, follows=await _command_workspace(thread_id, request)
        )

    except BaseException:
        await scope.release_slot()
        raise

    # Resolve model name for observability labels (bounded by models.json keys).
    _model = getattr(getattr(config, "llm", None), "name", None) or ""

    # Content-Location header advertises the reconnect URL for this run.
    # Mirrors langgraph_sdk's protocol so reconnects target the exact run.
    sse_headers_with_loc = {
        **SSE_HEADERS,
        "Content-Location": f"/api/v1/threads/{thread_id}/messages/stream?run_id={run_id}",
    }

    setup_over = asyncio.Event()
    gen = astream_agent_workflow(
        request=request,
        thread_id=thread_id,
        run_id=run_id,
        user_input=user_input,
        user_id=user_id,
        route=route,
        identity=identity,
        is_byok=is_byok,
        config=config,
        dispatched=is_dispatch,
        from_server=is_internal,
        thread_picks=thread_picks,
        # A report-back summary owes its pair's watch clear, so its finalize
        # must see the pair, under both spellings: the build before this one
        # reads the earlier one, and may finalize this run.
        run_metadata=(
            {
                **report_back_meta(request.report_back_analyst_thread_id),
                "origin_dispatch_gen": request.origin_dispatch_gen,
            }
            if request.report_back_analyst_thread_id
            else None
        ),
        extra_configurable=_automation_configurable(request),
        setup_over=setup_over,
        bot=turn_bot,
    )

    if not is_dispatch:
        watch = ThreadWatch.of(thread_id, user_id, reached) if reached is not None else None
        if watch is not None:
            gen = _watched(gen, watch, setup_over)
        return SetupKeepaliveResponse(
            end_after_failure_frame(
                observe_chat_stream(
                    gen,
                    model=_model,
                    user_id=user_id,
                    workspace_id=workspace_id,
                    thread_id=thread_id,
                )
            ),
            media_type="text/event-stream",
            headers=sse_headers_with_loc,
            interval=get_sse_keepalive_interval(),
            setup_over=setup_over,
        )

    return await _prime_dispatch(
        gen,
        scope,
        request,
        thread_id=thread_id,
        run_id=run_id,
        user_id=user_id,
        workspace_id=workspace_id,
        model=_model,
        effort=run_effort(config.llm_client, _model),
        runs_on=config.runs_on,
    )


async def _watched(gen, watch: ThreadWatch, setup_over: asyncio.Event):
    """A shared thread's turn stream, ended as a dropped one is once its
    sender may no longer read the thread, as the reconnect stream ends: the
    run goes on, and the client's reconnect meets the route's refusal. Asked
    only once the run is streaming, so setup is never cut short."""
    try:
        async for frame in gen:
            if setup_over.is_set() and not await watch.ok():
                return
            yield frame
    finally:
        await gen.aclose()


async def _prime_dispatch(
    gen,
    scope,
    request: ChatRequest,
    *,
    thread_id: str,
    run_id: str,
    user_id: str,
    workspace_id: str,
    model: str,
    effort: str | None,
    runs_on: RunModel | None,
) -> JSONResponse:
    """Drive a background dispatch's turn to its START, answer with the run,
    the workspace, the model and the level it sends that the turn resolved
    to (None for a model with no levels: the ladder may have stepped a named
    effort down), then drain ``gen`` in the background. ``runs_on`` is the
    turn's model as a run's card names it, for the hand-off's card.

    Every exit that does not hand ``gen`` to that drain releases ``scope``'s
    slot.
    """
    from src.server.database.runs.lifecycle import DuplicateRequestError
    from src.server.handlers.chat.request_prep import (
        DISPATCH_STARTED_MARKER,
        HandOffSteered,
    )
    from src.server.services.report_back.handoff import pointer, reserve

    # Report-back idempotency: a lost-response retry of the drainer's POST
    # must NOT start a second summary run. The claim CM SET-NXs the
    # per-(dispatcher, analyst) run pointer (atomic on its own, no outer lock needed);
    # a prior admission's incumbent run_id is returned instead, and a
    # non-consummated exit (e.g. a priming failure below) releases the claim.
    # No-op unless report_back_analyst_thread_id is set.
    rb_analyst = request.report_back_analyst_thread_id
    rb_cache = None
    if rb_analyst:
        from src.utils.cache.redis_cache import get_cache_client
        rb_cache = get_cache_client()
    # A dispatch generation is gated on the analyst's thread it starts;
    # a report-back summary carries its pair's generation for the claim above.
    gated_gen = request.origin_dispatch_gen if not rb_analyst else None

    async def steered(
        target_run_id: str, steer_id: str | None = None
    ) -> JSONResponse:
        # The hand-off went into a running turn as a steer: this request's
        # run never starts, so its pre-START stamp goes. The generation stays
        # admitted on the ledger, where the steer stamped the running run.
        await scope.release_slot()
        if gated_gen:
            await reserve.retract_dispatch_gen(thread_id, gated_gen, run_id)
        logger.info(
            f"[HANDOFF_DISPATCH] Hand-off steered into running run {target_run_id} "
            f"on thread {thread_id}"
        )
        body = {
            "status": "steered",
            "thread_id": thread_id,
            "run_id": target_run_id,
            "workspace_id": workspace_id,
        }
        if steer_id:
            # A run that ends before reading the steer leaves it to a later
            # run, which only the steer's row names.
            body["steer_id"] = steer_id
        return JSONResponse(body)

    async with pointer.claim(
        rb_cache, thread_id, rb_analyst, run_id,
        request.origin_dispatch_gen,
        request.request_key,
    ) as rb_claim:
        if rb_claim.incumbent is not None:
            await scope.release_slot()
            logger.info(
                "[HANDOFF_DISPATCH] Idempotent report-back: returning "
                f"in-flight run {rb_claim.incumbent} for analyst={rb_analyst} on "
                f"thread {thread_id} (no second run)"
            )
            return JSONResponse({
                "status": "dispatched",
                "thread_id": thread_id,
                "run_id": rb_claim.incumbent,
                "workspace_id": workspace_id,
            })
        if rb_claim.pair_gone:
            await scope.release_slot()
            logger.warning(
                f"[HANDOFF_DISPATCH] Report-back pair for analyst={rb_analyst} on "
                f"thread {thread_id} was already settled; refusing "
                "to schedule an orphan summary"
            )
            # 410 is deliberately outside the executor's retry set: the
            # job drops (acks) instead of re-POSTing a summary whose
            # pair a resolution or terminal clear has already settled.
            raise HTTPException(
                status_code=410,
                detail=(
                    "Report-back pair already resolved; summary not "
                    "scheduled."
                ),
            )
        if rb_claim.in_flight:
            await scope.release_slot()
            logger.info(
                f"[HANDOFF_DISPATCH] Report-back for analyst={rb_analyst} on "
                f"thread {thread_id} has a rowless incumbent "
                "inside its priming lease; deferring (503 retriable)"
            )
            # 503 is inside the executor's always-retried set: the
            # retry re-probes once the prior admission either commits
            # its START (adopt) or its pointer goes stale (takeover).
            raise HTTPException(
                status_code=503,
                detail=(
                    "A prior admission of this report-back may still "
                    "be starting; retry shortly."
                ),
            )

        # Phantom-refusal gate BEFORE the START txn: it atomically refuses
        # generations the orphan resolver already receipted (their watch
        # state is gone; admitting would run a turn whose report-back
        # silently drops) and stamps pre-START intent on the origin, so it
        # must precede priming — a receipted gen must never reach START.
        # Admission truth is the ledger row the priming below commits (its
        # metadata carries the generation); the stamp only covers the
        # pre-START window for the resolver. Gen-less dispatches skip the
        # gate — there is nothing to receipt against.
        if gated_gen:
            admitted = await reserve.admit_dispatch_gen(thread_id, gated_gen, run_id)
            if not admitted:
                await scope.release_slot()
                raise HTTPException(
                    status_code=503,
                    detail=(
                        "Dispatch admission was refused or the gate was "
                        "unavailable; not scheduled."
                    ),
                )

        # Durable receipt (v4 2.4c): drive the generator through its own
        # admission (per-thread lock, dedup, wait_or_steer, START txn) to
        # the post-START marker; the dispatched 200 is returned only once
        # the in_progress row is committed. Pre-START failures surface here raw
        # as HTTP errors and retract the intent stamp (CAS'd to this
        # admission's run — a same-gen sibling's stamp is never stripped);
        # a retransmit-adopt must NOT retract, the adopted run IS this
        # generation admitted.
        try:
            first = await anext(gen)
        except DuplicateRequestError as dup:
            existing = str(dup.existing_run["conversation_response_id"])
            if dup.steered:
                return await steered(existing)
            await scope.release_slot()
            logger.info(
                f"[HANDOFF_DISPATCH] Retransmit adopted existing run {existing} "
                f"for thread {thread_id}"
            )
            return JSONResponse({
                "status": "dispatched",
                "thread_id": thread_id,
                "run_id": existing,
                "workspace_id": workspace_id,
            })
        except HTTPException:
            await scope.release_slot()
            if gated_gen:
                await reserve.retract_dispatch_gen(thread_id, gated_gen, run_id)
            raise
        except Exception as e:
            await scope.release_slot()
            if gated_gen:
                await reserve.retract_dispatch_gen(thread_id, gated_gen, run_id)
            logger.error(
                f"Dispatch could not start durably: thread_id={thread_id} run_id={run_id}: {e}"
            )
            raise HTTPException(
                status_code=503,
                detail="Dispatch could not start durably",
            )
        if isinstance(first, HandOffSteered):
            await gen.aclose()
            return await steered(first.run_id, first.steer_id)
        if first != DISPATCH_STARTED_MARKER:
            await gen.aclose()
            await scope.release_slot()
            raise HTTPException(
                status_code=500,
                detail="Dispatch priming yielded an unexpected event.",
            )
        rb_claim.consummate()

    _track_task(asyncio.create_task(
        observe_background_chat_turn(
            _consume_background_gen(gen, "HANDOFF_DISPATCH", thread_id, run_id),
            model=model,
            user_id=user_id,
            workspace_id=workspace_id,
            thread_id=thread_id,
        ),
        name=f"handoff-dispatch-{thread_id}-{run_id[:8]}",
    ))
    logger.info(
        "[HANDOFF_DISPATCH] Started background workflow: "
        f"thread_id={thread_id} run_id={run_id} workspace_id={workspace_id}"
    )
    return JSONResponse({
        "status": "dispatched",
        "thread_id": thread_id,
        "run_id": run_id,
        "workspace_id": workspace_id,
        "llm_model": model,
        "reasoning_effort": effort,
        "runs_on": runs_on,
    })


@router.get("/{thread_id}/messages/stream")
async def reconnect_to_stream(
    thread_id: str,
    x_user_id: ReadUserId,
    last_event_id: Optional[int] = Query(None, description="Last received event ID"),
    last_event_id_header: Optional[str] = Header(None, alias="Last-Event-ID"),
    run_id: Optional[str] = Query(None, description="Specific run to reconnect to"),
):
    """Reconnect to a running or completed workflow's SSE stream.

    ``run_id`` targets a specific turn. If omitted, falls back to the
    latest run on the thread (matches the single-turn happy path).
    """
    watch = ThreadWatch.of(thread_id, x_user_id, await thread_access(thread_id, x_user_id))
    from src.server.handlers.chat import reconnect_to_workflow_stream
    from src.server.handlers.chat.reconnect_admission import classify_reconnect

    safe_add(sse_reconnects, 1)

    if last_event_id is None and last_event_id_header is not None:
        try:
            last_event_id = int(last_event_id_header)
        except ValueError:
            pass

    # 1.5d: admission decided here, before headers commit — a 404/409/410
    # raised inside the generator would arrive after HTTP 200.
    effective_run_id = await classify_reconnect(thread_id, run_id)

    async def stream_reconnection():
        try:
            async for event in reconnect_to_workflow_stream(
                thread_id, effective_run_id, last_event_id
            ):
                # A shared thread's run stream ends, as a dropped one does,
                # once the viewer may no longer read the thread: the client's
                # reconnect then meets the route's refusal.
                if watch and not await watch.ok():
                    return
                yield event
        except Exception as e:
            logger.error(f"[AGENT_RECONNECT] Error: {e}", exc_info=True)
            payload = json.dumps({"error": "Reconnection failed"})
            yield f"event: error\ndata: {payload}\n\n"

    return StreamingResponse(
        stream_reconnection(),
        media_type="text/event-stream",
        headers=SSE_HEADERS,
    )




@router.get("/{thread_id}/watch")
async def watch_thread(thread_id: str, x_user_id: ReadUserId):
    """Watch for new workflow activity on a thread via SSE + Redis pub/sub.

    Opens a lightweight SSE connection that emits a ``workflow_started`` event
    each time a new workflow begins on this thread (e.g. a report-back
    after an analyst's run completes). The connection stays open across the
    whole chain so N concurrent analysts' report-backs are all delivered on one
    subscription; the client reconnects via ``/messages/stream`` per event and
    closes the watch when ``/status`` reports no more pending report-backs.

    Sends keepalive pings every 45 seconds.  Auto-closes after 30 minutes
    to prevent leaked connections from abandoned browser tabs.
    """
    access_watch = ThreadWatch.of(thread_id, x_user_id, await thread_access(thread_id, x_user_id))

    from src.utils.cache.redis_cache import get_cache_client
    from src.server.services.report_back.handoff.core import watch_wakes

    async def watch_generator():
        cache = get_cache_client()
        gen = watch_wakes(cache, thread_id)
        try:
            async for frame in gen:
                # A shared thread's watch ends, as a timed out one does, once
                # the viewer may no longer read it: before any wake it would
                # pass on, and every half minute while it only pings.
                if access_watch and not await access_watch.ok(
                    force=not frame.startswith(": ping")
                ):
                    yield "event: timeout\ndata: {}\n\n"
                    return
                yield frame
        finally:
            await gen.aclose()

    return StreamingResponse(
        watch_generator(),
        media_type="text/event-stream",
        headers=SSE_HEADERS,
    )


@router.get("/{thread_id}/messages/replay")
async def replay_thread_messages(
    request: Request,
    thread_id: str,
    x_user_id: ReadUserId,
    source: Literal["auto", "checkpoint"] = Query(
        "auto",
        description=(
            "Replay source: 'checkpoint' projects the transcript from LangGraph "
            "checkpoints and answers 409 when they cannot cover it; 'auto' "
            "replays a turn it cannot project as its user message and closing "
            "rows, and every turn that way when the thread's coverage is "
            "incomplete."
        ),
    ),
    limit: int | None = Query(
        None,
        ge=1,
        description=(
            "Paged replay: only the most recent N turns (before "
            "``before_turn`` when given), plus a leading ``history_page`` "
            "event naming the oldest turn sent and whether older ones remain."
        ),
    ),
    before_turn: int | None = Query(
        None,
        ge=0,
        description=(
            "Paged replay: only turns older than this turn_index, the "
            "previous page's ``history_page.first_turn_index``."
        ),
    ),
    max_bytes: int | None = Query(
        None,
        ge=1,
        description=(
            "Paged replay: stop short of ``limit`` once the page's turns pass "
            "this many bytes of lines (whole turns, at least ``min_turns``). "
            "Ignored without ``limit``."
        ),
    ),
    min_turns: int = Query(
        1,
        ge=1,
        description=(
            "With ``max_bytes``: the fewest turns the page carries, however "
            "large, and the fewest a cut may leave for the next page (fewer "
            "are taken into this one)."
        ),
    ),
    defer_tasks: bool = Query(
        False,
        description=(
            "Leave out the transcripts of settled background tasks: one "
            "``task_frames_omitted`` event per task and turn stands for them, "
            "and ``GET /{thread_id}/tasks/{task_id}/frames`` reads them."
        ),
    ),
):
    """Replay a thread as SSE.

    Stream includes:
    - history_page: first, only when ``limit`` or ``before_turn`` is given
    - user_message: emitted once per turn_index (query content)
    - message_chunk/tool_* events: projected from checkpoints; a turn they
      cannot cover sends only its closing rows (``source=auto``)
    - fork_divider: in a fork that shows its source's turns, once, after
      them and before its own (``history/replay/borrowed.py``)
    - snapshot: cursors for the runs replay could not project (newest page only)
    - replay_done: terminal sentinel; on the newest page it also names the
      thread's newest run (``latest_run_id``), read before the transcript, and,
      where metrics are exported, what building the page took (``rebuild``),
      which asks the browser to report how long the open took
    """
    try:
        from src.server.services.history.replay.pages import (
            CheckpointReplayUnavailable,
            PageBudget,
        )
        from src.server.services.history.replay.borrowed import read_thread_page
        from src.server.services.history.replay.deferred import defer_task_frames

        paged = limit is not None or before_turn is not None
        page_kind = (
            "older" if before_turn is not None else "newest" if paged else "whole"
        )
        with observe_replay_build(source="private", page=page_kind) as build:
            rows = await get_replay_thread_data(thread_id)

            # Preserve existing 404/403 semantics from require_thread_owner
            if rows is None:
                raise HTTPException(status_code=404, detail="Thread not found")
            if rows.owner_id != x_user_id:
                # A member of a shared workspace reads every thread in it.
                await thread_access(thread_id, x_user_id)

            budget = (
                PageBudget(min_turns=min_turns, max_bytes=max_bytes)
                if max_bytes is not None and limit is not None
                else None
            )
            try:
                # A fork's turns before its own are read from the threads that
                # hold them, as this viewer.
                page = await read_thread_page(
                    rows,
                    x_user_id,
                    source=source,
                    before_turn=before_turn,
                    limit=limit,
                    budget=budget,
                )
            except CheckpointReplayUnavailable as e:
                raise HTTPException(
                    status_code=409,
                    detail=f"Checkpoint replay unavailable: {e}",
                )

            # After source selection and outside the stored lines: task artifacts
            # replay their spawn-time payload, so the card's status is stamped
            # here from current liveness (see history/task_status.py), against
            # the thread each part's turns belong to.
            replay_lines = await page.finish()
            if defer_tasks:
                replay_lines = defer_task_frames(page)
        resolved_source = page.source

        async def event_generator():
            seq = 0
            if paged:
                seq += 1
                history_page = {
                    "first_turn_index": page.first_turn_index,
                    "has_more": page.has_more,
                }
                yield (
                    f"id: {seq}\n"
                    f"event: history_page\n"
                    f"data: {json.dumps(history_page, default=str)}\n\n"
                )
            for line in replay_lines:
                seq += 1
                yield f"id: {seq}\nevent: {line.event}\ndata: {line.data_json}\n\n"

            # Cursors for the runs replay could not project — an in-flight run
            # belongs to its stream, so the snapshot hands the client where to
            # resume instead of its content. Additive: a snapshot outage (None)
            # just omits the frame, and v1 clients ignore the unknown event.
            # An older page holds no in-flight run.
            if before_turn is None:
                from src.server.services.history.snapshot import (
                    build_thread_snapshot,
                )

                snapshot = await build_thread_snapshot(thread_id)
                if snapshot is not None:
                    seq += 1
                    yield (
                        f"id: {seq}\n"
                        f"event: snapshot\n"
                        f"data: {json.dumps(snapshot, ensure_ascii=False, default=str)}\n\n"
                    )

            # The newest page names the thread's newest run as of this read,
            # which a fork from this view sends back as expected_latest_run_id.
            done: dict[str, object] = {"thread_id": thread_id}
            if before_turn is None:
                latest_run_id = rows.thread.get("latest_run_id")
                done["latest_run_id"] = (
                    str(latest_run_id) if latest_run_id is not None else None
                )
                # Asks the browser to report how long this open took, which it
                # labels with what the build found.
                if metrics_enabled():
                    done["rebuild"] = build.rebuild
            seq += 1
            yield f"id: {seq}\nevent: replay_done\ndata: {json.dumps(done, default=str)}\n\n"

        return replay_response(
            request,
            event_generator(),
            source="private",
            headers={"X-Replay-Source": resolved_source},
        )

    except DATABASE_UNAVAILABLE as e:
        # Replay ends the read on a database fault rather than show the
        # thread as stubs.
        raise database_unavailable(f"replaying thread {thread_id}", logger, e)
    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"Error replaying thread {thread_id}: {e}")
        raise HTTPException(status_code=500, detail="Failed to replay thread")


# =============================================================================
# THREAD CONTROL (was "workflow")
# =============================================================================


@router.get("/{thread_id}/status")
async def get_thread_status(
    thread_id: str,
    x_user_id: ReadUserId,
    fields: Optional[str] = Query(
        None,
        description="'report_back' returns only the report-back slice (cheap path)",
    ),
):
    """Get current workflow execution status for a thread.

    ``fields=report_back`` returns just the pending-report-back slice, skipping
    the checkpoint / background-task / share reads — used by the frontend's
    event-driven catch-up pulls so a reconnect doesn't pay for the full status.
    """
    # One query authorizes the caller AND yields is_shared, so the full-status
    # path below doesn't re-fetch the thread row.
    from src.server.database.conversation import get_thread_auth_meta

    meta = await get_thread_auth_meta(thread_id)
    if meta is None:
        raise HTTPException(status_code=404, detail="Thread not found")
    if meta["user_id"] != x_user_id:
        await thread_access(thread_id, x_user_id, meta=meta)
    if fields == "report_back":
        from src.server.services.report_back.handoff.status import read_report_back_slice

        return await read_report_back_slice(thread_id, user_id=meta["user_id"])

    from src.server.database.runs import steers as steers_db
    from src.server.services.thread_status import read_thread_runtime_status

    status = await read_thread_runtime_status(
        thread_id,
        is_shared=bool(meta["is_shared"]),
        user_id=meta["user_id"],
    )
    # The user's steers no run has read yet, such as those an errored turn
    # left parked: the next turn reads them, and the view shows them queued
    # until it does.
    if is_holder(meta["user_id"]):
        status["pending_steers"] = await name_steer_senders(
            await steers_db.list_pending_steers(thread_id, with_sender=True)
        )
    else:
        status["pending_steers"] = await steers_db.list_pending_steers(thread_id)
    # The caller's own: a suggestion is written in one person's voice.
    status["prompt_suggestion"] = await prompt_suggestion_store.read(thread_id, x_user_id)
    return status


@router.get("/{thread_id}/runs/{run_id}/times")
async def get_run_times(thread_id: str, run_id: str, x_user_id: ReadUserId):
    """A run's saved times (``run_times``), for a client that did not hear its
    ``run_end``: one that stopped the run closed the stream first, and the
    frame is best effort.

    Waits for a run still ending, up to ``RUN_SETTLE_WAIT_S``, since ``/cancel``
    answers before the run it stopped has settled. One still running after that
    answers with none.
    """
    await thread_access(thread_id, x_user_id)
    from src.server.contracts.run_times import run_times
    from src.server.database.runs import lifecycle as tl_db
    from src.server.services.runs.settled import wait_run_settled
    from src.server.utils.pg_sanitize import normalize_uuid

    run_id = normalize_uuid(run_id) or ""
    run = await tl_db.get_run_times(thread_id, run_id) if run_id else None
    if run is None:
        raise HTTPException(status_code=404, detail="Run not found")
    if run["status"] == "in_progress" and await wait_run_settled(run_id):
        run = await tl_db.get_run_times(thread_id, run_id)
    return {"run_id": run_id, **run_times(run)}


# Upper bound on ids of each kind (threads, runs, steers) per liveness request,
# so one request stays one bounded query per kind. Ids past the cap are dropped
# for that request; the client sends at most this many of each kind per request
# and splits larger sets across requests.
_MAX_LIVENESS_IDS = 100


def _run_view(row: dict) -> dict:
    """A run's public status and times, the same for a thread's latest run
    and for a run read by id. The finish is null while the run is live; a
    client tells a live run by the status, not by these times."""
    return {
        "status": to_public(
            row["status"], cancel_requested_at=row.get("cancel_requested_at")
        ),
        "run_started_at": row["created_at"],
        "run_finished_at": run_completed_at(row),
    }


def _liveness_ids(raw: str, kind: str, user_id: str) -> list[str]:
    """A comma-separated id list, deduped in order and capped."""
    seen: set[str] = set()
    deduped: list[str] = []
    for part in raw.split(","):
        item = part.strip()
        if item and item not in seen:
            seen.add(item)
            deduped.append(item)
    if len(deduped) > _MAX_LIVENESS_IDS:
        logger.warning(
            f"[LIVENESS] {len(deduped)} {kind} requested by {user_id}; capping at "
            f"{_MAX_LIVENESS_IDS} (remainder unresolved this request)"
        )
        deduped = deduped[:_MAX_LIVENESS_IDS]
    return deduped


@router.get("/dispatches/liveness")
async def get_dispatches_liveness(
    x_user_id: CurrentUserId,
    ids: str = Query(
        "",
        description="Comma-separated thread ids to read liveness for (one MGET).",
    ),
    runs: str = Query(
        "",
        description="Comma-separated run ids to read on their own, beside the threads.",
    ),
    steers: str = Query(
        "",
        description="Comma-separated steer ids to resolve to the run that took each.",
    ),
    messages: str = Query(
        "",
        description="Comma-separated message_agent message ids to read.",
    ),
):
    """Batched, client-keyed dispatch liveness — N cards in one round-trip.

    Reads the durable ledger (latest attempt per thread, ownership-filtered
    in the same query — no IDOR, no per-thread reads) instead of the tracker
    blobs (v4 2.4): the answer is identical on every worker, terminal rows
    never expire like the ~1h blob TTL did, and the in-process zombie-heal
    crosscheck is obsolete — the recovery scanner converges orphaned
    in_progress rows. Threads with no attempt row yet (a dispatch still
    pre-START) are silently omitted so the card keeps polling as 'starting'.

    ``runs`` reads named runs the same way: a hand-off is one run, and once
    it is over the thread's latest attempt describes whatever the thread did
    since. Unowned or unknown runs are omitted.

    ``steers`` follows a hand-off steered into a running turn to the run
    that took it in, which is a later run when that turn ended before
    reading it. Each says ``taken``, with that run's id, whose view joins
    ``runs`` if it was not asked for; ``queued`` until a run takes it; or
    ``dropped`` if it settled with none. A steer the running turn holds for
    its next model call is taken, and goes back to queued if that turn ends
    without reading it. A steer is known only while its outbox row lives,
    which is purged 7 days after it settles (``RETENTION_SECONDS``); after
    that it is omitted, as unowned and unknown ones are, and the client
    falls back to the run it was steered into. A reported hand-off keeps its
    link through its report's ``steer_ids``.

    ``messages`` reads ``message_agent`` sends by their ``message_id``: the
    thread each went to and ``as_report``, true once the message closed the
    report-back of the hand-off its sender was working on (it was the
    sender's last step). Known while the message's outbox row lives, as a
    steer is; unknown and foreign ids are omitted.
    """
    thread_ids = _liveness_ids(ids, "ids", x_user_id)
    run_ids = _liveness_ids(runs, "runs", x_user_id)
    steer_ids = _liveness_ids(steers, "steers", x_user_id)
    message_ids = _liveness_ids(messages, "messages", x_user_id)

    if not thread_ids and not run_ids and not steer_ids and not message_ids:
        return {"liveness": [], "runs": [], "steers": [], "messages": []}

    from src.server.database import agent_messages as messages_db
    from src.server.database.runs import handoff_liveness
    from src.server.database.runs import lifecycle as tl_db

    async def _read(fetch, wanted: list[str]) -> dict:
        return await fetch(wanted, x_user_id) if wanted else {}

    async def _messages() -> list:
        if not message_ids:
            return []
        return await messages_db.get_owned_messages(message_ids, x_user_id)

    # Independent reads, each on its own pooled connection.
    rows, run_rows, steer_rows, message_rows = await asyncio.gather(
        _read(tl_db.get_latest_attempts_for_threads, thread_ids),
        _read(handoff_liveness.get_owned_runs, run_ids),
        _read(handoff_liveness.get_owned_steers, steer_ids),
        _messages(),
    )

    liveness = []
    for tid, row in rows.items():
        # The thread's latest run, live or settled: a card opened mid-run
        # times it from its start, and a settled one says how long it took.
        view = _run_view(row)
        live = view["status"] in ("running", "stopping")
        liveness.append(
            {
                "thread_id": tid,
                **view,
                "run_id": str(row["conversation_response_id"]) if live else None,
                "can_reconnect": live,
                # When the thread's latest turn started or settled, whoever
                # sent it: how long the thread has been quiet.
                "last_activity_at": row["last_activity_at"],
                # Null until the thread is named; a view falls back to the
                # question it was handed.
                "title": row["title"],
                # Current, where a hand-off recorded the name at the time.
                "workspace_name": row["workspace_name"],
                # Null until the thread has a handle, as ``title`` is.
                "handle": row.get("handle"),
            }
        )

    # A taken steer's run is read in the same query, so a view following the
    # steer finds that run here without asking for it again.
    runs_by_id = dict(run_rows)
    for steer in steer_rows.values():
        if steer["run"] is not None:
            runs_by_id.setdefault(steer["run_id"], steer["run"])
    pinned = [
        {
            "run_id": rid,
            "thread_id": str(row["conversation_thread_id"]),
            **_run_view(row),
        }
        for rid, row in runs_by_id.items()
    ]

    resolved = [
        {
            "steer_id": sid,
            "thread_id": steer["thread_id"],
            "state": steer["state"],
            "run_id": steer["run_id"],
        }
        for sid, steer in steer_rows.items()
    ]

    return {
        "liveness": liveness,
        "runs": pinned,
        "steers": resolved,
        "messages": message_rows,
    }


@router.post("/{thread_id}/answer-without-computer", status_code=202)
async def answer_without_computer(
    thread_id: str,
    x_user_id: CurrentUserId,
    run_id: UUID = Query(..., description="The waiting run, from the thread's status"),
):
    """Run the turn that waits for its computer now, without it.

    409 ``not_waiting`` once the wait is over, which the client answers by
    reading the thread again: the computer may have come back."""
    access = await thread_access(thread_id, x_user_id)
    if access.is_shared:
        await refuse_others_retry(str(run_id), x_user_id)
    from src.server.services.computer_wait_actions import answer_without

    if not await answer_without(thread_id, str(run_id)):
        raise HTTPException(
            status_code=409,
            detail={
                "code": "not_waiting",
                "message": "The turn is not waiting for its computer any more.",
            },
        )
    return {"run_id": str(run_id)}


@router.post("/{thread_id}/cancel", status_code=200)
async def cancel_thread(
    thread_id: str,
    principal: RunPrincipal,
    # Typed, so a malformed id is a 422 here rather than a failed query.
    run_id: Optional[UUID] = Query(None),
):
    """Cancel a running workflow for this thread.

    ``run_id`` targets a specific run so a retried stop can't cancel a newer
    turn started after the stopped one ended (defaults to latest active run).
    A computer's token is an agent's `la`, so its stop is an agent's: the
    user's queued messages stay queued rather than going back to a command
    that cannot show them. It never reaches a shared thread
    (``require_scopes``), whose stop is a person's.
    """
    x_user_id = principal.user_id
    access = await thread_access(thread_id, x_user_id)
    from src.server.services.cancel_dispatch import cancel_workflow

    target = str(run_id) if run_id else None
    if access.is_shared:
        target, by = await stop_target(thread_id, target, x_user_id)
        return await cancel_workflow(thread_id, target, by=by)
    if principal.computer_id is not None:
        return await cancel_workflow(thread_id, target, by="agent")
    return await cancel_workflow(thread_id, target)


@router.post("/{thread_id}/steers/{request_key}/send-now")
async def send_steer_now(
    thread_id: str,
    request_key: Annotated[str, Path(pattern=r"^[A-Za-z0-9_-]{1,64}$")],
    x_user_id: RunUserId,
):
    """Send a queued message now: a command the agent waits on moves to the
    background, however busy it is, and nothing is stopped. One queued for the
    next turn (``next_turn``) is read in this turn instead. ``sent_now`` is
    false once the message was read or settled, which leaves nothing to do,
    and for one carrying files, which waits for its own turn."""
    await turn_access(thread_id, x_user_id)
    from src.server.services.runs.admission import send_steer_now as mark_send_now

    return {"sent_now": await mark_send_now(thread_id, request_key, x_user_id)}


@router.delete("/{thread_id}/steers/{request_key}")
async def take_back_steer(
    thread_id: str,
    request_key: Annotated[str, Path(pattern=r"^[A-Za-z0-9_-]{1,64}$")],
    x_user_id: CurrentUserId,
):
    """Take back a message of the caller's no turn has read, a steer or one
    queued for the next turn. ``returned`` is the message, in the shape of the
    status's ``pending_steers``, or null when a turn already has it. For the
    signed-in user alone: a computer's agent could otherwise drop what they
    queued without their knowing."""
    await turn_access(thread_id, x_user_id)
    from src.server.services.runs.admission import take_back_steer as take_back

    return {"returned": await take_back(thread_id, request_key, x_user_id)}


@router.post("/{thread_id}/summarize", status_code=200)
async def summarize_thread(
    thread_id: str,
    x_user_id: CurrentUserId,
):
    """Manually trigger context compaction for a thread, keeping the tail
    automatic compaction keeps. A ``keep_messages`` count older clients send
    is ignored.

    Endpoint path ``/summarize`` and function name preserved for REST contract
    compatibility — clients may call the older URL.
    """
    await turn_access(thread_id, x_user_id)
    from src.server.handlers.thread_maintenance import trigger_compaction

    return await trigger_compaction(thread_id, user_id=x_user_id)


@router.post("/{thread_id}/offload", status_code=200)
async def offload_thread(thread_id: str, x_user_id: CurrentUserId):
    """Hide large tool arguments and stale Read results from the model (Tier 1 only)."""
    await turn_access(thread_id, x_user_id)
    from src.server.handlers.thread_maintenance import trigger_offload

    return await trigger_offload(thread_id, user_id=x_user_id)


@router.get("/{thread_id}/context")
async def get_thread_context(thread_id: str, x_user_id: ReadUserId):
    """Tokens ahead of the conversation, by part. An active Claude Code
    session reports the prefix it holds. Other calls use the next launch."""
    await thread_access(thread_id, x_user_id)
    from src.server.handlers.thread_context import read_context_parts

    return await read_context_parts(thread_id, user_id=x_user_id)


@router.get("/{thread_id}/turns")
async def get_thread_turns(thread_id: str, x_user_id: ReadUserId):
    """
    Get turn-boundary checkpoint IDs for edit/regenerate/retry operations.

    Returns per-turn checkpoint IDs:
    - edit_checkpoint_id: fork BEFORE the user message (for editing)
    - regenerate_checkpoint_id: fork AFTER user message, BEFORE AI response (for regenerating)
    - retry_checkpoint_id: most recent checkpoint (for retrying after failure)
    """
    await thread_access(thread_id, x_user_id)
    from src.server.database.conversation import threads_read
    from src.server.handlers.checkpoint_handler import (
        get_thread_turns as _get_thread_turns,
    )
    from src.server.services.history.branch import borrowing_of

    branch = await threads_read.get_thread_branch_read(thread_id)
    return await _get_thread_turns(
        thread_id, branch_tip_checkpoint_id=branch.checkpoint_id, borrow=borrowing_of(branch)
    )


@router.post("/{thread_id}/retry")
async def retry_thread(
    thread_id: str,
    principal: RunPrincipal,
    limit: ChatLimiter,
    body: Optional[RetryRequest] = None,
    raw_request: Request = None,
):
    """
    Retry a failed run as a new attempt on the same turn (v4 attempt chain).

    Validates the target is the thread's LATEST attempt and terminally
    retryable (``can_retry``), then starts attempt N+1 with
    ``retry_of_run_id`` chaining — no truncation, the failed attempt stays
    archived. Graph-wise the retry resumes from the last checkpoint, unless
    the failed attempt never reached the graph: then it runs that attempt's
    message again, or replays the checkpoint a regenerate named
    (``pending_input``). Returns an SSE stream, or for the server's own
    dispatched retry the run id as JSON, as a dispatched send does.

    The path holds a computer's token to the send guard as a send's does,
    and a retry on another computer waits for the user's OK here, before the
    admission. Its origin is not stamped but read off the turn's query row:
    the retry runs the stored turn again as whoever sent it, so an
    automation's or another agent's turn keeps its reach and is not read as
    the user writing.
    """
    from src.server.database.runs import lifecycle as tl_db
    from src.server.handlers.chat.admission_gate import admission_conflict_detail
    from src.server.handlers.checkpoint_handler import get_retry_checkpoint
    from src.server.services.runs.admission import RunScope
    from src.server.services.runs.pending_input import (
        can_retry,
        input_rerun_request,
        read_pending_input,
        retried_replay_fields,
    )

    checked = await cli_approval.admit_retry(raw_request, principal, thread_id, body)
    auth = await limit(principal.user_id)
    scope = RunScope(user_id=auth.user_id, burst_slot_id=auth.burst_slot_id)

    try:
        access = await turn_access(
            thread_id,
            auth.user_id,
            delivery=raw_request is not None
            and is_server_request(raw_request)
            and raw_request.headers.get("X-Dispatch") == "background",
        )

        # I6: refuse before any durable row when the event transport is down.
        await _assert_stream_transport_ready()

        # Retransmit probe FIRST: a duplicate /retry must resolve to its
        # existing attempt, not trip the latest-attempt validation below
        # (which would mislabel it stale_retry or running).
        if body and body.request_key:
            await _reject_duplicate_request(
                thread_id, body.request_key, auth.user_id
            )

        latest = await tl_db.get_latest_attempt(thread_id)
        if latest is None:
            raise HTTPException(
                status_code=404, detail=f"Thread {thread_id} has no runs to retry"
            )
        latest_run_id = str(latest["conversation_response_id"])
        if access.is_shared:
            await refuse_others_retry(latest_run_id, auth.user_id)
        if body and body.run_id and body.run_id != latest_run_id:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "stale_retry",
                    "message": "The requested run is no longer the latest attempt.",
                    "latest_run_id": latest_run_id,
                    "latest_status": latest["status"],
                },
            )
        if latest["status"] == "in_progress":
            raise HTTPException(
                status_code=409, detail=admission_conflict_detail("running")
            )
        if not can_retry(latest):
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "not_retryable",
                    "message": f"Latest run is {latest['status']}; only failed "
                    "runs can be retried.",
                    "latest_run_id": latest_run_id,
                    "latest_status": latest["status"],
                },
            )

        # Resolve workspace_id from body or from the thread record
        workspace_id = body.workspace_id if body and body.workspace_id else None
        if not workspace_id:
            thread_record = await get_thread_by_id(thread_id)
            if not thread_record:
                raise HTTPException(
                    status_code=404, detail=f"Thread {thread_id} not found"
                )
            workspace_id = str(thread_record.get("workspace_id", ""))

        pending = read_pending_input(latest)
        if pending is not None and not pending.replay:
            # No checkpoint holds the failed message (a new thread's first
            # send has none at all), so a replay would answer the turn
            # before it. The message runs again instead.
            request = await input_rerun_request(
                thread_id, latest, pending, workspace_id=workspace_id, body=body
            )
        else:
            # A checkpoint replay carrying the attempt chain (no
            # fork_from_turn: nothing is truncated). A failed regenerate
            # replays its own fork base, which is not the newest checkpoint.
            explicit_checkpoint_id = (body.checkpoint_id if body else None) or (
                pending.checkpoint_id if pending else None
            )
            request = ChatRequest(
                workspace_id=workspace_id,
                messages=[],
                checkpoint_id=await get_retry_checkpoint(
                    thread_id, explicit_checkpoint_id
                ),
                subagents_enabled=(latest.get("metadata") or {}).get(
                    "subagents_enabled"
                ),
                request_key=(body.request_key if body else None),
                llm_model=(body.llm_model if body else None),
                reasoning_effort=(body.reasoning_effort if body else None),
                speed=(body.speed if body else None),
                keep_full_context=bool(body and body.keep_full_context),
                **await retried_replay_fields(thread_id, latest["turn_index"]),
            )
    except BaseException as refused:
        # The admission above acquired a burst slot; every
        # early exit above bypasses _handle_send_message, whose own guard
        # normally releases it — without this, repeated stale retries
        # exhaust the user's burst allowance until TTL expiry.
        await scope.release_slot()
        # A retransmit whose first copy started after the probe above finds
        # that copy as the latest attempt, so it is answered as the copy.
        if (
            body
            and body.request_key
            and isinstance(refused, HTTPException)
            and isinstance(refused.detail, dict)
            and refused.detail.get("code") in _RETRY_VALIDATION_CODES
        ):
            await _reject_duplicate_request(thread_id, body.request_key, auth.user_id)
        raise

    if checked is not None:
        request = request.model_copy(update={"checked_computer_id": checked})
    if body and body.require_side_chat:
        request = request.model_copy(update={"require_side_chat": True})
    if body and body.about_tasks and is_server_request(raw_request):
        request = request.model_copy(update={"about_tasks": body.about_tasks})
    if body and body.without_computer and is_server_request(raw_request):
        request = request.model_copy(update={"without_computer": True})
    if body and body.resumes_run_id and is_server_request(raw_request):
        request = request.model_copy(update={"resumes_run_id": body.resumes_run_id})
    # Retry provenance travels as a route-internal parameter, never in the
    # body.
    return await _handle_send_message(
        request, auth, thread_id, raw_request, retry_of_run_id=latest_run_id
    )




@router.get("/{thread_id}/stream")
async def thread_stream_mux_endpoint(
    thread_id: str,
    x_user_id: ReadUserId,
    cursors: Optional[str] = Query(
        None,
        description="Per-channel resume cursors: run:<run_id>#<entry_id>,…",
    ),
    contract: Optional[str] = Query(
        None, description="Stream contract version; 'v2' is the only contract"
    ),
    since_age_s: float = Query(
        0.0,
        ge=0.0,
        description=(
            "v2 only: seconds between the client's status/history snapshot "
            "(its knowledge horizon) and this connect; widens the server's "
            "settled-run catch-up window"
        ),
    ),
    open_turn: bool = Query(
        False,
        description=(
            "v2 only: the client's projection holds none of the executing "
            "turn's settled runs (a fresh page), so drain them; acknowledged "
            "by an `attached` control frame"
        ),
    ),
):
    """Multiplexed thread stream: every lane of the thread on one socket.

    Serves STREAM_CONTRACT_V2 run-scoped channels for ALL lanes, main
    included. The retired v1 contract (per-task epoch channels) 400s rather
    than silently changing shape under a stale pre-cutover client.
    """
    access = await thread_access(thread_id, x_user_id)
    if contract != "v2":
        raise HTTPException(
            status_code=400, detail="unsupported stream contract; use contract=v2"
        )
    from src.server.handlers.chat.thread_stream_mux_v2 import (
        parse_mux_cursors_v2,
        stream_thread_mux_v2,
    )

    return StreamingResponse(
        stream_thread_mux_v2(
            thread_id,
            parse_mux_cursors_v2(cursors),
            since_age_s,
            open_turn=open_turn,
            watch=ThreadWatch.of(thread_id, x_user_id, access),
        ),
        media_type="text/event-stream",
        headers=SSE_HEADERS,
    )


async def _command_workspace(thread_id: str, request: ChatRequest) -> Optional[str]:
    """The workspace the background command a report-back turn reports on
    ran in, which a Home turn follows (``place_home_turn``); else None."""
    source = getattr(request, "report_source", None)
    if getattr(source, "kind", None) != "command_report":
        return None
    from src.server.database.runs.command_runs import get_thread_command

    row = await get_thread_command(thread_id, source.command_id)
    return str(row["workspace_id"]) if row and row.get("workspace_id") else None
