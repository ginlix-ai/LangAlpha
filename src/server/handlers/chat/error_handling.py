"""Error classification and the terminal error funnel for chat workflows.

``classify_error`` decides recoverable vs non-recoverable;
``handle_workflow_error`` is the one in-generator error surface for both
agent modes — it routes protocol responses (admission conflicts, START-txn
refusals) past persistence, and finalizes genuinely-failed runs through
the RunCoordinator CAS.
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import AsyncGenerator, AsyncIterator
from typing import TYPE_CHECKING

import psycopg
from fastapi import HTTPException
from harness.core.sandbox.providers.ssh_errors import connect_failure
from harness.core.sandbox.runtime import (
    SandboxGoneError,
    SandboxHostUnavailableError,
    SandboxTransientError,
)

from src.config.settings import get_max_workflow_retries
from src.llms.provider_errors import is_terminal_refusal
from src.server.contracts.computer_errors import ComputerUnavailableError
from src.server.database import conversation as qr_db
from src.server.services.platform_client import PLAN_LIMIT_ERROR_TYPE
from src.server.services.runs.stream_errors import (
    classify_stream_exception,
    computer_failure,
    unreachable_kind,
)
from src.server.services.runs.pending_input import (
    can_retry,
    needs_resend,
    pending_input_stamp,
)
from .admission_gate import ADMISSION_CONFLICT_CODES, admission_conflict_detail

if TYPE_CHECKING:
    from harness.agent.middleware.runtime_context import TurnContext
    from src.server.models.chat import ChatRequest
    from src.server.services.runs.admission import RunScope

# Hard-coded logger name for backward-compat with existing log routing.
logger = logging.getLogger("src.server.handlers.chat_handler")


def _classify_non_recoverable_error_type(e: Exception) -> str:
    """Map a non-recoverable exception to a structured ``error_type`` label.

    Channel gateways switch on this label to surface user-actionable
    messages (e.g. "this thread's workspace is gone — start fresh") instead
    of opaque tracebacks. Defaults to ``"workflow_error"`` for unrecognized
    cases so existing consumers keep working.
    """
    if isinstance(e, SandboxHostUnavailableError) or unreachable_kind(e):
        # Gateways answer this label with "try again", which is the whole
        # remedy until the host or the user's own machine is back, or the
        # computer is rebuilt.
        return "workspace_unavailable"
    if isinstance(e, (ValueError, RuntimeError)):
        msg = str(e)
        if "Workspace" in msg:
            if "not found" in msg:
                return "workspace_not_found"
            if "has been deleted" in msg:
                return "workspace_deleted"
            if "error state" in msg:
                return "workspace_error_state"
            return "workspace_unavailable"
    return "workflow_error"


def _classified(e: Exception) -> Exception:
    """What a failure is classified as: one whose words alone were changed
    for the person retries, and is labelled for gateways, as its cause."""
    if isinstance(e, ComputerUnavailableError) and isinstance(e.__cause__, Exception):
        return e.__cause__
    return e


def _error_text(e: Exception, prefix: str = "") -> str:
    """The failure as a run row and a frame keep it: the class names the
    fault for whoever reads the logs, after ``prefix``, but an error worded
    for the person who sent the turn is shown as it is."""
    if isinstance(e, ComputerUnavailableError):
        return str(e)
    return f"{prefix}{type(e).__name__}: {str(e)}"


def _plan_refusal(e: Exception) -> dict | None:
    """The detail of a 429 that carries words for the user, None for any other."""
    if not isinstance(e, HTTPException) or e.status_code != 429:
        return None
    return e.detail if isinstance(e.detail, dict) and e.detail.get("message") else None


def classify_error(e: Exception) -> dict:
    """Classify an exception as recoverable or non-recoverable.

    Returns ``{is_recoverable, is_non_recoverable, error_type}`` where
    ``error_type`` is one of ``"connection_error"``, ``"timeout_error"``,
    ``"api_error"``, ``"transient_error"``, or ``None`` for non-recoverable.
    """
    # One with no cause (see ``_classified``) retries only while it starts.
    if isinstance(e, ComputerUnavailableError):
        return {"is_recoverable": e.starting, "is_non_recoverable": False,
                "error_type": "timeout_error" if e.starting else None}
    # A recovering host refuses starts for minutes, longer than the immediate
    # retry offered here, so the turn ends on the provider's own words asking
    # the person to retry in a few moments. A user's own machine that did not
    # answer (asleep, offline, its tunnel down) is no likelier to answer an
    # immediate resend, and one that answered and refused, or could not set
    # Python up, is its owner's to fix, whatever its connect error's words say.
    refused = (failure := connect_failure(e)) is not None and failure.answered
    if isinstance(e, SandboxHostUnavailableError) or unreachable_kind(e) or refused:
        return {
            "is_recoverable": False,
            "is_non_recoverable": False,
            "error_type": None,
        }
    # Non-recoverable error types (code bugs, config issues)
    non_recoverable_types = (
        AttributeError,
        NameError,
        SyntaxError,
        ImportError,
        TypeError,
        KeyError,
    )

    is_non_recoverable = isinstance(e, non_recoverable_types)

    # Recoverable error patterns (transient issues)
    is_sandbox_error = isinstance(e, (SandboxTransientError, SandboxGoneError))

    is_postgres_connection = isinstance(
        e, psycopg.OperationalError
    ) and "server closed the connection" in str(e)

    is_timeout = (
        isinstance(e, TimeoutError)
        or "timeout" in str(e).lower()
        or "timed out" in str(e).lower()
    )

    is_network_issue = (
        isinstance(e, ConnectionError)
        or "connection" in str(e).lower()
        or "network" in str(e).lower()
        or "unreachable" in str(e).lower()
        or "connection refused" in str(e).lower()
    )

    # API errors (transient server errors, rate limits, etc.)
    error_str = str(e).lower()
    error_type_name = type(e).__name__.lower()

    api_error_indicators = [
        "internal server error",
        "api_error",
        "system error",
        "rate limit",
        "service unavailable",
        "bad gateway",
        "gateway timeout",
    ]

    # By status: the model SDKs do not all print it, or print it alike.
    upstream = classify_stream_exception(e)

    is_api_error = (
        (upstream["kind"] == "upstream" and upstream["status_code"] in (429, 500, 502, 503))
        or any(indicator in error_str for indicator in api_error_indicators)
        or "internal" in error_type_name
        or "api" in error_type_name
        or "server" in error_type_name
    )

    is_recoverable = (
        is_sandbox_error
        or is_postgres_connection
        or is_timeout
        or is_network_issue
        or is_api_error
    ) and not is_non_recoverable and not is_terminal_refusal(e)

    # Determine specific error_type label
    if is_recoverable:
        if is_sandbox_error:
            error_type = "transient_error"
        elif is_postgres_connection or is_network_issue:
            error_type = "connection_error"
        elif is_timeout:
            error_type = "timeout_error"
        elif is_api_error:
            error_type = "api_error"
        else:
            error_type = "transient_error"
    else:
        error_type = None

    return {
        "is_recoverable": is_recoverable,
        "is_non_recoverable": is_non_recoverable,
        "error_type": error_type,
    }


_FAILURE_FRAME = re.compile(r"^event: (?:retry|error)$", re.MULTILINE)


async def end_after_failure_frame(
    stream: AsyncIterator[str | bytes],
) -> AsyncIterator[str | bytes]:
    """A chat turn's HTTP body, ended cleanly once its failure frame is out.

    The turn generator re-raises after ``handle_workflow_error`` yields its
    ``retry`` or ``error``, since an in-process drainer such as an automation
    learns the outcome from the exception. Over HTTP the same raise aborts the
    chunked body, and a proxy may hold an aborted response open, so the client
    waits on a turn that is already over. The frame said everything the
    client needs, so the response ends there. Wrap outside the observability
    layer, which still has to see the failure.
    """
    after_failure = False
    try:
        async for chunk in stream:
            text = chunk.decode() if isinstance(chunk, bytes) else chunk
            after_failure = bool(_FAILURE_FRAME.search(text))
            yield chunk
    except Exception:
        if not after_failure:
            raise
        logger.info("[CHAT] Turn stream ended after its failure frame")


def _emit_sse_error(handler, payload: dict) -> str:
    """Format an ``error`` SSE frame via *handler* when present, else raw.

    Single source for the ``if handler: _format_sse_event else: raw f-string``
    shape repeated across ``handle_workflow_error``'s terminal branches.
    """
    if handler:
        return handler._format_sse_event("error", payload)
    return f"event: error\ndata: {json.dumps(payload)}\n\n"


async def _run_named_by_key(request: ChatRequest, thread_id: str):
    """The run this request's key already reached, as its own turn or as a
    steer, or None, also when the read fails: the refusal it would replace
    still stands then."""
    request_key = getattr(request, "request_key", None)
    if not request_key:
        return None
    from src.server.services.runs.admission import run_named_by_key

    try:
        return await run_named_by_key(thread_id, request_key)
    except Exception:
        logger.warning(
            "[AGENT_CHAT] request_key recheck failed; keeping the refusal",
            exc_info=True,
        )
        return None


async def handle_workflow_error(
    e: Exception,
    thread_id: str,
    user_id: str,
    workspace_id: str | None,
    handler,
    token_callback,
    scope: "RunScope",
    start_time: float,
    request: ChatRequest,
    is_byok: bool,
    turn_context: TurnContext | None = None,
) -> AsyncGenerator[str, None]:
    """Handle a workflow exception: classify, retry-or-fail, finalize, yield SSE events.

    This is an async generator that yields SSE event strings (``retry`` or
    ``error``).  Call it with ``async for event in handle_workflow_error(...): yield event``.

    ``scope`` owns the burst lease and the open START row; its
    ``owned_run_handle`` is the run to finalize, ``None`` when no START row
    committed. After handoff to BTM, whose ``_finalize_run`` owns
    the terminal write (and the durable slot release), this yields nothing.
    ``workspace_id`` accepts ``None`` to guard against the case where the
    error occurred before the workspace was resolved.
    ``turn_context`` is None only before START, where nothing is finalized.

    Every ``retry`` and failure ``error`` frame but a refusal by policy
    names its ``recovery``:
    ``retry`` when a failed run is on the ledger for ``/retry`` to chain
    onto, ``resend`` when none was started, so the client sends its request
    again.
    """
    from src.server.database.runs.subagent_runs import TaskRunSlotBusyError
    from src.server.database.thread_fork import SideChatClosedError
    from src.server.database.workspace import WorkspaceMovingError
    from src.server.services.runs.coordinator import (
        AttemptConflictError,
        DuplicateRequestError,
        RunSlotBusyError,
        RunCoordinator,
        RunOutcome,
        StaleForkError,
        protected_finalize,
    )
    from src.server.services.writer_guard import WriterGuardUnavailable

    # The run is the executor's, alive or settled by its own finalize, and
    # this is the reader failing. A failure frame would end a turn that is
    # still running; ending the stream bare sends the client to reconnect.
    if scope.handed_off:
        logger.warning(
            f"[AGENT_CHAT] Stream reader failed after handoff, leaving the "
            f"run to its executor: thread_id={thread_id} "
            f"{type(e).__name__}: {str(e)[:100]}"
        )
        return

    # Captured before any release below flips ownership — the finalize
    # branches must see the run this scope owned at error time.
    run_handle = scope.owned_run_handle
    # Setup can fail after START but before metadata reaches the client.
    run_named = (
        {"run_id": run_handle.run_id, "turn_index": run_handle.turn_index}
        if run_handle is not None else {}
    )
    # Only a run this scope still owns is finalized here, and that is a run
    # the graph never started, so its message is in no checkpoint yet.
    pending_stamp = pending_input_stamp(request)
    recovery = (
        "retry"
        if run_handle is not None and not needs_resend(pending_stamp)
        else "resend"
    )

    # Metadata for persistence calls — built from parameters alone, up here so
    # ``_finalize_error`` never closes over a cell assigned below its def.
    persist_metadata = {"is_byok": is_byok}
    if workspace_id is not None:
        persist_metadata["workspace_id"] = workspace_id
    # Prefer request.workspace_id when available (the agent's run sets it on the request)
    if hasattr(request, "workspace_id") and request.workspace_id:
        persist_metadata["workspace_id"] = request.workspace_id
    if hasattr(request, "locale") and request.locale:
        persist_metadata["locale"] = request.locale
    if turn_context is not None:
        persist_metadata["timezone"] = turn_context.tool_timezone
    persist_metadata.update(pending_stamp)

    async def _finalize_error(error_msg: str, extra_metadata: dict) -> bool:
        """Terminal-write the open run as error; CRITICAL on failure (row
        stays in_progress for recovery rather than masking the persist).

        Returns True when the durable cancel intent won inside the CAS (or
        the lost-race survivor is cancelled): the user asked this run to
        stop, so the caller must present no failure surface — no error/retry
        SSE (the error detail stays on the row). False = the run is
        terminally errored (or nothing was finalized) — proceed with the
        failure surface.

        Runs via ``protected_finalize``: this generator lives on the
        client-stream task, so a disconnect-injected CancelledError must not
        abort the terminal transaction mid-flight."""
        if run_handle is None or run_handle.finalized:
            return False
        records = token_callback.get_per_call_records() if token_callback else None
        tools = handler.get_tool_usage() if handler else None
        if not (run_handle.workspace_id and run_handle.recorded_as):
            records = None
            tools = None
        try:
            result = await protected_finalize(
                RunCoordinator.get_instance().finalize_run(
                    run_handle,
                    RunOutcome(
                        status="error",
                        metadata={**persist_metadata, **extra_metadata},
                        errors=[error_msg],
                        execution_time=time.time() - start_time,
                        per_call_records=records,
                        tool_usage=tools,
                    ),
                ),
                label=run_handle.run_id,
            )
        except Exception:
            logger.critical(
                f"[AGENT_CHAT] FINALIZE FAILED for run={run_handle.run_id}: "
                f"row remains in_progress for recovery",
                exc_info=True,
            )
            return False
        if (result.run or {}).get("status") != "cancelled":
            return False
        return True

    # A refusal before this request's START committed may be its own first
    # copy, admitted on another worker after this copy's duplicate probe and
    # now holding the slot, the writer fence or the branch this copy checked,
    # or steered into the turn that holds them. Its key names that run, so
    # the copy gets the duplicate answer instead.
    if run_handle is None and (
        isinstance(
            e,
            (
                RunSlotBusyError,
                TaskRunSlotBusyError,
                AttemptConflictError,
                StaleForkError,
                qr_db.QueryConflictError,
                WriterGuardUnavailable,
            ),
        )
        or (
            isinstance(e, HTTPException)
            and e.status_code == 409
            and isinstance(e.detail, dict)
            and e.detail.get("code") in ADMISSION_CONFLICT_CODES
        )
    ):
        keyed = await _run_named_by_key(request, thread_id)
        if keyed is not None:
            e = DuplicateRequestError(keyed.run, steered=keyed.steered)

    # An admission-conflict 409 is a deliberate protocol response (raised
    # in-generator by ``wait_or_steer`` for both the foreground and dispatched
    # paths), not a workflow execution failure. Surface it to the client as an
    # SSE error, but never finalize it as a conversation error: this path
    # runs with ``run_handle=None`` — the open run (if any) belongs to a
    # concurrently-running peer turn, and failing it would clobber that
    # peer. Keyed on the structured admission CODE, not the bare 409 status:
    # every admission 409 now carries ``detail={"code", ...}`` (see
    # ``admission_conflict_detail`` / ``wait_or_steer``), so any other
    # HTTPException — a 503, or even a future non-admission 409 from middleware —
    # falls through to the finalize + classify path below.
    if (
        isinstance(e, HTTPException)
        and e.status_code == 409
        and isinstance(e.detail, dict)
        and e.detail.get("code") in ADMISSION_CONFLICT_CODES
    ):
        await scope.release_slot()
        # Normally pre-START (run_handle is None). One that lands after START
        # releases the durable slot here, so it doesn't leak until the
        # stale-run sweep.
        if run_handle is not None:
            await RunCoordinator.get_instance().fail_open_run(
                run_handle, "admission conflict after START", status="cancelled"
            )
        # The guard above already proved e.detail is a dict whose "code" is in
        # ADMISSION_CONFLICT_CODES (truthy), so no re-checking is needed here.
        detail = e.detail
        error_payload = {
            "thread_id": thread_id,
            "error": detail.get("message"),
            "type": "workflow_error",
            "error_type": "admission_conflict",
            "error_class": type(e).__name__,
            "code": detail["code"],
        }
        # A shared thread's refusal names the member whose turn is running,
        # for the composer to say who.
        if isinstance(detail.get("member"), dict):
            error_payload["member"] = detail["member"]
        # A stale retry names the run that replaced it, as the route's 409 does.
        for key in ("latest_run_id", "latest_status"):
            if key in detail:
                error_payload[key] = detail[key]
        # The run it cancelled stays the thread's latest attempt, which the
        # client names on its next edit, so the frame names it too.
        error_payload.update(run_named)
        yield _emit_sse_error(handler, error_payload)
        return

    # START-txn conflicts (v4): the durable ledger refused this attempt via a
    # DB constraint. Protocol responses, not workflow failures — START rolled
    # back, so nothing was persisted for THIS request (run_handle is None) and
    # there is nothing to finalize.
    if isinstance(e, DuplicateRequestError):
        await scope.release_slot()
        existing = e.existing_run or {}
        error_payload = {
            "thread_id": thread_id,
            "error": (
                "This request was already accepted; reconnect to the "
                "existing run instead of resending."
            ),
            "type": "workflow_error",
            "error_type": "duplicate_request",
            "error_class": type(e).__name__,
            "code": "duplicate_request",
        }
        # Two users can race the same client-controlled key: disclose the
        # winner's identity only to its owner, failing closed on unknown.
        # run_thread_id may differ from the ambient thread_id: an
        # initial-message retransmit that raced past the route probe minted
        # a second thread before START refused it — the existing run lives
        # on the FIRST thread, and reconnects must target that one.
        ex_thread = str(existing.get("conversation_thread_id") or "")
        owner_id = None
        if ex_thread:
            try:
                owner_id = await qr_db.get_thread_owner_id(ex_thread)
            except Exception:
                owner_id = None
        if owner_id is not None and owner_id == user_id:
            error_payload.update(
                run_id=str(existing.get("conversation_response_id") or ""),
                run_status=existing.get("status"),
                turn_index=existing.get("turn_index"),
                run_thread_id=ex_thread,
                retryable=can_retry(existing),
            )
            # The run is another message's turn: retrying it would rerun
            # that message, and adopting it shows this one as its query.
            if e.steered:
                error_payload["steered"] = True
        yield _emit_sse_error(handler, error_payload)
        return

    # TaskRunSlotBusyError reaches here from the fork guard: a background task
    # run still owns a response row the truncation would delete. Same remedy
    # as a live root run — wait, then retry — so it gets the same 409 detail.
    # QueryConflictError is the loser of an unfenced cross-instance race (two
    # servers sharing app tables with the guard disabled): its START rolled
    # back on the differing-content query collision, so it is a protocol 409
    # like its siblings, never a workflow failure. StaleForkError is the
    # route's stale_fork refusal arriving late: the branch moved between the
    # route's check and START, which refused before truncating anything.
    # WorkspaceMovingError is START meeting a move of the thread's workspace.
    if isinstance(
        e,
        (
            RunSlotBusyError,
            TaskRunSlotBusyError,
            AttemptConflictError,
            StaleForkError,
            qr_db.QueryConflictError,
            WorkspaceMovingError,
            SideChatClosedError,
        ),
    ):
        await scope.release_slot()
        running_sender = (
            (e.active_run or {}).get("user_id") if isinstance(e, RunSlotBusyError) else None
        )
        if running_sender is not None and running_sender != scope.user_id:
            # Two members' sends raced for a shared thread's one slot.
            from src.server.services.shared_workspaces.turns import another_member_detail

            detail = await another_member_detail(running_sender)
        elif isinstance(e, (RunSlotBusyError, TaskRunSlotBusyError)):
            detail = admission_conflict_detail("running")
        elif isinstance(e, SideChatClosedError):
            detail = {
                "code": "side_chat_closed",
                "message": "This side chat closed when its parent was deleted.",
            }
        elif isinstance(e, WorkspaceMovingError):
            detail = admission_conflict_detail("workspace_moving")
        elif isinstance(e, StaleForkError):
            from src.server.handlers.checkpoint_handler import stale_fork_detail

            detail = stale_fork_detail()
        elif isinstance(e, qr_db.QueryConflictError):
            detail = {
                "code": "turn_conflict",
                "message": (
                    "A concurrent request already wrote a different query "
                    "at this turn; refresh the thread and resend."
                ),
            }
        else:
            detail = {
                "code": "attempt_conflict",
                "message": "A concurrent request already claimed this attempt.",
            }
        error_payload = {
            "thread_id": thread_id,
            "error": detail["message"],
            "type": "workflow_error",
            "error_type": "admission_conflict",
            "error_class": type(e).__name__,
            "code": detail["code"],
        }
        yield _emit_sse_error(handler, error_payload)
        return

    # Pinned-session budget/lock refusal (I2): bounded capacity signal, raised
    # by START before anything durable exists — retryable, nothing to finalize.
    if isinstance(e, WriterGuardUnavailable):
        await scope.release_slot()
        error_payload = {
            "thread_id": thread_id,
            "error": (
                "The server is at its concurrent-run capacity; please retry "
                "in a moment."
            ),
            "type": "workflow_error",
            "error_type": "capacity_limit",
            "error_class": type(e).__name__,
            "code": "writer_capacity",
        }
        yield _emit_sse_error(handler, error_payload)
        return

    # A (platform, external_id) create race won by a DIFFERENT user is a
    # deterministic protocol conflict, not a workflow execution failure: thread
    # creation lost the ``idx_conversation_threads_external`` check. Surface it
    # as a clean SSE error carrying the same structured ``error_type`` as the
    # stamp API's HTTP 409, and (like the admission-conflict path above) never
    # finalize it as a turn failure. Thread creation runs inside the
    # already-started stream, so this is the response surface — a synchronous
    # HTTP 409 status is not reachable from here.
    if isinstance(e, qr_db.ExternalIdConflictError):
        await scope.release_slot()
        # Same core fields (error_type discriminator + offending pair + human
        # wording) as the stamp API's HTTP 409, built from the shared helper so
        # the two surfaces never drift; the SSE-envelope fields (thread_id, type,
        # error_class) are layered on top.
        conflict = qr_db.external_id_conflict_payload(e.platform, e.external_id)
        error_payload = {
            "thread_id": thread_id,
            "error": conflict["message"],
            "type": "workflow_error",
            "error_type": conflict["error_type"],
            "error_class": type(e).__name__,
            "platform": conflict["platform"],
            "external_id": conflict["external_id"],
        }
        yield _emit_sse_error(handler, error_payload)
        return

    # A refusal by policy (a turn on a machine the policy keeps work off,
    # caught at acquire), or of a suspended account, stands until the policy
    # or the account changes, so neither a retry nor a resend can help: the
    # frame names no ``recovery``, which is what tells a client not to offer
    # one, as the protocol refusals above do.
    from src.server.services.account import ACCOUNT_SUSPENDED
    from src.server.services.policy import POLICY_DENIED, PolicyDenied
    from src.server.contracts.refusals import Refusal

    if isinstance(e, Refusal):
        await scope.release_slot()
        detail = e.detail
        if isinstance(e, PolicyDenied):
            from src.server.services.activity import record_refusal

            record_refusal(
                e, user_id, workspace_id=workspace_id, thread_id=thread_id
            )
            fields = {"error_type": POLICY_DENIED, "rule": detail.get("rule")}
            shown = {"set_by": detail.get("set_by")}
        else:
            fields = {"error_type": ACCOUNT_SUSPENDED}
            shown = {"organization": detail.get("organization")}
        if await _finalize_error(
            str(e), {**fields, "error_class": type(e).__name__}
        ):
            return  # durable cancel won: no failure surface
        error_payload = {
            "thread_id": thread_id,
            "error": str(e),
            "type": "workflow_error",
            "error_type": fields["error_type"],
            "error_class": type(e).__name__,
            **{k: v for k, v in fields.items() if k != "error_type"},
            **shown,
        }
        error_payload.update(run_named)
        yield _emit_sse_error(handler, error_payload)
        return

    # The user's plan refused the turn's computer, after the response had begun.
    # It reads as a 429 before it does: the quota service's words, and which
    # limit, for the client to say where that is lifted. It may be lifted, so
    # the turn can be tried again, but not at once.
    if (limit := _plan_refusal(e)) is not None:
        await scope.release_slot()
        fields = {
            "error_type": PLAN_LIMIT_ERROR_TYPE,
            "error_class": type(e).__name__,
            "limit_type": limit.get("type"),
        }
        if await _finalize_error(limit["message"], fields):
            return  # durable cancel won: no failure surface
        yield _emit_sse_error(
            handler,
            {
                "thread_id": thread_id,
                "error": limit["message"],
                "type": "workflow_error",
                **fields,
                "recovery": recovery,
                **run_named,
            },
        )
        return

    MAX_RETRIES = get_max_workflow_retries()

    # Release burst slot on error (setup errors before background task starts;
    # post-handoff this no-ops — the executor's terminal hooks own the release)
    await scope.release_slot()

    classification = classify_error(_classified(e))
    is_recoverable = classification["is_recoverable"]
    # A START that committed left this run as the thread's latest attempt,
    # which the client names on its next edit; a refused one left nothing.
    error_type = classification["error_type"]

    if is_recoverable:
        # v4: the retry count IS the attempt chain — this run's attempt_no,
        # durable and race-free (the Redis increment_retry_count counter is
        # gone). No handle means no run was started, and the client's resend
        # counts its own attempts, so 1 is only a display fallback here.
        retry_count = run_handle.attempt_no if run_handle else 1

        if retry_count > MAX_RETRIES:
            logger.error(
                f"[AGENT_CHAT] Max retries exceeded ({retry_count}/{MAX_RETRIES}) for "
                f"thread_id={thread_id}: {type(e).__name__}: {str(e)[:100]}"
            )

            error_msg = _error_text(
                e, f"Max retries exceeded ({retry_count}/{MAX_RETRIES}): "
            )

            if await _finalize_error(
                error_msg,
                {
                    "error_type": error_type,
                    "error_class": type(e).__name__,
                    "retry_count": retry_count,
                },
            ):
                return  # durable cancel won — no failure surface

            error_data = {
                "message": f"Turn failed after {MAX_RETRIES} retry attempts",
                "error_type": error_type,
                "error_class": type(e).__name__,
                "retry_count": retry_count,
                "max_retries": MAX_RETRIES,
                "thread_id": thread_id,
                "recovery": recovery,
                **run_named,
            }
            yield f"event: error\ndata: {json.dumps(error_data)}\n\n"
        else:
            logger.warning(
                f"[AGENT_CHAT] Recoverable error ({error_type}) for thread_id={thread_id} "
                f"(retry {retry_count}/{MAX_RETRIES}): "
                f"{type(e).__name__}: {str(e)[:100]}"
            )

            # v4: the run itself is terminal (error, retryable) — leaving it
            # in_progress would hold the thread's run slot with no executor.
            # The 1.4 /retry redesign starts attempt N+1 from this row.
            # Finalize BEFORE the retry SSE: a client disconnect while this
            # generator is suspended at the yield would otherwise strand the
            # run in_progress with no executor.
            if await _finalize_error(
                _error_text(e),
                {
                    "error_type": error_type,
                    "error_class": type(e).__name__,
                    "retryable": True,
                    "retry_count": retry_count,
                },
            ):
                return  # durable cancel won — cancelled, not retryable: no retry SSE

            retry_data = {
                "message": "Temporary error occurred, you can retry or resume the turn",
                "thread_id": thread_id,
                "auto_retry": True,
                "error_type": error_type,
                "error_class": type(e).__name__,
                "retry_count": retry_count,
                "max_retries": MAX_RETRIES,
                "recovery": recovery,
                **run_named,
            }
            yield f"event: retry\ndata: {json.dumps(retry_data)}\n\n"

    else:
        # Non-recoverable error
        logger.exception(f"[AGENT_ERROR] thread_id={thread_id}: {e}")

        error_type_label = _classify_non_recoverable_error_type(_classified(e))
        # The user's own machine not answering, or not able to run the turn, is
        # shown by the client in the user's terms, so it carries its own kind,
        # the connect code and which machine, as a failure mid-run does.
        machine_kind = await computer_failure(e, workspace_id=workspace_id)
        # error_type/error_class ride the row so replay can reconstruct the
        # terminal error event (the yield below happens after this finalize).
        if await _finalize_error(
            str(e),
            {
                "error_type": error_type_label,
                "error_class": type(e).__name__,
                **machine_kind,
            },
        ):
            return  # durable cancel won — no failure surface

        error_payload = {
            "thread_id": thread_id,
            "error": str(e),
            "type": "workflow_error",
            "error_type": error_type_label,
            "error_class": type(e).__name__,
            "recovery": recovery,
            **machine_kind,
            **run_named,
        }
        yield _emit_sse_error(handler, error_payload)
