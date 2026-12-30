"""Tests for ``handle_workflow_error`` terminal wiring (v4).

Pins the contract that both terminal branches (max-retries-exceeded and
non-recoverable) terminal-write the open run through
``RunCoordinator.finalize_run`` — and that a finalize failure or a
deterministic protocol conflict never suppresses the client-facing SSE
error. Without these tests a future refactor that drops the finalize call
would silently restore the original "in_progress forever" zombie after a
setup-error workflow dies.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from harness.core.sandbox.runtime import (
    SandboxHostUnavailableError,
    SandboxTransientError,
)

from src.server.handlers.chat import error_handling
from src.server.models.additional_context import SkillContext
from src.server.services.runs.admission import RunScope

# The scope routes releases through the definition site — patch it there.
RELEASE = "src.server.dependencies.usage_limits.release_burst_slot"


def _consume(agen):
    async def _drain():
        events = []
        async for event in agen:
            events.append(event)
        return events
    return _drain()


def _make_request(*, messages=(), checkpoint_id=None, hitl_response=None, additional_context=None):
    from src.server.models.chat import ChatMessage

    return SimpleNamespace(
        workspace_id="ws-1",
        locale=None,
        timezone=None,
        messages=[ChatMessage(**m) for m in messages],
        checkpoint_id=checkpoint_id,
        hitl_response=hitl_response,
        additional_context=additional_context,
    )


def _run_handle(attempt_no: int = 1):
    return SimpleNamespace(
        run_id="r-1",
        turn_index=4,
        attempt_no=attempt_no,
        finalized=False,
        workspace_id=None,
        user_id=None,
    )


def _scope(run_handle=None):
    scope = RunScope(user_id="u-1", burst_slot_id=None)
    if run_handle is not None:
        scope.attach_run(run_handle)
    return scope


def _handler():
    handler = MagicMock()
    handler.get_tool_usage.return_value = None
    handler._format_sse_event.side_effect = (
        lambda ev, data: f"event: {ev}\ndata: {data}\n\n"
    )
    return handler


@pytest.fixture
def coordinator():
    """Patch RunCoordinator.get_instance to return a recordable mock."""
    coord = AsyncMock()
    coord.finalize_run.return_value = SimpleNamespace(run={"status": "error"})
    with patch("src.server.services.runs.coordinator.RunCoordinator") as coord_cls:
        coord_cls.get_instance.return_value = coord
        yield coord


@pytest.mark.asyncio
async def test_max_retries_branch_finalizes_error(coordinator):
    # Recoverable error past MAX_RETRIES → terminal-writes the run as error
    # with the retry-limit message. v4: the retry count is the run's
    # attempt_no, so the branch is driven via run_handle.attempt_no > MAX_RETRIES.
    run_handle = _run_handle(attempt_no=99)
    err = ConnectionError("connection refused")

    with patch(RELEASE, new=AsyncMock()), \
         patch.object(error_handling, "get_max_workflow_retries", return_value=3):
        await _consume(error_handling.handle_workflow_error(
            e=err,
            thread_id="t-max-retry",
            user_id="u-1",
            workspace_id="ws-1",
            handler=_handler(),
            token_callback=None,
            scope=_scope(run_handle),
            start_time=0.0,
            request=_make_request(),
            is_byok=False,
        ))

    coordinator.finalize_run.assert_awaited_once()
    handle, outcome = coordinator.finalize_run.await_args.args
    assert handle is run_handle
    assert outcome.status == "error"
    assert "Max retries exceeded" in outcome.errors[0]
    assert "ConnectionError" in outcome.errors[0]


@pytest.mark.asyncio
async def test_non_recoverable_branch_finalizes_error(coordinator):
    # Non-recoverable error (AttributeError) → terminal-writes the run with
    # the error's message.
    err = AttributeError("'NoneType' has no attribute 'foo'")

    with patch(RELEASE, new=AsyncMock()), \
         patch.object(error_handling, "get_max_workflow_retries", return_value=3):
        await _consume(error_handling.handle_workflow_error(
            e=err,
            thread_id="t-non-recov",
            user_id="u-1",
            workspace_id="ws-1",
            handler=_handler(),
            token_callback=None,
            scope=_scope(_run_handle()),
            start_time=0.0,
            request=_make_request(),
            is_byok=False,
        ))

    coordinator.finalize_run.assert_awaited_once()
    _, outcome = coordinator.finalize_run.await_args.args
    assert outcome.status == "error"
    assert outcome.errors == ["'NoneType' has no attribute 'foo'"]
    # The run row keeps START's producer stamp; the merge must not touch it.
    assert "msg_type" not in outcome.metadata


@pytest.mark.asyncio
async def test_finalize_failure_does_not_break_error_flow(coordinator):
    # If the terminal write itself raises, the handler logs CRITICAL (the row
    # stays in_progress for recovery) but must still emit the SSE error event.
    coordinator.finalize_run.side_effect = RuntimeError("db down")

    err = AttributeError("boom")
    handler = _handler()

    with patch(RELEASE, new=AsyncMock()), \
         patch.object(error_handling, "get_max_workflow_retries", return_value=3):
        events = await _consume(error_handling.handle_workflow_error(
            e=err,
            thread_id="t-fail",
            user_id="u-1",
            workspace_id="ws-1",
            handler=handler,
            token_callback=None,
            scope=_scope(_run_handle()),
            start_time=0.0,
            request=_make_request(),
            is_byok=False,
        ))

    assert any(ev.startswith("event: error\n") for ev in events)


@pytest.mark.asyncio
async def test_external_id_conflict_branch_emits_conflict_and_skips_finalize(
    coordinator,
):
    # A cross-user (platform, external_id) create race surfaces as a clean SSE
    # error carrying error_type=external_id_conflict, and (like the admission-
    # conflict path) must NOT finalize anything as a turn failure.
    import json as _json

    from src.server.database.conversation import ExternalIdConflictError

    err = ExternalIdConflictError(platform="telegram", external_id="chat:42")

    with patch(RELEASE, new=AsyncMock()), \
         patch.object(error_handling, "get_max_workflow_retries", return_value=3):
        # handler=None takes the json.dumps SSE branch, easy to parse.
        events = await _consume(error_handling.handle_workflow_error(
            e=err,
            thread_id="t-ext",
            user_id="u-1",
            workspace_id="ws-1",
            handler=None,
            token_callback=None,
            scope=_scope(),
            start_time=0.0,
            request=_make_request(),
            is_byok=False,
        ))

    assert len(events) == 1
    assert events[0].startswith("event: error\n")
    payload = _json.loads(events[0].split("data: ", 1)[1].strip())
    assert payload["error_type"] == "external_id_conflict"
    assert payload["platform"] == "telegram"
    assert payload["external_id"] == "chat:42"
    # Deterministic protocol conflict — not a workflow failure.
    coordinator.finalize_run.assert_not_awaited()
    coordinator.fail_open_run.assert_not_awaited()


@pytest.mark.asyncio
async def test_query_conflict_branch_emits_turn_conflict_and_skips_finalize(
    coordinator,
):
    # The differing-content query collision (unfenced cross-instance race —
    # START rolled back) must surface as a structured turn_conflict SSE error,
    # never a 500 or a finalized turn failure.
    import json as _json

    from src.server.database.conversation import QueryConflictError

    err = QueryConflictError(
        thread_id="t-qc", turn_index=3, existing_content="other content"
    )

    with patch(RELEASE, new=AsyncMock()), \
         patch.object(error_handling, "get_max_workflow_retries", return_value=3):
        events = await _consume(error_handling.handle_workflow_error(
            e=err,
            thread_id="t-qc",
            user_id="u-1",
            workspace_id="ws-1",
            handler=None,
            token_callback=None,
            scope=_scope(),
            start_time=0.0,
            request=_make_request(),
            is_byok=False,
        ))

    assert len(events) == 1
    assert events[0].startswith("event: error\n")
    payload = _json.loads(events[0].split("data: ", 1)[1].strip())
    assert payload["error_type"] == "admission_conflict"
    assert payload["code"] == "turn_conflict"
    # The existing row's content must never leak into the SSE payload.
    assert "other content" not in events[0]
    coordinator.finalize_run.assert_not_awaited()
    coordinator.fail_open_run.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_fork_whose_branch_moved_is_refused_as_the_route_refuses_it(
    coordinator,
):
    # START refused before truncating anything, so nothing is finalized, and
    # the client gets the code and words of the route's own stale_fork 409.
    import json as _json

    from src.server.database.runs.lifecycle import StaleForkError
    from src.server.handlers.checkpoint_handler import stale_fork_detail

    with patch(RELEASE, new=AsyncMock()):
        events = await _consume(
            error_handling.handle_workflow_error(
                e=StaleForkError("t-sf", "cp-tip"),
                thread_id="t-sf",
                user_id="u-1",
                workspace_id="ws-1",
                handler=None,
                token_callback=None,
                scope=_scope(),
                start_time=0.0,
                request=_make_request(),
                is_byok=False,
            )
        )

    assert len(events) == 1
    payload = _json.loads(events[0].split("data: ", 1)[1].strip())
    assert payload["error_type"] == "admission_conflict"
    assert payload["code"] == "stale_fork"
    assert payload["error"] == stale_fork_detail()["message"]
    coordinator.finalize_run.assert_not_awaited()
    coordinator.fail_open_run.assert_not_awaited()


# --- Which recovery a failure names, and what the failed run row records ---


def _frames(events):
    import json as _json

    frames = []
    for ev in events:
        head, data = ev.split("\ndata: ", 1)
        frames.append((head.removeprefix("event: "), _json.loads(data.strip())))
    return frames


async def _fail(err, *, scope, request):
    with patch(RELEASE, new=AsyncMock()), \
         patch.object(error_handling, "get_max_workflow_retries", return_value=3):
        return _frames(await _consume(error_handling.handle_workflow_error(
            e=err,
            thread_id="t-1",
            user_id="u-1",
            workspace_id="ws-1",
            handler=None,
            token_callback=None,
            scope=scope,
            start_time=0.0,
            request=request,
            is_byok=False,
        )))


_SEND = {"messages": [{"role": "user", "content": "what moved NVDA?"}]}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "request_kwargs, pending, recovery",
    [
        # A send runs on the thread's latest checkpoint, as its re-run will.
        (_SEND, {"checkpoint_id": None}, "retry"),
        # An edit keeps its fork base: the thread's newest checkpoint is
        # still the old branch's tip.
        ({**_SEND, "checkpoint_id": "cp-base"}, {"checkpoint_id": "cp-base"}, "retry"),
        # A regenerate keeps its fork base for the same reason, and has no
        # message to run again.
        ({"checkpoint_id": "cp-1"}, {"checkpoint_id": "cp-1", "replay": True}, "retry"),
        # A resume's answers are the client's to send again.
        (
            {**_SEND, "hitl_response": {"i-1": {"decision": "approve"}}},
            {"resend": True},
            "resend",
        ),
        # Context sent beside the text is kept by no row: a retry brings it.
        (
            {**_SEND, "additional_context": [SkillContext(name="dcf-model")]},
            {"checkpoint_id": None, "context": True},
            "retry",
        ),
        # The query row keeps one text: anything more is only the client's.
        (
            {"messages": [
                {"role": "system", "content": "Answer briefly."},
                {"role": "user", "content": "what moved NVDA?"},
            ]},
            {"resend": True},
            "resend",
        ),
        (
            {"messages": [{"role": "user", "content": [
                {"type": "text", "text": "what is in this chart?"},
                {"type": "image", "image_url": "data:image/png;base64,iVBORw0KGgo="},
            ]}]},
            {"resend": True},
            "resend",
        ),
    ],
    ids=["send", "edit", "regenerate", "hitl-resume", "context", "history", "image-part"],
)
async def test_pre_graph_failure_records_pending_input_on_the_run(
    coordinator, request_kwargs, pending, recovery
):
    frames = await _fail(
        ConnectionError("connection refused"),
        scope=_scope(_run_handle()),
        request=_make_request(**request_kwargs),
    )

    _, outcome = coordinator.finalize_run.await_args.args
    assert outcome.metadata.get("pending_input") == pending
    assert [(name, data["recovery"]) for name, data in frames] == [("retry", recovery)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "err, attempt_no, event",
    [
        (ConnectionError("connection refused"), 1, "retry"),
        (ConnectionError("connection refused"), 99, "error"),
        (AttributeError("boom"), 1, "error"),
    ],
    ids=["recoverable", "retries-exhausted", "non-recoverable"],
)
async def test_failure_of_a_started_run_names_retry(
    coordinator, err, attempt_no, event
):
    frames = await _fail(
        err, scope=_scope(_run_handle(attempt_no)), request=_make_request(**_SEND)
    )

    assert frames[0][1]["turn_index"] == 4
    # The frame names the run, which is now the thread's latest attempt.
    assert [(name, data["recovery"], data.get("run_id")) for name, data in frames] == [
        (event, "retry", "r-1")
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "err, event",
    [(ConnectionError("connection refused"), "retry"), (AttributeError("boom"), "error")],
    ids=["recoverable", "non-recoverable"],
)
async def test_failure_before_any_run_names_resend(coordinator, err, event):
    # No run row exists for /retry to chain onto: the client sends again.
    frames = await _fail(err, scope=_scope(), request=_make_request(**_SEND))

    assert [(name, data["recovery"], data.get("run_id")) for name, data in frames] == [
        (event, "resend", None)
    ]
    coordinator.finalize_run.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("started", [False, True], ids=["before-start", "after-start"])
async def test_an_admission_refusal_names_a_run_only_when_one_started(coordinator, started):
    # A refusal after START cancels a run that stays the thread's latest
    # attempt; one before START left nothing to name.
    from fastapi import HTTPException

    from src.server.handlers.chat.admission_gate import admission_conflict_detail

    frames = await _fail(
        HTTPException(status_code=409, detail=admission_conflict_detail("running")),
        scope=_scope(_run_handle() if started else None),
        request=_make_request(**_SEND),
    )

    assert [(name, data["code"], data.get("run_id")) for name, data in frames] == [
        ("error", "running", "r-1" if started else None)
    ]


@pytest.mark.asyncio
async def test_another_members_refusal_names_the_member_on_the_frame(coordinator):
    # The composer says whose turn holds the send, from the frame alone.
    from fastapi import HTTPException

    member = {"user_id": "u-maya", "name": "Maya Okafor"}
    detail = {"code": "another_member", "message": "Maya Okafor's turn is running", "member": member}
    frames = await _fail(
        HTTPException(status_code=409, detail=detail),
        scope=_scope(None),
        request=_make_request(**_SEND),
    )

    assert [(name, data["code"], data.get("member")) for name, data in frames] == [
        ("error", "another_member", member)
    ]


@pytest.mark.asyncio
async def test_a_stale_retry_names_the_run_that_replaced_it_on_the_frame(coordinator):
    from src.server.services.runs.admission import stale_retry

    latest = {"conversation_response_id": "r-newer", "status": "completed"}
    frames = await _fail(
        stale_retry(latest), scope=_scope(None), request=_make_request(**_SEND)
    )

    assert [
        (name, data["code"], data.get("latest_run_id"), data.get("latest_status"))
        for name, data in frames
    ] == [("error", "stale_retry", "r-newer", "completed")]


_FIND_KEY = "src.server.database.runs.lifecycle.find_run_by_request_key"
_FIRST_COPY = {
    "conversation_response_id": "r-first",
    "conversation_thread_id": "t-1",
    "status": "in_progress",
}


def _refusals():
    from fastapi import HTTPException

    from src.server.database.runs.lifecycle import StaleForkError
    from src.server.handlers.chat.admission_gate import admission_conflict_detail
    from src.server.services.writer_guard import WriterGuardUnavailable

    return [
        pytest.param(
            HTTPException(status_code=409, detail=admission_conflict_detail("running")),
            "running",
            id="running",
        ),
        pytest.param(StaleForkError("t-1", "cp-tip"), "stale_fork", id="stale-fork"),
        pytest.param(
            WriterGuardUnavailable("advisory lock contended"),
            "writer_capacity",
            id="writer-capacity",
        ),
    ]


def _keyed_send():
    request = _make_request(**_SEND)
    request.request_key = "8c1d2e3f-4a5b-4c6d-8e7f-90a1b2c3d4e5"
    return request


@pytest.mark.asyncio
@pytest.mark.parametrize("err, code", _refusals())
async def test_a_refused_retransmit_reconnects_to_its_first_copy(
    coordinator, err, code
):
    # The first copy started on another worker after this copy's probe and
    # now holds what refused it; the key names that run.
    find = AsyncMock(return_value=_FIRST_COPY)
    with (
        patch(_FIND_KEY, find),
        patch.object(
            error_handling.qr_db, "get_thread_owner_id", AsyncMock(return_value="u-1")
        ),
    ):
        frames = await _fail(err, scope=_scope(), request=_keyed_send())

    assert [
        (name, data["code"], data.get("run_id"), data.get("steered", "absent"))
        for name, data in frames
    ] == [("error", "duplicate_request", "r-first", "absent")]
    assert frames[0][1]["retryable"] is False
    coordinator.finalize_run.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_refused_resend_of_a_steered_send_reconnects_to_its_turn(
    coordinator,
):
    # The first copy went into the running turn as a steer: no run row holds
    # its key, the steer job names the turn that took it.
    from fastapi import HTTPException

    from src.server.handlers.chat.admission_gate import admission_conflict_detail

    request = _keyed_send()
    job = {
        "id": "job-1",
        "status": "pending",
        "run_id": "r-first",
        "payload": {"request_key": request.request_key, "steered_run_id": "r-first"},
    }
    with (
        patch(
            "src.server.database.runs.steers.get_steer_job",
            AsyncMock(return_value=job),
            create=True,
        ),
        patch(_FIND_KEY, AsyncMock(return_value=None)),
        patch(
            "src.server.database.runs.lifecycle.get_run",
            AsyncMock(return_value=_FIRST_COPY),
        ),
        patch.object(
            error_handling.qr_db, "get_thread_owner_id", AsyncMock(return_value="u-1")
        ),
    ):
        frames = await _fail(
            HTTPException(status_code=409, detail=admission_conflict_detail("running")),
            scope=_scope(),
            request=request,
        )

    # Marked steered: the turn is another message's, not one to retry.
    assert [
        (name, data["code"], data.get("run_id"), data.get("steered"))
        for name, data in frames
    ] == [("error", "duplicate_request", "r-first", True)]


@pytest.mark.asyncio
@pytest.mark.parametrize("err, code", _refusals())
async def test_a_refusal_whose_key_ran_nowhere_stands(coordinator, err, code):
    find = AsyncMock(return_value=None)
    with patch(_FIND_KEY, find):
        frames = await _fail(err, scope=_scope(), request=_keyed_send())

    assert [(name, data["code"]) for name, data in frames] == [("error", code)]
    find.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_refusal_after_start_reads_no_key(coordinator):
    # This request's own row holds the key once its START committed.
    from fastapi import HTTPException

    from src.server.handlers.chat.admission_gate import admission_conflict_detail

    find = AsyncMock(return_value=_FIRST_COPY)
    with patch(_FIND_KEY, find):
        frames = await _fail(
            HTTPException(status_code=409, detail=admission_conflict_detail("running")),
            scope=_scope(_run_handle()),
            request=_keyed_send(),
        )

    assert [(name, data["code"]) for name, data in frames] == [("error", "running")]
    find.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "err", [ConnectionError("stream read failed"), AttributeError("boom")]
)
async def test_reader_failure_after_handoff_emits_nothing(coordinator, err):
    # The executor holds the run and writes its end; a frame here would fail
    # a turn that is still running instead of letting the client reconnect.
    scope = _scope(_run_handle())
    scope.transfer_to_executor()

    frames = await _fail(err, scope=scope, request=_make_request(**_SEND))

    assert frames == []
    coordinator.finalize_run.assert_not_awaited()


# --- The HTTP body ends at the failure frame ---


async def _turn(*frames, raises):
    for frame in frames:
        yield frame
    raise raises


@pytest.mark.asyncio
@pytest.mark.parametrize("event", ["retry", "error"])
async def test_http_body_ends_cleanly_after_the_failure_frame(event):
    # The turn re-raises for in-process drainers; over HTTP that abort would
    # leave a proxied client waiting on a turn that is already over.
    frame = f'event: {event}\ndata: {{"recovery": "retry"}}\n\n'
    stream = _turn("event: metadata\ndata: {}\n\n", frame, raises=ConnectionError())

    events = await _consume(error_handling.end_after_failure_frame(stream))

    assert events[-1] == frame


@pytest.mark.asyncio
async def test_http_body_still_aborts_on_a_failure_with_no_frame():
    stream = _turn("event: message_chunk\ndata: {}\n\n", raises=ConnectionError())

    with pytest.raises(ConnectionError):
        await _consume(error_handling.end_after_failure_frame(stream))


@pytest.mark.asyncio
async def test_a_policy_refusal_ends_the_turn_with_no_recovery(coordinator):
    """A retry or resend meets the same refusal while the policy stands, so
    the frame names no ``recovery`` and the client offers neither."""
    import json

    from src.server.services.policy import OWN_MACHINES, policy_denied

    err = policy_denied(OWN_MACHINES, "Your own machines cannot be used.", "organization", status_code=403)
    with patch(RELEASE, new=AsyncMock()):
        events = await _consume(error_handling.handle_workflow_error(
            e=err,
            thread_id="t-policy",
            user_id="u-1",
            workspace_id="ws-1",
            handler=None,
            token_callback=None,
            scope=_scope(_run_handle()),
            start_time=0.0,
            request=_make_request(),
            is_byok=False,
        ))
    assert len(events) == 1 and events[0].startswith("event: error\n")
    payload = json.loads(events[0].split("data: ", 1)[1])
    assert "recovery" not in payload
    assert payload["error_type"] == "policy_denied"
    assert payload["rule"] == OWN_MACHINES
    assert payload["error"] == "Your own machines cannot be used."
    coordinator.finalize_run.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_suspended_account_ends_the_turn_with_its_own_frame(coordinator):
    """Refused at acquire for a computer started before the suspension: as
    lasting as a policy refusal, so no ``recovery`` either, and its own type."""
    import json

    from src.server.services.account_contract import Account, Org
    from src.server.services.account import Standing

    suspended = Account(org=Org("o-1", "Acme", suspended=True))
    err = Standing(suspended, suspended).refusal()
    with patch(RELEASE, new=AsyncMock()):
        events = await _consume(error_handling.handle_workflow_error(
            e=err,
            thread_id="t-suspended",
            user_id="u-1",
            workspace_id="ws-1",
            handler=None,
            token_callback=None,
            scope=_scope(_run_handle()),
            start_time=0.0,
            request=_make_request(),
            is_byok=False,
        ))
    assert len(events) == 1 and events[0].startswith("event: error\n")
    payload = json.loads(events[0].split("data: ", 1)[1])
    assert "recovery" not in payload
    assert payload["error_type"] == "account_suspended"
    assert payload["organization"] == "Acme"
    assert payload["error"] == str(err)
    assert "rule" not in payload and "set_by" not in payload
    coordinator.finalize_run.assert_awaited_once()


def _unavailable(cause: Exception, *, starting: bool):
    from src.server.contracts.computer_errors import ComputerUnavailableError

    try:
        raise ComputerUnavailableError(starting=starting) from cause
    except ComputerUnavailableError as e:
        return e


async def _finalized_text(coordinator, err, attempt_no=1):
    with patch(RELEASE, new=AsyncMock()), \
         patch.object(error_handling, "get_max_workflow_retries", return_value=3):
        frames = _frames(await _consume(error_handling.handle_workflow_error(
            e=err, thread_id="t-1", user_id="u-1", workspace_id="ws-1",
            handler=None, token_callback=None,
            scope=_scope(_run_handle(attempt_no)), start_time=0.0,
            request=_make_request(**_SEND), is_byok=False,
        )))
    _, outcome = coordinator.finalize_run.await_args.args
    return frames, outcome.errors[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("attempt_no", [1, 99])
async def test_a_computer_still_starting_is_kept_in_plain_words(coordinator, attempt_no):
    # A shared workspace's second turn waiting on the first one's start:
    # retried as the lock timeout always was, kept as the person reads it.
    from src.server.contracts.computer_errors import MachineLockTimeout

    err = _unavailable(MachineLockTimeout("Timeout acquiring lock for computer c-1 after 60.0s"), starting=True)
    frames, text = await _finalized_text(coordinator, err, attempt_no)

    assert text == "This workspace's computer is still starting. Try again in a moment."
    assert frames[0][0] == ("retry" if attempt_no == 1 else "error")


@pytest.mark.asyncio
async def test_a_computer_that_could_not_start_is_kept_in_plain_words(coordinator):
    err = _unavailable(RuntimeError("Failed to create sandbox: Cannot connect to host 127.0.0.1:9"), starting=False)
    frames, text = await _finalized_text(coordinator, err)

    assert text == "This workspace's computer couldn't be started. Try again in a moment."
    assert [(name, data["error"], data["error_type"]) for name, data in frames] == [
        ("error", text, "workflow_error")
    ]


def _machine_asleep(wrap):
    """A setup failure whose cause is the user's own machine not answering."""
    try:
        raise SSHConnectError("timeout", "Work Mac did not answer in time.")
    except SSHConnectError as e:
        try:
            raise wrap(e) from e
        except Exception as wrapped:
            return wrapped


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "wrap",
    [
        lambda e: SandboxHostUnavailableError("sb-1", e.for_owner),
        # Its words would read as a connection blip the client resends at once.
        lambda e: SandboxTransientError(f"connection lost: {e}"),
    ],
    ids=["host_unavailable", "transient"],
)
async def test_a_machine_that_did_not_answer_ends_the_turn_with_its_code(coordinator, wrap):
    """No immediate resend: a sleeping machine is no likelier to answer it.
    The frame and the row both name the kind and the connect code, which an
    automation's settlement reads off the row."""
    frames = await _fail(
        _machine_asleep(wrap), scope=_scope(_run_handle()), request=_make_request(**_SEND)
    )

    ((name, data),) = frames
    assert name == "error"
    assert data["recovery"] == "retry"
    assert (data["error_kind"], data["error_code"]) == ("computer_unreachable", "timeout")
    assert data["error_type"] == "workspace_unavailable"
    _, outcome = coordinator.finalize_run.await_args.args
    assert outcome.metadata["error_kind"] == "computer_unreachable"
    assert outcome.metadata["error_code"] == "timeout"


@pytest.mark.asyncio
async def test_a_machine_that_did_not_answer_names_its_computer(coordinator):
    """The card names the machine to wake from these, on the live frame and
    on the row a reload words it by."""
    computer = {"computer_id": "c-mac", "name": "Work Mac"}
    with patch(
        "src.server.database.computer.get_computer_for_workspace",
        new=AsyncMock(return_value=computer),
    ) as looked_up:
        frames = await _fail(
            _machine_asleep(lambda e: SandboxHostUnavailableError("sb-1", e.for_owner)),
            scope=_scope(_run_handle()),
            request=_make_request(**_SEND),
        )

    looked_up.assert_awaited_once_with("ws-1")
    ((_, data),) = frames
    assert (data["computer_id"], data["computer_name"]) == ("c-mac", "Work Mac")
    _, outcome = coordinator.finalize_run.await_args.args
    assert outcome.metadata["computer_id"] == "c-mac"
    assert outcome.metadata["computer_name"] == "Work Mac"


@pytest.mark.asyncio
async def test_a_machine_python_could_not_be_set_up_on_names_itself(coordinator):
    """It answered, so no card asks to wake it: the frame and the row a reload
    reads carry the kind, the machine and the sentence saying why, and nothing
    is retried by itself."""
    reason = "Couldn't download Python from github.com. Try another network."
    computer = {"computer_id": "c-mac", "name": "Work Mac"}
    try:
        raise SSHConnectError("install_failed", reason)
    except SSHConnectError as e:
        try:
            raise SandboxTransientError(str(e)) from e
        except SandboxTransientError as wrapped:
            failed = wrapped
    with patch(
        "src.server.database.computer.get_computer_for_workspace",
        new=AsyncMock(return_value=computer),
    ):
        frames = await _fail(
            failed, scope=_scope(_run_handle()), request=_make_request(**_SEND)
        )

    ((name, data),) = frames
    assert name == "error"
    assert data["error"] == reason
    said = {
        "error_kind": "computer_not_ready",
        "error_code": "install_failed",
        "computer_id": "c-mac",
        "computer_name": "Work Mac",
    }
    assert said.items() <= data.items()
    _, outcome = coordinator.finalize_run.await_args.args
    assert said.items() <= outcome.metadata.items()


@pytest.mark.asyncio
async def test_a_machine_that_answered_and_refused_carries_no_unreachable_kind(coordinator):
    frames = await _fail(
        SSHConnectError("auth_failed", "Work Mac refused the key."),
        scope=_scope(_run_handle()),
        request=_make_request(**_SEND),
    )

    ((_, data),) = frames
    assert "error_kind" not in data


@pytest.mark.asyncio
async def test_the_tunnel_gateway_down_is_a_service_error_retried_as_before(coordinator):
    """Our gateway not answering is no word on the user's machine: the turn
    is retried like any blip of ours, never ended as their computer."""
    try:
        raise SSHConnectError("gateway_unreachable", "The tunnel is not answering.")
    except SSHConnectError as e:
        try:
            raise SandboxTransientError(str(e)) from e
        except SandboxTransientError as wrapped:
            gateway_down = wrapped

    frames = await _fail(
        gateway_down, scope=_scope(_run_handle()), request=_make_request(**_SEND)
    )

    ((name, data),) = frames
    assert name == "retry"
    assert "error_kind" not in data
    _, outcome = coordinator.finalize_run.await_args.args
    assert "error_kind" not in outcome.metadata
