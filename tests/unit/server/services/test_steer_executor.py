"""The steer executor: what a steer no live turn read becomes.

A chat gateway resubmits what its run missed, so its row is returned rather
than answered twice. A web or MarketView steer becomes a turn of its own,
under the surface it was sent from, carrying ``steer_job_id`` so START claims
the row. After an error, a user steer waits for the user's next move.
"""

from __future__ import annotations

import time
from contextlib import ExitStack
from unittest.mock import AsyncMock, patch

import pytest

from src.server.contracts.status import WAITED_STEER_KEY
from src.server.services.report_back import steer_executor
from src.server.services.report_back.notify_turn import TURN_ROOM_WAIT_S

_OUTBOX = "src.server.database.runs.outbox"
_PARKING = "src.server.database.runs.notification_parking"
_OUTBOX_ALERTS = "src.server.database.runs.outbox_alerts"
_STEERS = "src.server.database.runs.steers"
_RUNS = "src.server.database.runs.lifecycle"
_NOTIFY = "src.server.services.report_back.notify_turn"

THREAD_ID = "t-1"
JOB_ID = "job-1"
CARD = {
    "type": "widget",
    "widget_type": "chat.mcp_app",
    "widget_id": "w1",
    "label": "Draw",
    "text": "<widget-context>picked 2024</widget-context>",
    "data": {},
    "captured_at": None,
    "description": None,
}


def _job(attempts: int = 1) -> dict:
    return {
        "hook_outbox_id": JOB_ID,
        "attempts": attempts,
        "idempotency_key": "steer:key-1",
        "conversation_thread_id": THREAD_ID,
    }


def _row(payload: dict, attempts: int = 1) -> dict:
    return {
        "id": JOB_ID,
        "status": "claimed",
        "attempts": attempts,
        "run_id": "run-ended",
        "payload": payload,
    }


def _payload(**over) -> dict:
    return {
        "target": "thread",
        "sender": "user",
        "content": "also cover bonds",
        "user_id": "u-1",
        "workspace_id": "ws-1",
        "platform": "web",
        "chat_app": False,
        "request_key": "rk-1",
        **over,
    }


async def _execute(
    payload: dict, *, latest_status: str = "completed", post=None, away: bool = False
):
    mocks = {
        "finish": AsyncMock(return_value=True),
        "defer": AsyncMock(return_value="pending"),
        "post": post or AsyncMock(return_value=("dispatched", "run-new")),
        "park": AsyncMock(return_value=False),
        "away": AsyncMock(return_value=away),
    }
    with ExitStack() as stack:
        enter = stack.enter_context
        enter(patch(f"{_STEERS}.get_steer_job", AsyncMock(return_value=_row(payload))))
        enter(patch(f"{_STEERS}.finish_claimed_steer", mocks["finish"]))
        enter(patch(f"{_PARKING}.defer_claimed_job", mocks["defer"]))
        enter(patch(f"{_OUTBOX}.extend_job_lease", AsyncMock(return_value=True)))
        enter(
            patch(
                f"{_RUNS}.get_latest_attempt",
                AsyncMock(return_value={"status": latest_status}),
            )
        )
        enter(patch(f"{_RUNS}.get_run", AsyncMock(return_value={"id": "run-new"})))
        enter(patch(f"{_NOTIFY}.park_while_thread_busy", mocks["park"]))
        enter(patch(f"{_NOTIFY}.park_while_computer_away", mocks["away"]))
        enter(patch(f"{_NOTIFY}.post_notification_turn", mocks["post"]))
        await steer_executor.execute_steer(_job())
    return mocks


@pytest.mark.asyncio
async def test_a_chat_app_steer_is_returned_not_answered():
    mocks = await _execute(_payload(platform="telegram", chat_app=True))

    mocks["post"].assert_not_awaited()
    mocks["finish"].assert_awaited_once_with(
        JOB_ID,
        attempts=1,
        outcome="returned",
        patch={"returned_run_id": "run-ended"},
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["web", "market_view:AAPL"])
async def test_a_user_steer_becomes_its_own_turn_under_its_surface(platform):
    mocks = await _execute(_payload(platform=platform))

    body = mocks["post"].await_args.kwargs["body"]
    assert body["messages"] == [{"role": "user", "content": "also cover bonds"}]
    assert body["platform"] == platform
    assert body["steer_job_id"] == JOB_ID
    assert body["request_key"] == "rk-1"
    assert mocks["post"].await_args.kwargs["user_id"] == "u-1"
    # START committed the run, so the row closes as that turn.
    mocks["finish"].assert_awaited_once_with(
        JOB_ID,
        attempts=1,
        outcome="turn",
        patch={"dispatched_run_id": "run-new"},
    )


@pytest.mark.asyncio
async def test_a_user_steer_that_becomes_its_own_turn_keeps_its_device():
    """A phone user's unread steer is still answered for the phone."""
    mocks = await _execute(_payload(device="phone"))

    assert mocks["post"].await_args.kwargs["body"]["device"] == "phone"


@pytest.mark.asyncio
async def test_a_user_steer_that_becomes_its_own_turn_keeps_its_cards():
    from src.server.models.chat import ChatRequest
    from src.server.utils.widget_context import parse_widget_contexts

    mocks = await _execute(_payload(request_key=None, widget_contexts=[CARD]))

    request = ChatRequest(**mocks["post"].await_args.kwargs["body"])
    (card,) = parse_widget_contexts(request.additional_context)
    assert card.text == CARD["text"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("minutes", "waits", "late"), [(45, True, True), (2, True, False), (45, False, False)]
)
async def test_a_message_that_waited_behind_one_for_a_computer_says_how_old_it_is(
    minutes, waits, late
):
    """Queued behind a long turn that ran, it is as fresh as any queued one."""
    note = {"type": "directive", "content": "margins.csv"}
    mocks = await _execute(_payload(
        timestamp=time.time() - minutes * 60, own_turn={"additional_context": [note]},
        # The outbox's own count of claims given back, on any queued message.
        **({WAITED_STEER_KEY: True} if waits else {"waited": 3}),
    ))

    body = mocks["post"].await_args.kwargs["body"]
    own, *told = body["additional_context"]
    assert own == note and len(told) == int(late)
    if late:
        assert "message waited 45 min" in told[0]["content"] and told[0]["this_try"]


@pytest.mark.asyncio
async def test_a_user_steer_without_a_key_gets_one_stable_per_job():
    """A re-post after a lost answer must dedup on the same key."""
    mocks = await _execute(_payload(request_key=None))

    body = mocks["post"].await_args.kwargs["body"]
    assert body["request_key"] == steer_executor.steer_request_key(JOB_ID)


@pytest.mark.asyncio
async def test_a_user_steer_after_an_error_waits_for_the_users_next_move():
    """A turn of its own would fail the same way and make Retry stale."""
    mocks = await _execute(_payload(), latest_status="error")

    mocks["defer"].assert_awaited_once()
    mocks["post"].assert_not_awaited()
    mocks["park"].assert_not_awaited()
    mocks["finish"].assert_not_awaited()


@pytest.mark.asyncio
async def test_a_turn_that_took_the_steer_first_leaves_the_row_alone():
    """START refused the executor's turn: a live turn's hold owns the row."""
    mocks = await _execute(
        _payload(), post=AsyncMock(return_value=("taken", None))
    )

    mocks["finish"].assert_not_awaited()
    mocks["defer"].assert_not_awaited()


@pytest.mark.asyncio
async def test_a_busy_cap_at_the_ceiling_settles_through_the_defer():
    """The executor parks as always; at the attempts ceiling the defer itself
    settles the row per sender (``outbox._exhaust_steers``), so no outcome is
    written here."""
    post = AsyncMock(return_value=("cap", None))
    mocks = await _execute(_payload(), post=post)

    mocks["defer"].assert_awaited_once()
    mocks["finish"].assert_not_awaited()


@pytest.mark.asyncio
async def test_no_room_for_another_claude_code_turn_asks_again_by_the_clock():
    """Room opens as turns on other threads end: reparked, the safety net
    would hand it straight back and spend its attempts."""
    room = AsyncMock(return_value=True)
    post = AsyncMock(return_value=("full", None))
    with patch(f"{_OUTBOX_ALERTS}.wait_for_room", room):
        mocks = await _execute(_payload(), post=post)

    assert post.await_args.kwargs["room_fails_fast"]
    room.assert_awaited_once_with(JOB_ID, attempts=1, wait_s=TURN_ROOM_WAIT_S)
    mocks["defer"].assert_not_awaited()
    mocks["finish"].assert_not_awaited()


@pytest.mark.asyncio
async def test_the_exhaust_followup_hands_a_task_steer_to_its_refresh():
    job = {"hook_outbox_id": JOB_ID, "payload": {"target": "task", "task_run_id": "tr-1"}}
    refresh = AsyncMock()
    with patch(
        "src.server.services.report_back.task_steer.refresh_exhausted", refresh
    ):
        await steer_executor._on_exhausted(job)

    refresh.assert_awaited_once_with(job)


@pytest.mark.asyncio
async def test_another_agents_steer_waits_for_an_asleep_machine():
    """Its turn is nobody's to watch, so it parks for the user's machine
    rather than fail at its connect."""
    payload = _payload(sender="chief_of_staff", origin={"id": "home-1"})
    mocks = await _execute(payload, away=True)

    mocks["post"].assert_not_awaited()
    mocks["finish"].assert_not_awaited()
    assert mocks["away"].await_args.kwargs["workspace_id"] == "ws-1"


@pytest.mark.asyncio
async def test_the_users_own_steer_is_posted_for_them_to_see():
    mocks = await _execute(_payload(), away=True)

    mocks["away"].assert_not_awaited()
    mocks["post"].assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("named", ["deepseek-flash", None])
async def test_a_hand_off_no_turn_read_starts_its_turn_on_the_model_it_named(named):
    """The thread's model may have changed since the hand-off was admitted
    into a turn on its model; an unnamed one runs the thread's own."""
    extra = {"llm_model": named} if named else {}
    payload = _payload(sender="chief_of_staff", origin={"id": "home-1"}, **extra)
    mocks = await _execute(payload)

    body = mocks["post"].await_args.kwargs["body"]
    assert body.get("llm_model") == named


@pytest.mark.asyncio
async def test_a_message_queued_for_the_next_turn_is_sent_as_it_was_written():
    """Its model, files and cards go with it, where a steer keeps its cards alone."""
    files = [{"type": "file", "attachment_id": "a-1", "description": "q3.csv"}, CARD]
    mocks = await _execute(
        _payload(
            widget_contexts=[CARD],
            own_turn={"llm_model": "m-1", "additional_context": files, "locale": "en-US"},
        )
    )

    body = mocks["post"].await_args.kwargs["body"]
    assert body["llm_model"] == "m-1"
    assert body["additional_context"] == files
    assert body["locale"] == "en-US"
    assert body["steer_job_id"] == JOB_ID


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "own_turn, outcome, kept",
    [({"locale": "en-US"}, "drop", True), ({"locale": "en-US"}, "deleted", False), (None, "drop", False)],
)
async def test_a_refused_turn_keeps_only_a_message_the_tray_lists(own_turn, outcome, kept):
    mocks = await _execute(
        _payload(**({"own_turn": own_turn} if own_turn else {})),
        post=AsyncMock(return_value=(outcome, None)),
    )

    assert [c.kwargs["max_attempts"] for c in mocks["defer"].await_args_list] == [0] * kept
    assert mocks["finish"].await_count == int(not kept)
