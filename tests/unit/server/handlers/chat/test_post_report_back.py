"""Outcome classification for ``_post_report_back``.

Maps the HTTP result of the report-back POST to ``(outcome, run_id)``:
2xx -> dispatched; 404 -> deleted (discard queue); other permanent 4xx -> drop;
409/402/403/429/5xx/network error -> retry with backoff; busy-wait cap -> cap.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.services import automation_delivery
from src.server.services.automation_delivery import Delivery, Target
from src.server.services.report_back.handoff import executor, leases, requested_from

_ORIGIN = {
    "analyst_workspace_id": "ws-ptc",
    "ptc_workspace_id": "ws-ptc",
    "home_workspace_id": "ws-cos",
    "user_id": "u-1",
}


class _FakeResp:
    """Async-context-manager HTTP response with a fixed status + body."""

    def __init__(self, status, *, json_data=None, json_raises=False, text_data=""):
        self.status = status
        self._json_data = json_data
        self._json_raises = json_raises
        self._text_data = text_data

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self):
        if self._json_raises:
            raise ValueError("response was not json")
        return self._json_data or {}

    async def text(self):
        return self._text_data


class _FakeSession:
    """Async-context-manager session that returns queued steps per ``post``.

    ``_post_report_back`` opens a fresh ``ClientSession`` each retry, so patching
    ``aiohttp.ClientSession`` to always return this one instance lets a single
    step list drive the whole retry loop. A step that is an Exception is raised
    from ``post`` to simulate a network failure.
    """

    def __init__(self, steps):
        self._steps = list(steps)
        self.post_calls = 0
        self.last_json = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def post(self, *args, **kwargs):
        self.post_calls += 1
        self.last_json = kwargs.get("json")
        step = self._steps.pop(0)
        if isinstance(step, Exception):
            raise step
        return step


def _patch_session(steps):
    session = _FakeSession(steps)
    return session, patch("aiohttp.ClientSession", MagicMock(return_value=session))


def _owed(
    final_status="completed", origin=_ORIGIN, *, run_id=None
) -> executor.OwedAnalystReport:
    return executor.OwedAnalystReport(
        origin=origin,
        dispatcher_thread_id="cos-1",
        analyst_thread_id="ptc-1",
        final_status=final_status,
        run_id=run_id,
    )


async def _run(
    steps, final_status="completed", origin=_ORIGIN, *, run_id=None, **kwargs,
):
    """Drive _post_report_back over ``steps`` with sleeps stubbed out."""
    session, sess_patch = _patch_session(steps)
    owed = _owed(final_status, origin, run_id=run_id)
    with (
        sess_patch,
        patch("asyncio.sleep", new=AsyncMock()),
        patch("src.server.database.runs.lifecycle.get_run", new=AsyncMock(return_value=None)),
    ):
        outcome = await executor._post_report_back(None, owed, **kwargs)
    return outcome, session


@pytest.mark.asyncio
async def test_2xx_returns_dispatched_with_run_id():
    outcome, session = await _run([_FakeResp(200, json_data={"run_id": "rid-1"})])
    assert outcome == ("dispatched", "rid-1")
    assert session.post_calls == 1


@pytest.mark.asyncio
async def test_2xx_without_parseable_run_id_dispatches_with_none():
    """A 2xx whose body isn't JSON still dispatches; run_id is just None."""
    outcome, _ = await _run([_FakeResp(201, json_raises=True)])
    assert outcome == ("dispatched", None)


@pytest.mark.asyncio
async def test_404_returns_deleted():
    """Chief of Staff thread gone -> caller discards the whole queue."""
    outcome, session = await _run([_FakeResp(404, text_data="not found")])
    assert outcome == ("deleted", None)
    assert session.post_calls == 1


@pytest.mark.parametrize("status", [400, 422])
@pytest.mark.asyncio
async def test_permanent_4xx_returns_drop_without_retry(status):
    """A non-404, non-gate 4xx won't change on retry -> drop this member."""
    outcome, session = await _run([_FakeResp(status, text_data="permanent")])
    assert outcome == ("drop", None)
    assert session.post_calls == 1


@pytest.mark.parametrize(
    "first_step",
    [
        pytest.param(_FakeResp(409, text_data="busy"), id="409-busy"),
        pytest.param(_FakeResp(402, text_data="payment"), id="402-payment-gate"),
        pytest.param(_FakeResp(403, text_data="no_provider"), id="403-access-gate"),
        pytest.param(_FakeResp(429, text_data="rate limited"), id="429-rate-limited"),
        pytest.param(_FakeResp(503, text_data="upstream"), id="5xx-transient"),
        pytest.param(ConnectionError("boom"), id="network-error"),
    ],
)
@pytest.mark.asyncio
async def test_transient_then_dispatched_retries(first_step):
    """Transient failures/gates retry until the thread admits — never drop."""
    outcome, session = await _run(
        [first_step, _FakeResp(200, json_data={"run_id": "rid-2"})]
    )
    assert outcome == ("dispatched", "rid-2")
    assert session.post_calls == 2


@pytest.mark.asyncio
async def test_request_key_rides_in_the_post_payload():
    _, session = await _run(
        [_FakeResp(200, json_data={"run_id": "rid-1"})], request_key="rk-1"
    )
    assert session.last_json["request_key"] == "rk-1"


@pytest.mark.asyncio
async def test_the_post_names_the_analyst_under_both_names():
    """A worker of the build before this one may take the post, and it reads
    only the earlier name; this build's ``ChatRequest`` reads either."""
    from src.server.models.chat import ChatRequest

    _, session = await _run([_FakeResp(200, json_data={"run_id": "rid-1"})])
    body = session.last_json
    assert body["report_back_analyst_thread_id"] == "ptc-1"
    assert body["report_back_ptc_thread_id"] == "ptc-1"
    for name in ("report_back_analyst_thread_id", "report_back_ptc_thread_id"):
        request = ChatRequest.model_validate({"messages": [], name: "ptc-1"})
        assert request.report_back_analyst_thread_id == "ptc-1"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "named",
    [{"analyst_workspace_id": "ws-a"}, {"ptc_workspace_id": "ws-a"}],
    ids=["this_build", "earlier_build"],
)
async def test_the_report_names_the_workspace_under_either_origin_name(named):
    """An origin record the build before this one wrote names the analyst's
    workspace only under the earlier key."""
    origin = {"home_workspace_id": "ws-cos", "user_id": "u-1", **named}
    _, session = await _run([_FakeResp(200, json_data={"run_id": "rid-1"})], origin=origin)
    assert session.last_json["report_source"]["workspace_id"] == "ws-a"


@pytest.mark.asyncio
async def test_request_key_omitted_when_not_supplied():
    _, session = await _run([_FakeResp(200, json_data={"run_id": "rid-1"})])
    assert "request_key" not in session.last_json


_DESK = Target(entry="slack:T/C", address="slack:T/C", name="#desk", ok=True)


def _asked_from(*entries: dict) -> dict:
    return {**_ORIGIN, "home_thread_id": "cos-1", requested_from.KEY: list(entries)}


@pytest.mark.asyncio
async def test_a_hand_off_from_a_held_run_is_reminded_and_sends_for_the_run():
    """The summary turn is told where the run delivers, and carries the run
    so its sends there are the run's own."""
    run = Delivery("exec-1", [_DESK])
    entry = requested_from.of_turn(
        automation_delivery.turn_configurable(run), "Value NVDA"
    )
    _, session = await _run(
        [_FakeResp(200, json_data={"run_id": "rid-1"})], origin=_asked_from(entry)
    )
    assert session.last_json["additional_context"] == [
        {
            "type": "directive",
            "content": requested_from.reminder(_asked_from(entry)),
        }
    ]
    assert "`slack:T/C`" in session.last_json["additional_context"][0]["content"]
    assert session.last_json["automation_delivery"] == automation_delivery.stamp(run)
    assert automation_delivery.EARLIER_KEY not in session.last_json


@pytest.mark.asyncio
async def test_hand_offs_from_several_runs_send_for_each():
    """The summary turn sends for the latest run and carries the earlier ones,
    so each outcome goes out under the run its request came from."""
    morning = Delivery("exec-1", [_DESK])
    evening = Delivery(
        "exec-2", [Target(entry="discord", address="discord:@me", name=None, ok=True)]
    )
    origin = _asked_from(
        requested_from.of_turn(automation_delivery.turn_configurable(morning), "a"),
        requested_from.of_turn({"platform": "slack"}, "b"),
        requested_from.of_turn(automation_delivery.turn_configurable(evening), "c"),
    )
    _, session = await _run([_FakeResp(200, json_data={"run_id": "rid-1"})], origin=origin)
    assert session.last_json["automation_delivery"] == automation_delivery.stamp(evening)
    assert session.last_json[automation_delivery.EARLIER_KEY] == [
        automation_delivery.stamp(morning)
    ]


@pytest.mark.asyncio
async def test_a_hand_off_from_a_chat_app_is_reminded_and_sends_for_no_run():
    entry = requested_from.of_turn({"platform": "slack"}, "Value NVDA")
    _, session = await _run(
        [_FakeResp(200, json_data={"run_id": "rid-1"})], origin=_asked_from(entry)
    )
    (context,) = session.last_json["additional_context"]
    assert context["content"].startswith("You handed this analysis off from a Slack")
    assert "automation_delivery" not in session.last_json


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "origin",
    [_ORIGIN, _asked_from(requested_from.of_turn({"platform": "web"}, "Value NVDA"))],
    ids=["a record from before", "the web app"],
)
async def test_a_hand_off_from_this_conversation_adds_nothing(origin):
    _, session = await _run(
        [_FakeResp(200, json_data={"run_id": "rid-1"})], origin=origin
    )
    assert "additional_context" not in session.last_json
    assert "automation_delivery" not in session.last_json


@pytest.mark.asyncio
async def test_409_duplicate_request_adopts_existing_run():
    """A crash-and-reclaim re-POST of the same request_key hits the route
    dedup; adopt the original run instead of deferring behind it forever."""
    outcome, session = await _run(
        [
            _FakeResp(
                409,
                json_data={
                    "detail": {
                        "code": "duplicate_request",
                        "run_id": "rid-orig",
                        "thread_id": "cos-1",
                        "run_status": "in_progress",
                    }
                },
            )
        ],
        request_key="rk-1",
    )
    assert outcome == ("dispatched", "rid-orig")
    assert session.post_calls == 1  # adopted, not retried


@pytest.mark.asyncio
async def test_409_duplicate_request_without_run_id_still_defers():
    """A cross-user duplicate (bare conflict, no run identity) can't be
    adopted; it defers like any other 409."""
    outcome, session = await _run(
        [
            _FakeResp(409, json_data={"detail": {"code": "duplicate_request"}}),
            _FakeResp(200, json_data={"run_id": "rid-2"}),
        ],
        request_key="rk-1",
    )
    assert outcome == ("dispatched", "rid-2")
    assert session.post_calls == 2


@pytest.mark.asyncio
async def test_defer_heartbeat_lost_stands_down_as_lost():
    """The fenced heartbeat runs every defer iteration; a lost lease means
    another drainer owns the job — return "lost" with no retry."""
    hb = AsyncMock(return_value=False)
    outcome, session = await _run([_FakeResp(409, text_data="busy")], heartbeat=hb)
    assert outcome == ("lost", None)
    assert session.post_calls == 1  # never re-POSTed after the fence fell
    hb.assert_awaited_once()


@pytest.mark.asyncio
async def test_defer_heartbeat_held_keeps_retrying():
    hb = AsyncMock(return_value=True)
    outcome, session = await _run(
        [
            _FakeResp(409, text_data="busy"),
            _FakeResp(200, json_data={"run_id": "rid-2"}),
        ],
        heartbeat=hb,
    )
    assert outcome == ("dispatched", "rid-2")
    assert session.post_calls == 2
    hb.assert_awaited_once()  # one defer iteration -> one heartbeat


@pytest.mark.asyncio
async def test_immediate_success_never_heartbeats():
    hb = AsyncMock(return_value=True)
    outcome, _ = await _run(
        [_FakeResp(200, json_data={"run_id": "rid-1"})], heartbeat=hb
    )
    assert outcome == ("dispatched", "rid-1")
    hb.assert_not_awaited()


@pytest.mark.asyncio
async def test_busy_wait_cap_exhausted_returns_cap():
    """A Chief of Staff thread that never frees up -> give up at the busy-wait cap.

    The distinct ``cap`` outcome lets each caller pick its disposition
    (hand-offs drop the member; task report-backs re-park as deferred)."""
    session, sess_patch = _patch_session([_FakeResp(409, text_data="busy")])
    with (
        sess_patch,
        patch("asyncio.sleep", new=AsyncMock()),
        # Past deadline on the first check, so one 409 exhausts the budget.
        patch.object(leases, "RB_BUSY_WAIT_CAP", -1.0),
    ):
        outcome = await executor._post_report_back(None, _owed())
    assert outcome == ("cap", None)
    assert session.post_calls == 1


# ---------------------------------------------------------------------------
# A configured INTERNAL_SERVICE_TOKEN is the normal production state and, with
# auth enabled, a precondition for dispatch (the preflight guard drops without
# it). These tests exercise the dispatch path itself, not the guard, so give
# the whole module a token regardless of the ambient environment. The guard
# test module asserts the unset behaviour separately.
# ---------------------------------------------------------------------------
@pytest.fixture(autouse=True)
def _internal_service_token(monkeypatch):
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", "test-internal-service-token")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("final_status", "says", "never_says"),
    [
        ("completed", "has completed", "before it finished"),
        ("cancelled", "was stopped before it finished", "has completed"),
        ("error", "failed before it finished", "has completed"),
    ],
)
async def test_the_summary_turn_is_told_how_the_run_ended(final_status, says, never_says):
    """A stopped or failed analyst reports back too, and its summary turn
    must never be told the work completed."""
    _, session = await _run(
        [_FakeResp(200, json_data={"run_id": "rid-1"})], final_status=final_status
    )
    message = session.last_json["messages"][0]["content"]
    assert says in message
    assert never_says not in message


_CONTINUED_RUNS = "src.server.database.runs.lifecycle.get_continued_runs"
_TAKEN_HAND_OFFS = "src.server.database.runs.steers.list_taken_hand_offs"


@pytest.fixture(autouse=True)
def _taken_hand_offs():
    """No hand-off was steered into the reported runs unless a test says so."""
    with patch(_TAKEN_HAND_OFFS, AsyncMock(return_value=[])) as taken:
        yield taken


def _taken_by(thread_id, run_ids, steers):
    """``list_taken_hand_offs`` answering ``steers`` for exactly these runs
    on that thread, and none for any other ask."""
    return lambda thread, runs: (
        steers if (thread, list(runs)) == (thread_id, run_ids) else []
    )


@pytest.mark.asyncio
async def test_the_body_names_the_reporting_thread_for_history(_taken_hand_offs):
    """The summary turn's message is hidden, so history labels the turn from
    ``report_source``: which thread, how its run ended, the runs it reports
    for, back to the one an approval interrupted, and the hand-offs those
    runs took in as steers. The message itself keeps naming the workspace."""
    continued = AsyncMock(return_value=["ptc-run-0", "ptc-run-1"])
    _taken_hand_offs.side_effect = _taken_by(
        "ptc-1", ["ptc-run-0", "ptc-run-1"], ["steer-a", "steer-b"]
    )
    with (
        patch.object(executor, "_workspace_name", AsyncMock(return_value="Chips")),
        patch(_CONTINUED_RUNS, continued),
    ):
        _, session = await _run(
            [_FakeResp(200, json_data={"run_id": "rid-1"})],
            final_status="cancelled",
            run_id="ptc-run-1",
        )
    body = session.last_json
    assert body["report_source"] == {
        "kind": "analyst",
        "thread_id": "ptc-1",
        "workspace_id": "ws-ptc",
        "workspace_name": "Chips",
        "outcome": "cancelled",
        # Oldest first: the run the hand-off's result named, then its resume.
        "run_ids": ["ptc-run-0", "ptc-run-1"],
        # Oldest first, taken in by any of those runs: what a hand-off's
        # result named when it was steered.
        "steer_ids": ["steer-a", "steer-b"],
    }
    assert 'in the "Chips" workspace' in body["messages"][0]["content"]
    continued.assert_awaited_once_with("ptc-1", "ptc-run-1")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "continued",
    [AsyncMock(side_effect=RuntimeError("db down")), AsyncMock(return_value=[])],
    ids=["read-fails", "run-not-found"],
)
async def test_a_run_whose_chain_cannot_be_read_names_itself(continued):
    """The report still goes, naming the reported run alone."""
    with patch(_CONTINUED_RUNS, continued):
        _, session = await _run(
            [_FakeResp(200, json_data={"run_id": "rid-1"})], run_id="ptc-run-1"
        )
    assert session.last_json["report_source"]["run_ids"] == ["ptc-run-1"]


@pytest.mark.asyncio
async def test_a_report_with_no_run_to_name_leaves_the_keys_out():
    """A view tells an older report by the key being absent, not null, and
    with no run there are no steers it could have taken in to name."""
    _, session = await _run([_FakeResp(200, json_data={"run_id": "rid-1"})])
    report = session.last_json["report_source"]
    assert "run_ids" not in report
    assert "steer_ids" not in report


@pytest.mark.asyncio
async def test_a_report_whose_hand_offs_cannot_be_read_leaves_steers_out(
    _taken_hand_offs,
):
    """The report still goes, saying nothing of its steers: a view takes any
    list as final, so an empty one would never match a steered hand-off."""
    _taken_hand_offs.side_effect = RuntimeError("db down")
    with patch(_CONTINUED_RUNS, AsyncMock(return_value=["ptc-run-1"])):
        outcome, session = await _run(
            [_FakeResp(200, json_data={"run_id": "rid-1"})], run_id="ptc-run-1"
        )
    assert outcome == ("dispatched", "rid-1")
    report = session.last_json["report_source"]
    assert report["run_ids"] == ["ptc-run-1"]
    assert "steer_ids" not in report


@pytest.mark.asyncio
async def test_an_empty_steer_list_survives_into_history():
    """Stored on the turn's query row as sent, and replayed from it."""
    from src.server.handlers.chat.request_prep import provenance_metadata
    from src.server.models.chat import ChatRequest
    from src.server.services.history.replay.items import _user_message_item

    with patch(_CONTINUED_RUNS, AsyncMock(return_value=["ptc-run-1"])):
        _, session = await _run(
            [_FakeResp(200, json_data={"run_id": "rid-1"})], run_id="ptc-run-1"
        )
    sent = session.last_json["report_source"]
    assert sent["steer_ids"] == []

    request = ChatRequest(messages=[], report_source=sent)
    stored = provenance_metadata(request)
    replayed = _user_message_item(
        "cos-1", {"turn_index": 1, "type": "system", "metadata": stored}
    )
    assert replayed["data"]["metadata"]["report_source"]["steer_ids"] == []


@pytest.mark.asyncio
async def test_an_unknown_ending_raises_instead_of_reading_as_completed():
    """Raising nacks the job, and a dead one's compensation tears the pair
    down: better than a summary telling the user the work completed."""
    session, sess_patch = _patch_session([_FakeResp(200, json_data={"run_id": "rid-1"})])
    with sess_patch, pytest.raises(KeyError):
        await executor._post_report_back(None, _owed("interrupted"))
    assert session.post_calls == 0
