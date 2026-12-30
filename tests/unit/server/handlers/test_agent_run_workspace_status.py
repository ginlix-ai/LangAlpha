"""SSE workspace_status contract for astream_agent_workflow.

The cold-start block in ``agent_run.py`` emits one to three
``workspace_status`` SSE events depending on the sandbox state observed
by ``Sandbox.reconnect`` via the ``on_state_observed`` callback.
This test pins the wire contract — any rewrite that changes event
order, payload shape, or emission count will fail here.

Architecture note: the generator does NOT probe Daytona itself. It
passes a callback into ``workspace_manager.get_session_for_workspace``
which threads it down to ``Sandbox.reconnect``. The test exercises
this by mocking ``get_session_for_workspace`` to invoke the callback
with a specific state before returning a session, mirroring what the
real reconnect path does.
"""

from __future__ import annotations

import asyncio
import json
import re
from datetime import timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.database.conversation.thread_settings import Pick, Tuning
from src.server.handlers.chat.thread_picks import ThreadPicks

from src.server.services.turn_runtime import TurnRoute
from src.server.services.report_back.handoff.carry import PriorAttempt

from src.server.services.shared_workspaces.turn import TurnIdentity
from src.server.handlers.chat.request_prep import PriorThread

AGENT_RUN = "src.server.handlers.chat.agent_run"


def _parse_ws_status_events(sse_lines: list[str]) -> list[dict]:
    events: list[dict] = []
    for raw in sse_lines:
        if "event: workspace_status" not in raw:
            continue
        match = re.search(r"^data: (.+)$", raw, re.MULTILINE)
        if not match:
            continue
        events.append(json.loads(match.group(1)))
    return events


class _SentinelStop(Exception):
    """Raised from a mocked dep to break out of the generator after the
    workspace_status block has fully emitted its events."""


def _make_request():
    req = MagicMock()
    req.workspace_id = "ws-1"
    req.additional_context = None
    req.hitl_response = None
    req.checkpoint_id = None
    req.messages = [MagicMock(role="user", content="hi")]
    req.timezone = "UTC"
    req.locale = "en-US"
    req.subagents_enabled = None
    req.llm_model = None
    # Explicit bool: a bare MagicMock attribute is truthy, which would trip
    # the steer_only fresh-admission rejection in the real wait_or_steer.
    req.steer_only = False
    # Explicit None: a bare MagicMock attribute is truthy, so resolve_retry_of
    # would treat this as a real retry and hit the DB (get_run) — killing the
    # generator. request_key is likewise threaded into start_run.
    req.retry_of_run_id = None
    req.waited_s = req.steer_job_id = req.fork_from_turn = None
    req.request_key = None
    # A truthy one would claim page comments in the DB.
    req.artifact_comment_ids = None
    req.artifact_comments = None
    # A truthy one would set aside a card the thread is not waiting on.
    req.set_aside_card_of = None
    return req


def _make_config():
    cfg = MagicMock()
    cfg.llm.name = "claude-test"
    cfg.subagents.enabled = False
    return cfg


def _make_workspace_manager(
    has_ready: bool,
    observed_state: str | None,
    session_delay_s: float = 0.02,
    fire_callback_delay_s: float = 0.005,
):
    """Build a WorkspaceManager mock whose get_session_for_workspace fires
    ``on_state_observed`` with ``observed_state`` after a short delay,
    then returns a Session mock.

    Pass ``observed_state=None`` to simulate the recovery path where the
    reconnect callback is never invoked (new sandbox, no pre-existing
    state to observe).
    """
    from src.server.services.workspace_manager import WorkspaceManager

    wm = MagicMock(spec=WorkspaceManager)
    wm.has_ready_session = MagicMock(return_value=has_ready)

    async def _session_with_callback(
        workspace_id,
        *,
        user_id=None,
        on_state_observed=None,
        skills_signature=None,
        run_id=None,
        assets_later=False,
    ):
        # Fire the callback asynchronously, as the real reconnect does.
        if observed_state is not None and on_state_observed is not None:
            await asyncio.sleep(fire_callback_delay_s)
            on_state_observed(observed_state)
        # Then simulate the rest of session init work.
        await asyncio.sleep(session_delay_s)
        return MagicMock(name="Session")

    wm.get_session_for_workspace = AsyncMock(side_effect=_session_with_callback)
    return wm


async def _run_to_sentinel(
    request, workspace_manager, stamps=None, *, picks=None, begin_run_error=None, keep=None, config=None,
    admit=(True, None), dispatched=False, start_conn=None, start_metadata=None,
):
    """``stamps``, when given, gets each event's delay from the first pull.

    Timing the events rather than the whole call keeps the lazy app import
    and the error-path teardown after the sentinel out of the measurement:
    both depend on state earlier tests leave behind, not on this path."""
    from src.server.handlers.chat.agent_run import astream_agent_workflow

    sentinel_registry_store = MagicMock()
    sentinel_registry_store.get_or_create_registry = AsyncMock(
        side_effect=_SentinelStop("stop after workspace_status block")
    )

    with (
        patch(f"{AGENT_RUN}.runtime") as mock_setup,
        patch(f"{AGENT_RUN}.carry.prior_attempt", new=AsyncMock(return_value=PriorAttempt(latest=None, retried=None))),
        patch("src.server.database.runs.restart_resume.follows_a_wait", new=AsyncMock(return_value=False)),
        patch(f"{AGENT_RUN}.waited_already", new=AsyncMock(return_value=timedelta(0))),
        patch(f"{AGENT_RUN}.ensure_thread", new=AsyncMock(return_value=PriorThread())),
        patch(
            f"{AGENT_RUN}._resolve_fork",
            return_value=("Q", None),
        ),
        patch(f"{AGENT_RUN}.begin_run", new_callable=AsyncMock) as mock_begin_run,
        # Admission is ledger-driven (v4 2.4c) and not under test here.
        patch(
            f"{AGENT_RUN}.wait_or_steer",
            new_callable=AsyncMock,
            return_value=admit,
        ),
        patch(
            "src.server.services.shared_workspaces.turn.get_user_profile_for_prompt",
            new_callable=AsyncMock,
            return_value=None,
        ),
        patch(f"{AGENT_RUN}.init_tracking", return_value=(MagicMock(), MagicMock())),
        patch(f"{AGENT_RUN}.apply_fetch_override"),
        patch(f"{AGENT_RUN}.WorkspaceManager") as mock_wm_cls,
        patch(f"{AGENT_RUN}._fire_and_forget", side_effect=lambda coro, **_: coro.close()),
        patch(f"{AGENT_RUN}.update_workspace_activity"),
        patch(f"{AGENT_RUN}.BackgroundRegistryStore") as mock_reg_store_cls,
        patch("src.server.handlers.chat.thread_picks.remember_picks", new=keep or AsyncMock()),
    ):
        mock_setup.agent_config = MagicMock()
        mock_wm_cls.get_instance.return_value = workspace_manager
        mock_reg_store_cls.get_instance.return_value = sentinel_registry_store
        run_handle = MagicMock(run_id="r-1", turn_index=1, finalized=False)

        async def start(*args, in_start=None, **kwargs):
            if start_metadata is not None:
                start_metadata.update(kwargs["extra_run_metadata"])
            if start_conn is not None and in_start:
                await in_start(start_conn)
            if begin_run_error is not None:
                raise begin_run_error
            return run_handle

        mock_begin_run.side_effect = start

        gen = astream_agent_workflow(
            request=request,
            thread_id="t-1",
            run_id="r-1",
            user_input="hi",
            user_id="u-1",
            route=TurnRoute("ws-1", "analyst", "u-1"),
            identity=TurnIdentity("u-1", "u-1", "u-1"),
            is_byok=False,
            config=config or _make_config(),
            thread_picks=picks,
            dispatched=dispatched,
        )

        collected: list[str] = []
        loop = asyncio.get_running_loop()
        started = loop.time()
        try:
            async for event in gen:
                collected.append(event)
                if stamps is not None:
                    stamps.append(loop.time() - started)
        except Exception:
            pass
        finally:
            await gen.aclose()
        return collected


@pytest.mark.asyncio
async def test_records_the_resolved_model_and_effort_on_the_attempt():
    config = _make_config()
    config.llm_client.metadata = {"reasoning_effort": "high"}
    metadata = {}
    await _run_to_sentinel(
        _make_request(),
        _make_workspace_manager(has_ready=True, observed_state=None),
        config=config,
        start_metadata=metadata,
    )
    assert metadata["llm_model"] == "claude-test"
    assert metadata["reasoning_effort"] == "high"


@pytest.mark.asyncio
async def test_archived_path_emits_three_events_in_order():
    """Cold start from archived sandbox → starting, starting+archived, ready."""
    req = _make_request()
    wm = _make_workspace_manager(has_ready=False, observed_state="archived")

    lines = await _run_to_sentinel(req, wm)
    events = _parse_ws_status_events(lines)

    assert len(events) == 3, f"expected 3 workspace_status events, got {events}"
    assert events[0] == {"status": "starting", "run_id": "r-1", "workspace_id": "ws-1"}
    assert events[1] == {
        "status": "starting",
        "run_id": "r-1",
        "workspace_id": "ws-1",
        "sandbox_state": "archived",
    }
    assert events[2] == {"status": "ready", "run_id": "r-1", "workspace_id": "ws-1"}


@pytest.mark.asyncio
async def test_stopped_path_emits_two_events_no_refinement():
    """Cold start from stopped sandbox → starting, ready (no refinement)."""
    req = _make_request()
    wm = _make_workspace_manager(has_ready=False, observed_state="stopped")

    lines = await _run_to_sentinel(req, wm)
    events = _parse_ws_status_events(lines)

    assert len(events) == 2, f"expected 2 workspace_status events, got {events}"
    assert events[0] == {"status": "starting", "run_id": "r-1", "workspace_id": "ws-1"}
    assert events[1] == {"status": "ready", "run_id": "r-1", "workspace_id": "ws-1"}
    assert "sandbox_state" not in events[0]


@pytest.mark.asyncio
async def test_running_cold_path_emits_two_events_no_refinement():
    """Cold start from running sandbox (server-restart case) → starting, ready."""
    req = _make_request()
    wm = _make_workspace_manager(has_ready=False, observed_state="running")

    lines = await _run_to_sentinel(req, wm)
    events = _parse_ws_status_events(lines)

    assert len(events) == 2
    assert events[0]["status"] == "starting"
    assert events[1]["status"] == "ready"
    for e in events:
        assert "sandbox_state" not in e


@pytest.mark.asyncio
async def test_recovery_path_callback_never_fires_no_refinement(monkeypatch):
    """When reconnect doesn't observe state (e.g. fresh-sandbox recovery),
    the generator must time out, skip refinement, and emit starting + ready."""
    req = _make_request()
    wm = _make_workspace_manager(has_ready=False, observed_state=None)

    # Patch wait_for so the test doesn't actually wait 5s for the timeout.
    import asyncio as _aio

    real_wait_for = _aio.wait_for

    async def _fast_wait_for(awaitable, timeout):
        return await real_wait_for(awaitable, timeout=0.05)

    monkeypatch.setattr(f"{AGENT_RUN}.asyncio.wait_for", _fast_wait_for)

    lines = await _run_to_sentinel(req, wm)
    events = _parse_ws_status_events(lines)

    assert len(events) == 2
    assert events[0]["status"] == "starting"
    assert events[1]["status"] == "ready"
    for e in events:
        assert "sandbox_state" not in e


@pytest.mark.asyncio
async def test_warm_sibling_acquisition_does_not_wait_for_state_callback():
    req = _make_request()
    wm = _make_workspace_manager(
        has_ready=False,
        observed_state=None,
        session_delay_s=0.001,
    )

    stamps: list[float] = []
    lines = await _run_to_sentinel(req, wm, stamps)

    # Ready arrives on the session, not after the 5 s state-callback wait.
    # The bound sits halfway to that wait: a CI runner pauses about one test
    # in a few thousand for over a second (a full garbage collection, landing
    # wherever the suite's allocations put it), which a tighter bound reads
    # as the wait.
    ready = next(i for i, line in enumerate(lines) if '"status": "ready"' in line)
    assert stamps[ready] < 2.5
    assert _parse_ws_status_events(lines) == [
        {"status": "starting", "run_id": "r-1", "workspace_id": "ws-1"},
        {"status": "ready", "run_id": "r-1", "workspace_id": "ws-1"},
    ]


@pytest.mark.asyncio
async def test_warm_path_emits_zero_events():
    """has_ready_session=True → no workspace_status events at all."""
    req = _make_request()
    wm = _make_workspace_manager(has_ready=True, observed_state=None)

    lines = await _run_to_sentinel(req, wm)
    events = _parse_ws_status_events(lines)

    assert events == []
    # get_session_for_workspace is still called on the warm path for the
    # cached session, but no callback should flow through because the
    # generator doesn't supply one on the warm branch.
    warm_calls = [
        c
        for c in wm.get_session_for_workspace.await_args_list
        if c.kwargs.get("on_state_observed") is not None
    ]
    assert warm_calls == [], "warm path must not pass on_state_observed"


@pytest.mark.asyncio
async def test_refinement_fires_before_session_completes():
    """Archived refinement must be emitted while session init is still in
    flight — not after the ready event. Proves the callback path actually
    races against session_task correctly."""
    req = _make_request()
    # Session takes longer than the callback fires so refinement must
    # appear between starting and ready.
    wm = _make_workspace_manager(
        has_ready=False,
        observed_state="archived",
        session_delay_s=0.05,
        fire_callback_delay_s=0.002,
    )

    lines = await _run_to_sentinel(req, wm)
    events = _parse_ws_status_events(lines)

    statuses = [e.get("status") for e in events]
    sandbox_states = [e.get("sandbox_state") for e in events]

    # Expected order: starting → starting(archived) → ready
    assert statuses == ["starting", "starting", "ready"]
    assert sandbox_states == [None, "archived", None]


@pytest.mark.asyncio
@pytest.mark.parametrize("admitted", [True, False])
async def test_a_named_model_is_kept_only_once_the_turn_is_admitted(admitted):
    """A send refused at START leaves the thread on the model it had."""

    keep = AsyncMock()
    named = Pick("m-a", seen="m-pin")
    wm = _make_workspace_manager(has_ready=True, observed_state=None)
    await _run_to_sentinel(
        _make_request(),
        wm,
        picks=ThreadPicks(model=named),
        begin_run_error=None if admitted else RuntimeError("refused at START"),
        keep=keep,
    )

    if admitted:
        keep.assert_awaited_once_with("t-1", model=named, effort=None)
    else:
        keep.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "dispatched, agent, model, effort, refused",
    [
        pytest.param(True, "chief_of_staff", "m-a", "high", False, id="both"),
        pytest.param(True, "chief_of_staff", None, "none", False, id="effort-only-off"),
        pytest.param(True, "chief_of_staff", "m-a", None, False, id="model-only"),
        pytest.param(True, "chief_of_staff", "m-a", "high", True, id="rollback"),
        pytest.param(True, "cli", "m-a", "high", False, id="other-dispatch"),
        pytest.param(False, "chief_of_staff", "m-a", "high", False, id="foreground"),
    ],
)
async def test_only_a_hand_off_keeps_explicit_effort_in_start(
    dispatched, agent, model, effort, refused
):
    from src.server.handlers.chat.request_prep import DISPATCH_STARTED_MARKER
    from src.server.models.chat import ChatRequest

    named = Pick(model, seen=None) if model else None
    request = ChatRequest(
        workspace_id="ws-1",
        messages=[{"role": "user", "content": "hi"}],
        origin={"type": "agent", "agent": agent, "id": "home"},
        origin_home_thread_id="home",
        reasoning_effort=effort,
        llm_model=model,
    )
    conn = object()
    picks = ThreadPicks.for_send(request, {"reasoning_effort": "low"}, dispatched=dispatched)
    keep = AsyncMock(return_value=Tuning(model, effort or "low", None))
    with patch("src.server.handlers.chat.thread_picks.publish_thread_tuning") as publish:
        events = await _run_to_sentinel(
            request,
            _make_workspace_manager(has_ready=True, observed_state=None),
            picks=picks,
            keep=keep,
            dispatched=dispatched,
            start_conn=conn,
            begin_run_error=RuntimeError("rollback") if refused else None,
        )

    assert (DISPATCH_STARTED_MARKER in events) == (dispatched and not refused)
    handoff = dispatched and agent == "chief_of_staff"
    if handoff:
        keep.assert_awaited_once_with(
            "t-1", model=named, effort=Pick(effort, "low") if effort else None, conn=conn
        )
    else:
        keep.assert_awaited_once_with("t-1", model=named, effort=None)
    if handoff and not refused:
        publish.assert_awaited_once_with(
            user_id="u-1", thread_id="t-1", workspace_id="ws-1",
            llm_model=model, reasoning_effort=effort or "low", speed=None,
        )
    else:
        publish.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("dispatched", [True, False])
async def test_a_hand_off_steered_into_a_turn_on_its_model_keeps_it_on_the_thread(dispatched):
    """A hand-off naming a model steers only a turn running on it, so the
    thread keeps the model as a turn it started would. Only a hand-off: a
    send of the user's own is not held to the running turn's model."""
    from src.server.handlers.chat.request_prep import HandOffSteered

    keep = AsyncMock(return_value=Tuning("m-a", None, None))
    named = Pick("m-a", seen="m-pin")
    with patch("src.server.handlers.chat.thread_picks.publish_thread_tuning") as publish:
        await _run_to_sentinel(
            _make_request(),
            _make_workspace_manager(has_ready=True, observed_state=None),
            picks=ThreadPicks(model=named, handoff=dispatched),
            keep=keep,
            admit=(False, HandOffSteered("run-live", "job-1")),
            dispatched=dispatched,
        )

    if dispatched:
        keep.assert_awaited_once_with("t-1", model=named, effort=None)
        publish.assert_awaited_once_with(
            user_id="u-1", thread_id="t-1", workspace_id="ws-1",
            llm_model="m-a", reasoning_effort=None, speed=None,
        )
    else:
        keep.assert_not_awaited()
        publish.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "turn",
    [{"origin": MagicMock(type="automation")}, {"wakeup": {"v": 1, "notices": []}}],
    ids=["an-automation", "a-wakeup"],
)
async def test_a_turn_nobody_started_starts_on_the_setup_token_the_user_stored(turn):
    from src.server.services.llm.claude_code import Admitted

    request = _make_request()
    request.origin, request.wakeup, request.market_target = None, None, None
    for field, value in turn.items():
        setattr(request, field, value)
    config = _make_config()
    config.claude_code_admitted = Admitted("stored_token", "stored_token")
    keep = AsyncMock()
    named = Pick("m-a", seen="m-pin")
    await _run_to_sentinel(
        request, _make_workspace_manager(has_ready=True, observed_state=None),
        picks=ThreadPicks(model=named), keep=keep, config=config,
    )

    keep.assert_awaited_once_with("t-1", model=named, effort=None)


@pytest.mark.asyncio
@pytest.mark.parametrize("has_ready", [True, False], ids=["warm", "cold"])
async def test_a_turns_acquire_returns_ahead_of_its_asset_sync(has_ready):
    wm = _make_workspace_manager(has_ready=has_ready, observed_state="running")

    await _run_to_sentinel(_make_request(), wm)

    calls = wm.get_session_for_workspace.await_args_list
    assert calls
    assert all(c.kwargs.get("assets_later") is True for c in calls)
