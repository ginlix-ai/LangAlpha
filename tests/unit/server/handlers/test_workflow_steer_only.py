"""steer_only wiring at the workflow entrypoints.

Both the foreground and dispatched paths now flow through the single
``wait_or_steer`` admission decision; the entrypoint's only job is to hand it
the right knobs. This pins that wiring:
- the foreground path forwards ``request.steer_only`` with ``can_steer=True``
  (dropping ``steer_only`` would silently revert the gateway-probe fix), and
- the dispatched path (X-Dispatch=background) forwards ``can_steer=False`` so
  it can never steer.

The admission *behavior* those knobs select (fresh+steer_only → not_running,
non-fresh + can't-steer → 409) lives in ``TestWaitOrSteer``.
"""

from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.services.turn_runtime import TurnRoute

from src.server.services.shared_workspaces.turn import TurnIdentity

AGENT_RUN = "src.server.handlers.chat.agent_run"
# RunScope routes burst releases through the definition site.
RELEASE = "src.server.dependencies.usage_limits.release_burst_slot"


def _make_request(steer_only: bool = True):
    req = MagicMock()
    req.workspace_id = "ws-1"
    req.additional_context = None
    req.hitl_response = None
    req.checkpoint_id = None
    req.messages = [MagicMock(role="user", content="hi")]
    req.timezone = "UTC"
    req.locale = None
    req.subagents_enabled = None
    req.llm_model = None
    req.steer_only = steer_only
    req.next_turn = False
    # Truthy MagicMock attrs would trip the request_key dedup probe (real
    # DB call) and the retry-chain resolution before wait_or_steer.
    req.request_key = None
    req.retry_of_run_id = None
    req.artifact_comment_ids = None
    req.artifact_comments = None
    return req


def _make_manager(admission_state: str = "fresh"):
    manager = MagicMock()
    manager.get_admission_lock = AsyncMock(return_value=asyncio.Lock())
    manager.wait_for_admission = AsyncMock(return_value=admission_state)
    manager.cancel_stale_workflow = AsyncMock()
    return manager


async def _drain(gen) -> list[str]:
    """Collect events; tolerate the workflow's post-error re-raise (the
    generator yields the SSE error events, then re-raises for the route
    layer; see the ``except Exception`` tail of ``astream_agent_workflow``)."""
    collected: list[str] = []
    try:
        async for event in gen:
            collected.append(event)
    except Exception:
        pass
    finally:
        await gen.aclose()
    return collected


# ---------------------------------------------------------------------------
# Foreground: steer_only forwarded, steering permitted
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_foreground_turn_forwards_steer_only_and_can_steer():
    from src.server.handlers.chat.agent_run import astream_agent_workflow

    wm = MagicMock()
    wm.has_ready_session = MagicMock(return_value=True)

    with (
        patch(f"{AGENT_RUN}.runtime") as mock_setup,
        patch(f"{AGENT_RUN}.LocalRunExecutor") as mock_btm_cls,
        patch(f"{AGENT_RUN}.WorkspaceManager") as mock_wm_cls,
        patch(RELEASE, new_callable=AsyncMock),
        patch(
            f"{AGENT_RUN}.wait_or_steer",
            new_callable=AsyncMock,
            return_value=(False, None),
        ) as mock_wos,
    ):
        mock_setup.agent_config = MagicMock()
        mock_btm_cls.get_instance.return_value = _make_manager()
        mock_wm_cls.get_instance.return_value = wm

        await _drain(
            astream_agent_workflow(
                request=_make_request(steer_only=True),
                thread_id="t-1",
                run_id="r-1",
                user_input="hi",
                user_id="u-1",
                route=TurnRoute("ws-1", "analyst", "u-1"),
                identity=TurnIdentity("u-1", "u-1", "u-1"),
            )
        )

    mock_wos.assert_awaited_once()
    kwargs = mock_wos.await_args.kwargs
    assert kwargs["steer_only"] is True
    assert kwargs["can_steer"] is True


# ---------------------------------------------------------------------------
# Dispatched: steering disabled
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_dispatched_turn_forwards_can_steer_false():
    from src.server.handlers.chat.agent_run import astream_agent_workflow

    wm = MagicMock()
    wm.has_ready_session = MagicMock(return_value=True)

    with (
        patch(f"{AGENT_RUN}.runtime") as mock_setup,
        patch(f"{AGENT_RUN}.LocalRunExecutor") as mock_btm_cls,
        patch(f"{AGENT_RUN}.WorkspaceManager") as mock_wm_cls,
        patch(RELEASE, new_callable=AsyncMock),
        patch(
            f"{AGENT_RUN}.wait_or_steer",
            new_callable=AsyncMock,
            return_value=(False, None),
        ) as mock_wos,
    ):
        mock_setup.agent_config = MagicMock()
        mock_btm_cls.get_instance.return_value = _make_manager("fresh")
        mock_wm_cls.get_instance.return_value = wm

        await _drain(
            astream_agent_workflow(
                request=_make_request(steer_only=True),
                thread_id="t-1",
                run_id="r-1",
                user_input="hi",
                user_id="u-1",
                route=TurnRoute("ws-1", "analyst", "u-1"),
                identity=TurnIdentity("u-1", "u-1", "u-1"),
                dispatched=True,
            )
        )

    mock_wos.assert_awaited_once()
    kwargs = mock_wos.await_args.kwargs
    assert kwargs["steer_only"] is True
    assert kwargs["can_steer"] is False


@pytest.mark.parametrize(
    "steerable, dispatched, retry_of, allowed",
    [
        (True, False, None, True),
        # An automation's instruction is a turn of its own, never a steer.
        (False, False, None, False),
        (True, True, None, False),
        (True, False, "run-1", False),
    ],
)
def test_only_a_steerable_foreground_turn_steers(steerable, dispatched, retry_of, allowed):
    from src.server.handlers.chat.admission_gate import steer_allowed

    request = MagicMock(
        retry_of_run_id=retry_of,
        fork_from_turn=None,
        checkpoint_id=None,
        next_turn=False,
    )
    assert steer_allowed(request, dispatched=dispatched, steerable=steerable) is allowed


# ---------------------------------------------------------------------------
# turn_held: a send waiting behind a thread mutation says why
# ---------------------------------------------------------------------------

MUTATION_RUNNER = "src.server.services.thread_mutation.ThreadMutationRunner"


def _frame(event: str) -> tuple[str, dict]:
    """Split one ``id: 0\\nevent: ...\\ndata: ...`` frame into (name, data)."""
    lines = event.strip().split("\n")
    assert lines[0] == "id: 0"
    return lines[1].removeprefix("event: "), json.loads(lines[2].removeprefix("data: "))


async def _run_to_admission(
    holding_verb,
    *,
    steer_only: bool = False,
    dispatched: bool = False,
    wait_side_effect=None,
    wait_seconds: float = 0,
):
    """Drive ``astream_agent_workflow`` through its early frames.

    ``wait_or_steer`` is stubbed to refuse admission, so the generator ends
    right after it; ``order`` records when the stub ran relative to the frames.
    Returns (frames, wait_or_steer mock, order, errors), ``errors`` being what
    the generator handed its error path.
    """
    from src.server.handlers.chat.agent_run import astream_agent_workflow

    wm = MagicMock()
    wm.has_ready_session = MagicMock(return_value=True)
    runner = MagicMock()
    runner.holding_verb = holding_verb
    order: list[str] = []
    errors: list[BaseException] = []

    async def _error_path(exc, **kwargs):
        errors.append(exc)
        return
        yield  # pragma: no cover

    async def _wait(*args, **kwargs):
        order.append("wait_or_steer")
        await asyncio.sleep(wait_seconds)
        if wait_side_effect is not None:
            raise wait_side_effect
        return (False, None)

    frames: list[str] = []
    with (
        patch(f"{AGENT_RUN}.runtime") as mock_setup,
        patch(f"{AGENT_RUN}.LocalRunExecutor") as mock_btm_cls,
        patch(f"{AGENT_RUN}.WorkspaceManager") as mock_wm_cls,
        patch(RELEASE, new_callable=AsyncMock),
        patch(f"{AGENT_RUN}.wait_or_steer", side_effect=_wait) as mock_wos,
        patch(f"{MUTATION_RUNNER}.get_instance", return_value=runner),
        patch(f"{AGENT_RUN}.handle_workflow_error", _error_path),
    ):
        mock_setup.agent_config = MagicMock()
        mock_btm_cls.get_instance.return_value = _make_manager()
        mock_wm_cls.get_instance.return_value = wm

        gen = astream_agent_workflow(
            request=_make_request(steer_only=steer_only),
            thread_id="t-1",
            run_id="r-1",
            user_input="hi",
            user_id="u-1",
            route=TurnRoute("ws-1", "analyst", "u-1"),
            identity=TurnIdentity("u-1", "u-1", "u-1"),
            dispatched=dispatched,
        )
        try:
            async for event in gen:
                order.append(
                    _frame(event)[0] if event.startswith("id: 0") else "other"
                )
                frames.append(event)
        except Exception:
            pass
        finally:
            await gen.aclose()
    return frames, mock_wos, order, errors


@pytest.mark.asyncio
async def test_a_send_held_by_a_mutation_is_told_why_then_told_it_is_released():
    """The held frame is out before the admission wait and the released frame
    after it, ahead of anything else, so the client can show why it waits."""
    holding_verb = AsyncMock(return_value="handoff")

    frames, mock_wos, order, _ = await _run_to_admission(holding_verb)

    assert [_frame(f) for f in frames] == [
        ("turn_held", {"status": "held", "reason": "handoff"}),
        ("turn_held", {"status": "released"}),
    ]
    assert order == ["turn_held", "wait_or_steer", "turn_held"]
    holding_verb.assert_awaited_once_with("t-1")
    mock_wos.assert_called_once()


@pytest.mark.asyncio
async def test_a_send_waits_out_its_computers_move_and_is_told_so(moving_computer):
    moving_computer.return_value = True
    with patch(f"{AGENT_RUN}.wait_out_computer_move", AsyncMock()) as waited:
        frames, _, order, _ = await _run_to_admission(AsyncMock(return_value=None))

    assert [_frame(f) for f in frames] == [
        ("turn_held", {"status": "held", "reason": "move"}),
        ("turn_held", {"status": "released"}),
    ]
    assert order == ["turn_held", "turn_held", "wait_or_steer"]
    waited.assert_awaited_once_with("ws-1")


@pytest.mark.asyncio
async def test_a_send_on_a_free_thread_gets_no_turn_held_frame():
    holding_verb = AsyncMock(return_value=None)

    frames, mock_wos, order, _ = await _run_to_admission(holding_verb)

    assert frames == []
    assert order == ["wait_or_steer"]
    holding_verb.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs", [{"dispatched": True}, {"steer_only": True}], ids=["dispatched", "steer_only"]
)
async def test_a_dispatch_primer_or_steer_probe_never_asks_what_holds_the_thread(kwargs):
    """Both read the first frame as their answer, so a held frame would be
    taken for one."""
    holding_verb = AsyncMock(return_value="compact")

    frames, mock_wos, _, _ = await _run_to_admission(holding_verb, **kwargs)

    holding_verb.assert_not_awaited()
    assert frames == []
    mock_wos.assert_called_once()


@pytest.mark.asyncio
async def test_a_409_from_admission_still_surfaces_after_the_held_frame():
    """The held frame is already on the wire when admission refuses; the
    refusal then travels the usual error path unchanged."""
    from fastapi import HTTPException

    holding_verb = AsyncMock(return_value="compact")
    refusal = HTTPException(status_code=409, detail="busy")

    frames, _, order, errors = await _run_to_admission(
        holding_verb, wait_side_effect=refusal
    )

    assert [_frame(f) for f in frames] == [
        ("turn_held", {"status": "held", "reason": "compact"}),
    ]
    assert order == ["turn_held", "wait_or_steer"]
    assert errors == [refusal]


# ---------------------------------------------------------------------------
# The user's message starts agent-message counts again once admitted
# ---------------------------------------------------------------------------

_STEERED = "event: steering_accepted\ndata: {}\n\n"


async def _admit_as(outcome, *, origin=None) -> AsyncMock:
    """Drive the workflow through admission, ``outcome`` being what
    ``wait_or_steer`` returns or raises; the turn then stops at its thread
    row. Returns the ``note_user_wrote`` mock."""
    from fastapi import HTTPException

    from src.server.handlers.chat.agent_run import astream_agent_workflow

    request = _make_request(steer_only=False)
    request.query_type = None
    request.steer_job_id = None
    request.origin = origin
    wm = MagicMock()
    wm.has_ready_session = MagicMock(return_value=True)

    async def _error_path(exc, **kwargs):
        return
        yield  # pragma: no cover

    wait = (
        AsyncMock(side_effect=outcome)
        if isinstance(outcome, HTTPException)
        else AsyncMock(return_value=outcome)
    )
    with (
        patch(f"{AGENT_RUN}.runtime") as mock_setup,
        patch(f"{AGENT_RUN}.LocalRunExecutor") as mock_btm_cls,
        patch(f"{AGENT_RUN}.WorkspaceManager") as mock_wm_cls,
        patch(RELEASE, new_callable=AsyncMock),
        patch(f"{AGENT_RUN}.wait_or_steer", new=wait),
        patch(f"{AGENT_RUN}.ensure_thread", new=AsyncMock(side_effect=RuntimeError("stop"))),
        patch(f"{AGENT_RUN}.handle_workflow_error", _error_path),
        patch(f"{AGENT_RUN}.agent_messages.note_user_wrote", new=AsyncMock()) as noted,
    ):
        mock_setup.agent_config = MagicMock()
        mock_btm_cls.get_instance.return_value = _make_manager()
        mock_wm_cls.get_instance.return_value = wm
        await _drain(
            astream_agent_workflow(
                request=request,
                thread_id="t-1",
                run_id="r-1",
                user_input="hi",
                user_id="u-1",
                route=TurnRoute("ws-1", "analyst", "u-1"),
                identity=TurnIdentity("u-1", "u-1", "u-1"),
            )
        )
        await asyncio.sleep(0)
    return noted


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", [(True, None), (False, _STEERED)], ids=["turn", "steer"])
async def test_the_users_admitted_message_starts_the_threads_counts_again(outcome):
    noted = await _admit_as(outcome)

    noted.assert_called_once_with("t-1")


@pytest.mark.asyncio
async def test_a_message_admission_refuses_leaves_the_counts_as_they_are():
    from fastapi import HTTPException

    noted = await _admit_as(HTTPException(status_code=409, detail="not_running"))

    noted.assert_not_called()


@pytest.mark.asyncio
async def test_an_automations_admitted_turn_is_not_the_user_writing():
    from src.server.models.chat import ThreadOrigin

    noted = await _admit_as((True, None), origin=ThreadOrigin(type="automation", id="a-1"))

    noted.assert_not_called()
