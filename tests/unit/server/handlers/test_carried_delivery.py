"""A turn that resumes or retries one sending for an automation run sends for it too.

A turn sending for a run the messaging service holds (the run's own, or the
report-back of a hand-off from it) has the run in its config, and its tools
name the run on every send. The request that answers its interrupt, or
retries it after a failure, is a public one and names no run, so the turn
takes the run from the attempt it continues (``carry.carried_delivery``),
and stamps it on its own row so the turn after it does the same.
"""

from __future__ import annotations

from datetime import timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.handlers.chat.request_prep import PriorThread
from src.server.services.agent_profiles import NO_BOT
from src.server.models.chat import ChatRequest
from src.server.services import automation_delivery
from src.server.services.automation_delivery import DELIVERY_KEY, Delivery, Target
from src.server.services.report_back.handoff.carry import PriorAttempt, carried_delivery
from src.server.services.turn_runtime import TurnRoute
from src.server.services.shared_workspaces.turn import TurnIdentity

AGENT_RUN = "src.server.handlers.chat.agent_run"
_LATEST = "src.server.database.runs.lifecycle.get_latest_attempt"
_GET_RUN = "src.server.database.runs.lifecycle.get_run"

_HELD = Delivery(
    id="exec-1",
    targets=[Target(entry="slack", address="slack:T1/C1", name="#research", ok=True)],
)
# A start whose entries all failed leaves the run to the webhook.
_LEFT = Delivery(
    id="exec-2",
    targets=[Target(entry="slack", address=None, name=None, ok=False, message="Not linked.")],
)


def _attempt(status: str, delivery: Delivery | None = None) -> dict:
    meta = automation_delivery.run_metadata(delivery) if delivery else {}
    return {"status": status, "metadata": meta}


def _resume() -> ChatRequest:
    return ChatRequest(
        workspace_id="ws-1",
        messages=[],
        hitl_response={"int-1": {"decisions": [{"type": "approve"}]}},
    )


def _retry() -> ChatRequest:
    return ChatRequest(
        workspace_id="ws-1", messages=[], checkpoint_id="cp-1", retry_of_run_id="run-0"
    )


def _message() -> ChatRequest:
    return ChatRequest(workspace_id="ws-1", messages=[{"role": "user", "content": "hi"}])


def _after(latest=None, retried=None) -> PriorAttempt:
    return PriorAttempt(latest=latest, retried=retried)


def test_a_resume_sends_for_the_run_its_interrupted_turn_sent_for():
    prior = _after(_attempt("interrupted", _HELD))
    assert carried_delivery(_resume(), prior) == automation_delivery.turn_configurable(_HELD)


def test_a_retry_sends_for_the_run_its_failed_attempt_sent_for():
    """From the run it retries, whatever the thread's latest attempt says."""
    prior = _after(latest=_attempt("completed"), retried=_attempt("error", _HELD))
    assert carried_delivery(_retry(), prior) == automation_delivery.turn_configurable(_HELD)


def test_a_resumed_report_back_of_several_runs_sends_for_each():
    earlier = Delivery(
        id="exec-0",
        targets=[Target(entry="discord", address="discord:@me", name=None, ok=True)],
    )
    named = automation_delivery.turn_configurable(_HELD, [earlier])
    interrupted = {
        "status": "interrupted",
        "metadata": automation_delivery.turn_metadata(named),
    }
    assert carried_delivery(_resume(), _after(interrupted)) == named


def test_a_message_past_the_interrupt_sends_for_nothing():
    assert carried_delivery(_message(), _after(_attempt("interrupted", _HELD))) is None


@pytest.mark.parametrize(
    "latest",
    [
        None,
        _attempt("completed", _HELD),
        _attempt("interrupted"),
        _attempt("interrupted", _LEFT),
    ],
    ids=["first_turn", "settled_turn", "no_run", "run_left_to_the_webhook"],
)
def test_a_resume_carries_only_a_held_run_from_an_interrupted_turn(latest):
    assert carried_delivery(_resume(), _after(latest)) is None


def test_a_retry_carries_nothing_from_a_run_that_did_not_fail():
    assert carried_delivery(_retry(), _after(retried=_attempt("completed", _HELD))) is None


# -- through the turn start ---------------------------------------------------


class _Admitted(Exception):
    """Raised from begin_run once it has been called, to end the run there."""


async def _stamped(
    request: ChatRequest,
    *,
    latest: dict | None = None,
    extra_configurable: dict | None = None,
    run_metadata: dict | None = None,
    prior: PriorThread | None = None,
) -> dict:
    """Run the turn up to its START write; what it stamped there."""
    from src.server.handlers.chat.agent_run import astream_agent_workflow

    config = MagicMock()
    config.llm.name = "claude-test"
    config.subagents.enabled = False
    with (
        patch(f"{AGENT_RUN}.runtime"),
        patch(f"{AGENT_RUN}.WorkspaceManager") as workspaces,
        patch(f"{AGENT_RUN}.ensure_thread", new=AsyncMock(return_value=prior or PriorThread())),
        patch(f"{AGENT_RUN}.TurnBot.read", new=AsyncMock(return_value=NO_BOT)),
        patch(f"{AGENT_RUN}.wait_or_steer", new=AsyncMock(return_value=(True, None))),
        patch(f"{AGENT_RUN}.read_disk_notice", new=AsyncMock(return_value=(None, False))),
        patch("src.server.services.shared_workspaces.turn.get_user_profile_for_prompt", new=AsyncMock(return_value=None)),
        patch(f"{AGENT_RUN}._resolve_fork", return_value=("Q", None)),
        patch(f"{AGENT_RUN}._resolve_origin_meta", new=AsyncMock(return_value={})),
        patch(f"{AGENT_RUN}.carry.carried_pair", new=MagicMock(return_value={})),
        patch(f"{AGENT_RUN}.init_tracking", return_value=(MagicMock(), MagicMock())),
        patch(f"{AGENT_RUN}.begin_run", new=AsyncMock(side_effect=_Admitted())) as begin,
        patch(_LATEST, new=AsyncMock(return_value=latest)),
        patch(f"{AGENT_RUN}.waited_already", new=AsyncMock(return_value=timedelta(0))),
    ):
        workspaces.get_instance.return_value.has_ready_session.return_value = True
        gen = astream_agent_workflow(
            request=request,
            thread_id="t-1",
            run_id="r-1",
            user_input="",
            user_id="u-1",
            route=TurnRoute("ws-1", "analyst", "u-1"),
            identity=TurnIdentity("u-1", "u-1", "u-1"),
            is_byok=False,
            config=config,
            run_metadata=run_metadata,
            extra_configurable=extra_configurable,
        )
        try:
            async for _ in gen:
                pass
        except Exception:
            pass
        finally:
            await gen.aclose()
    begin.assert_awaited_once()
    return begin.await_args.kwargs["extra_run_metadata"]


@pytest.mark.asyncio
async def test_a_report_back_turn_records_the_run_it_sends_for():
    """What the turn after it reads to send for the run too. A report-back is
    not the run's own turn, so nothing here settles the run again."""
    stamped = await _stamped(
        _message(), extra_configurable=automation_delivery.turn_configurable(_HELD)
    )

    assert stamped[DELIVERY_KEY] == automation_delivery.stamp(_HELD)
    assert "automation_execution_id" not in stamped


@pytest.mark.asyncio
async def test_a_report_back_of_several_runs_records_each():
    earlier = Delivery(
        id="exec-0",
        targets=[Target(entry="discord", address="discord:@me", name=None, ok=True)],
    )
    stamped = await _stamped(
        _message(),
        extra_configurable=automation_delivery.turn_configurable(_HELD, [earlier]),
    )

    assert stamped[DELIVERY_KEY] == automation_delivery.stamp(_HELD)
    assert stamped[automation_delivery.EARLIER_KEY] == [automation_delivery.stamp(earlier)]


@pytest.mark.asyncio
async def test_a_resumed_report_back_turn_sends_for_the_run():
    stamped = await _stamped(_resume(), latest=_attempt("interrupted", _HELD))

    # Recorded from the config the turn's tools read, so its sends name the
    # run, and a resume of this turn carries it on.
    assert stamped[DELIVERY_KEY] == automation_delivery.stamp(_HELD)
    assert "automation_execution_id" not in stamped


@pytest.mark.asyncio
async def test_the_runs_own_turn_keeps_the_stamp_its_start_wrote():
    """The run's own turn is stamped by its start, held or left, and that
    stamp is the one its settle reads."""
    own = automation_delivery.run_metadata(_LEFT)

    stamped = await _stamped(_message(), run_metadata=own)

    assert stamped[DELIVERY_KEY] == own[DELIVERY_KEY]


@pytest.mark.asyncio
async def test_a_turn_naming_its_run_takes_no_other():
    named = automation_delivery.turn_configurable(_HELD)
    other = Delivery(id="exec-9", targets=_HELD.targets)

    stamped = await _stamped(
        _resume(), latest=_attempt("interrupted", other), extra_configurable=named
    )

    assert stamped[DELIVERY_KEY]["id"] == "exec-1"
