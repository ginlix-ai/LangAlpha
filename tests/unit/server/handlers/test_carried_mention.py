"""A turn that continues one a group chat's call opened answers that call too.

The call is stamped on the turn it opened (``mention.run_metadata``). The
request that answers its interrupt, retries it after a failure or resumes it
after a restart carries no report of its own, so the turn takes the stamp
from the attempt it continues (``carry.carried_mention``), by the rule
``carried_delivery`` decides that by. Without it the answer the call is owed
is never posted.
"""

from __future__ import annotations

import pytest

from src.server.database.runs.hook_jobs import MENTION_RUN_META
from src.server.models.chat import ChatRequest
from src.server.services.report_back.handoff.carry import PriorAttempt, carried_mention, carried_run

POST = "44444444-4444-4444-8444-444444444444"
STAMP = {MENTION_RUN_META: {"post_id": POST}}


def _attempt(status: str, **meta) -> dict:
    return {"status": status, "metadata": {**STAMP, **meta}, "cancel_requested_at": None}


def _resume() -> ChatRequest:
    return ChatRequest(
        workspace_id="ws-1", messages=[], hitl_response={"int-1": {"decisions": [{"type": "approve"}]}}
    )


def _retry() -> ChatRequest:
    return ChatRequest(workspace_id="ws-1", messages=[], checkpoint_id="cp-1", retry_of_run_id="run-0")


def _system() -> ChatRequest:
    return ChatRequest(workspace_id="ws-1", messages=[], query_type="system")


def _message() -> ChatRequest:
    return ChatRequest(workspace_id="ws-1", messages=[{"role": "user", "content": "hi"}])


def _fork() -> ChatRequest:
    return ChatRequest(
        workspace_id="ws-1",
        messages=[{"role": "user", "content": "again"}],
        checkpoint_id="cp-1",
        fork_from_turn=2,
    )


def _restarted() -> dict:
    from datetime import datetime, timezone

    from src.server.contracts.status import RESTART_INTERRUPTED_META

    return {
        "status": "cancelled",
        "metadata": {**STAMP, RESTART_INTERRUPTED_META: True},
        "cancel_requested_at": datetime.now(timezone.utc),
    }


def test_an_answered_question_carries_the_call():
    assert carried_mention(_resume(), PriorAttempt(_attempt("interrupted"), None)) == STAMP


def test_a_retry_of_a_failed_turn_carries_its_call():
    prior = PriorAttempt(latest=_attempt("completed", other=1), retried=_attempt("error"))
    assert carried_mention(_retry(), prior) == STAMP


def test_the_turn_that_continues_a_mixed_one_is_mixed_too():
    mixed = {"mention": {**STAMP["mention"], "mixed": True}}
    prior = PriorAttempt({"status": "interrupted", "metadata": mixed}, None)
    assert carried_mention(_resume(), prior) == mixed


def test_the_resume_after_a_restart_carries_its_call():
    assert carried_mention(_system(), PriorAttempt(_restarted(), None)) == STAMP
    assert carried_mention(_retry(), PriorAttempt(None, _restarted())) == STAMP


def test_the_servers_turn_after_the_resume_is_past_takes_no_call():
    """The next notice on the thread, whose words are no answer to it."""
    from datetime import timedelta

    from src.server.contracts.status import RESTART_RESUME_TTL

    old = _restarted()
    old["cancel_requested_at"] -= RESTART_RESUME_TTL + timedelta(minutes=1)
    assert carried_mention(_system(), PriorAttempt(old, None)) == {}
    assert carried_run(_system(), PriorAttempt({**old, "conversation_response_id": "run-0"}, None)) is None
    fresh = {**_restarted(), "conversation_response_id": "run-0"}
    assert carried_run(_system(), PriorAttempt(fresh, None)) == "run-0"


@pytest.mark.parametrize(
    "request_, prior",
    [
        # A message past the question is a turn of the person's own.
        (_message(), PriorAttempt(_attempt("interrupted"), None)),
        # An edit or a regenerate starts from another checkpoint.
        (_fork(), PriorAttempt(_attempt("interrupted"), None)),
        # A completed turn was answered, by its post or its fallback.
        (_resume(), PriorAttempt(_attempt("completed"), None)),
        (_retry(), PriorAttempt(None, _attempt("completed"))),
        # A turn no call opened has none to carry.
        (_resume(), PriorAttempt({"status": "interrupted", "metadata": {}}, None)),
        (_resume(), PriorAttempt(None, None)),
    ],
    ids=["message", "fork", "resume_completed", "retry_completed", "uncalled", "first"],
)
def test_nothing_else_inherits_a_call(request_, prior):
    assert carried_mention(request_, prior) == {}


# -- the turn's START ---------------------------------------------------------


def _bots(**more):
    from src.server.handlers.chat.request_prep import PriorThread

    return PriorThread(bot_id="b-1", **more)


@pytest.mark.asyncio
async def test_a_resumed_turn_of_a_bots_conversation_owes_the_call_its_answer():
    from tests.unit.server.handlers.test_carried_delivery import _stamped

    paused = {**_attempt("interrupted"), "conversation_response_id": "run-0"}
    stamped = await _stamped(_resume(), latest=paused, prior=_bots())
    assert stamped[MENTION_RUN_META] == {"post_id": POST}


def _delivers(post: str) -> ChatRequest:
    from src.server.models.chat import MentionReport

    report = MentionReport(
        kind="mention", thread_id="chat-1", workspace_id="ws-1", post_id=post, number=1, text="hi"
    )
    return _system().model_copy(update={"report_source": report})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "request_, takes",
    [
        (_system(), True),
        # The same call sent again, since its words never reached the graph.
        (_delivers(POST), True),
        # Another call's delivery answers that one alone.
        (_delivers("00000000-0000-4000-8000-0000000000ff"), False),
    ],
    ids=["resume", "same_call", "another_call"],
)
async def test_a_turn_takes_over_the_calls_of_the_one_it_answers_on_for(request_, takes):
    from functools import partial
    from unittest.mock import AsyncMock, patch

    from tests.unit.server.handlers.test_carried_delivery import _stamped

    agent_run = "src.server.handlers.chat.agent_run"
    cut = {**_restarted(), "conversation_response_id": "run-0"}
    with (
        patch(f"{agent_run}.posts_db.take_over_calls", new=AsyncMock()) as over,
        patch(f"{agent_run}.partial", side_effect=partial) as bound,
    ):
        await _stamped(request_, latest=cut, prior=_bots())
    took = [c.kwargs for c in bound.call_args_list if c.args and c.args[0] is over]
    assert [(t["from_run"], t["answering"]) for t in took] == ([("run-0", POST)] if takes else [])


@pytest.mark.asyncio
async def test_a_message_or_a_thread_of_no_bot_owes_no_call():
    from tests.unit.server.handlers.test_carried_delivery import _stamped

    assert MENTION_RUN_META not in await _stamped(_message(), latest=_attempt("interrupted"), prior=_bots())
    assert MENTION_RUN_META not in await _stamped(_resume(), latest=_attempt("interrupted"))
