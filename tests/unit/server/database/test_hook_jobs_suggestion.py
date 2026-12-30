"""Which finished turns owe a predicted next message."""

import pytest

from src.server.contracts.turn_kinds import RUN_ORIGIN_META, UNWATCHED_RUN_META
from src.server.database.runs.hook_jobs import (
    BOT_RUN_META,
    PROMPT_SUGGESTION_HOOK,
    PROMPT_SUGGESTION_META,
    REPLY_PAYER_META,
    SURFACE_META,
    build_finalize_jobs_from_run_row,
)


def _owed(status="completed", **meta):
    row = {
        "conversation_response_id": "run-1",
        "conversation_thread_id": "thread-1",
        "status": status,
        "metadata": {"user_id": "u-1", RUN_ORIGIN_META: "turn", PROMPT_SUGGESTION_META: "digest", **meta},
    }
    return [j for j in build_finalize_jobs_from_run_row(row)(status) if j.hook_type == PROMPT_SUGGESTION_HOOK]


@pytest.mark.parametrize("origin", ["turn", "report"])
def test_a_persons_completed_turn_and_the_report_that_answers_one(origin):
    (job,) = _owed(**{RUN_ORIGIN_META: origin, REPLY_PAYER_META: "credits"})
    assert job.payload == {
        "thread_id": "thread-1", "run_id": "run-1", "user_id": "u-1", "context": "digest", "reply_payer": "credits",
    }


@pytest.mark.parametrize("surface", [{"platform": "web"}, {"platform": "market_view:chart"}, {"device": "phone"}])
def test_a_turn_sent_from_the_app_wherever_in_it(surface):
    assert len(_owed(**{SURFACE_META: surface})) == 1


@pytest.mark.parametrize("status", ["error", "cancelled", "interrupted"])
def test_only_a_completed_turn(status):
    assert _owed(status) == []


@pytest.mark.parametrize(
    "meta",
    [
        {PROMPT_SUGGESTION_META: None},
        {UNWATCHED_RUN_META: True},
        {BOT_RUN_META: "bot-1"},
        {SURFACE_META: {"platform": "slack"}},
        {RUN_ORIGIN_META: "wakeup"},
        {RUN_ORIGIN_META: "automation"},
        {RUN_ORIGIN_META: None},
    ],
)
def test_nobody_to_offer_it_to(meta):
    assert _owed(**meta) == []
