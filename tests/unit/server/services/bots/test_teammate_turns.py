"""A turn a teammate's call set off is still theirs, not the bot owner's."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.server.models.chat import CommandReport, TaskReport
from src.server.contracts.status import RESTART_INTERRUPTED_META
from src.server.services.bots import teammate_turns
from src.server.services.report_back.handoff.carry import PriorAttempt

CALL = {"mention": {"post_id": "p1", "caller_id": "ben"}}
OWN_CALL = {"mention": {"post_id": "p2", "caller_id": "ana"}}
SET_OFF = {"teammate": "ben"}
NOTHING_PRIOR = PriorAttempt(latest={"status": "completed", "metadata": CALL}, retried=None)


def _request(**kw):
    base = dict.fromkeys(
        ("report_source", "about_tasks", "fork_from_turn", "checkpoint_id", "messages",
         "hitl_response", "retry_of_run_id", "query_type")
    )
    return SimpleNamespace(**{**base, **kw})


async def _behind(request, prior=NOTHING_PRIOR, answering=None):
    return await teammate_turns.teammate_behind(
        request, prior, answering or {}, thread_id="t", owner_id="ana"
    )


@pytest.fixture
def runs(monkeypatch):
    read = AsyncMock(return_value=[])
    monkeypatch.setattr(teammate_turns.runs_db, "metadata_behind", read)
    return read


@pytest.mark.asyncio
async def test_a_call_is_its_callers_and_a_message_past_it_the_owners(runs):
    assert await _behind(_request(), answering=CALL) == "ben"
    assert await _behind(_request(), answering=OWN_CALL) is None
    assert await _behind(_request(messages=["hi"])) is None
    runs.assert_not_awaited()


SOURCES = {
    "task": (
        {"query_type": "system", "report_source": TaskReport(kind="task", task_id="k1", display_id="Task-k1")},
        {"task_ids": ["k1"]},
    ),
    "tasks-offered-back": ({"query_type": "system", "about_tasks": ["k1", "k2"]}, {"task_ids": ["k1", "k2"]}),
    "command": (
        {
            "query_type": "system",
            "report_source": CommandReport.model_construct(kind="command", command_id="bg-1"),
        },
        {"command_id": "bg-1"},
    ),
    "regenerate-of-a-notice-that-never-started": (
        {"query_type": "system", "checkpoint_id": "c", "fork_from_turn": 2, "messages": ["notice"]},
        {"turn_index": 2},
    ),
    "regenerate": ({"checkpoint_id": "c", "fork_from_turn": 0}, {"turn_index": 0}),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize(
    ("found", "teammate"),
    [([CALL], "ben"), ([SET_OFF], "ben"), ([OWN_CALL], None), ([{}], None), ([{}, CALL], "ben")],
    ids=["call", "set-off-by-one", "own-call", "own-turn", "one-of-two"],
)
async def test_what_a_call_set_off_is_the_callers(runs, source, found, teammate):
    fields, names = SOURCES[source]
    runs.return_value = found
    assert await _behind(_request(**fields)) == teammate
    asked = runs.await_args.kwargs
    assert {k: v for k, v in asked.items() if v not in (None, [])} == names


@pytest.mark.asyncio
async def test_an_edit_of_a_call_is_the_owners_words(runs):
    assert await _behind(_request(checkpoint_id="c", fork_from_turn=0, messages=["mine"])) is None
    runs.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_answer_to_a_pause_continues_what_the_call_set_off(runs):
    paused = PriorAttempt(latest={"status": "interrupted", "metadata": SET_OFF}, retried=None)
    assert await _behind(_request(hitl_response={"x": 1}), prior=paused) == "ben"


@pytest.mark.asyncio
async def test_a_retry_is_judged_by_the_run_it_sends_again_however_that_ended(runs):
    """A regenerate a disconnect cancelled before the graph took it is retried
    too, though nothing else of that run is carried on."""
    for status in ("error", "cancelled"):
        prior = PriorAttempt(latest=None, retried={"status": status, "metadata": SET_OFF})
        assert await _behind(_request(retry_of_run_id="r", checkpoint_id="c"), prior=prior) == "ben"


@pytest.mark.asyncio
@pytest.mark.parametrize(("minutes", "teammate"), [(5, "ben"), (90, None)], ids=["resumed", "too-late"])
async def test_a_stopped_call_is_continued_only_while_its_resume_may_come(runs, minutes, teammate):
    """Past it, the server's next turn is another matter's: the owner's own call."""
    stopped = {
        "status": "cancelled", "metadata": {**SET_OFF, RESTART_INTERRUPTED_META: True},
        "cancel_requested_at": datetime.now(UTC) - timedelta(minutes=minutes),
    }
    prior = PriorAttempt(latest=stopped, retried=None)
    assert await _behind(_request(query_type="system"), prior=prior) == teammate


@pytest.mark.asyncio
async def test_a_replay_that_names_no_turn_is_judged_by_the_last(runs):
    assert await _behind(_request(checkpoint_id="c")) == "ben"
    assert await _behind(_request(checkpoint_id="c", messages=["mine"])) is None


@pytest.mark.asyncio
async def test_a_report_that_resumes_a_stopped_turn_is_judged_by_both(runs):
    """The server's own turn after a restart takes the stopped one up, and
    may carry the report of a command a teammate's call started."""
    fields, _ = SOURCES["command"]
    stopped = {"status": "cancelled", "cancel_reason": "restart"}
    for before, found in (({}, CALL), (CALL, {})):
        runs.return_value = [found]
        with patch.object(teammate_turns, "answers_on", return_value={**stopped, "metadata": before}):
            assert await _behind(_request(**fields)) == "ben"
