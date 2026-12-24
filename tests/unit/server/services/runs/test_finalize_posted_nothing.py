"""A turn the server posted in a bot's conversation that answers in messages
shows only what it posts. One whose stream saw its main agent post nothing is
news to nobody, as a quiet check is: the finalize marks it from the stream
handler's record, with no read, and the mark keeps the thread as seen as it
was and owes no notice."""

import pytest
from langchain_core.messages import ToolMessage

from src.server.database.runs.hook_jobs import (
    POSTED_NOTHING_META,
    WAKEUP_QUIET_META,
    is_news_to_nobody,
)
from src.server.services import notices
from src.server.services.bots.profile import BotTurn
from src.server.services.runs.finalization import assemble_finalize_artifacts
from src.server.services.runs.sse_producer import RunSSEProducer

_KEY = ("t-bot", "r-bot")
_POSTED = {"type": "conversation_message"}


def _handler(*results, shown_only_if_posted=True):
    """The run's stream handler, having seen the main agent's tool
    ``results`` (artifact or None per result) pass through."""
    handler = RunSSEProducer(
        thread_id=_KEY[0], run_id=_KEY[1], shown_only_if_posted=shown_only_if_posted
    )
    for i, artifact in enumerate(results):
        handler._note_post(ToolMessage(content="ok", tool_call_id=f"call-{i}", artifact=artifact))
    return handler


async def _finalize(handler, *, status="completed", quiet=None):
    if handler is not None:
        handler.quiet = quiet
    outcome = await assemble_finalize_artifacts(
        _KEY,
        metadata={"handler": handler} if handler is not None else {},
        status=status,
        phase=status,
        interrupt_reason=None,
        pause_message=None,
        error=None,
        handler=handler,
        cancelled_by_user=False,
        workspace_id=None,
        recorded_as=None,
    )
    return outcome.metadata


def test_a_server_turn_whose_stream_saw_no_post_posted_nothing():
    assert _handler(None).posted_nothing is True


def test_a_server_turn_that_posted_did_not_post_nothing():
    assert _handler(None, _POSTED).posted_nothing is False


def test_a_refused_send_or_one_to_a_chat_app_carries_no_artifact_and_posts_nothing():
    # Neither result carries the artifact; another tool's artifact is no post.
    assert _handler(None, {"type": "html_widget"}, "text").posted_nothing is True


def test_any_other_turn_never_posted_nothing():
    assert _handler(None, shown_only_if_posted=False).posted_nothing is False


@pytest.mark.asyncio
async def test_the_finalize_marks_a_turn_that_posted_nothing():
    assert (await _finalize(_handler(None))).get(POSTED_NOTHING_META) is True
    assert POSTED_NOTHING_META not in await _finalize(_handler(None, _POSTED))


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["error", "cancelled", "interrupted"])
async def test_a_turn_that_did_not_complete_keeps_its_news(status):
    meta = await _finalize(_handler(None), status=status)
    assert POSTED_NOTHING_META not in meta


@pytest.mark.asyncio
async def test_a_quiet_ending_keeps_its_own_rule():
    meta = await _finalize(_handler(None), quiet={"changed": True})
    assert POSTED_NOTHING_META not in meta
    assert meta[WAKEUP_QUIET_META] == {"changed": True}


@pytest.mark.asyncio
async def test_a_turn_that_posted_and_then_went_quiet_is_news():
    """Regression: a wake turn posted, then ended quietly changing nothing.
    The quiet tool counts only orders and hand-offs as acting, so the settle
    is what keeps the post's unseen mark and notice."""
    meta = await _finalize(_handler(_POSTED), quiet={"changed": False})
    assert WAKEUP_QUIET_META not in meta
    assert POSTED_NOTHING_META not in meta
    assert not is_news_to_nobody(meta)


@pytest.mark.asyncio
async def test_a_quiet_ending_that_posted_nothing_draws_nothing_either():
    meta = await _finalize(_handler(None), quiet={"changed": False})
    assert meta[WAKEUP_QUIET_META] == {"changed": False}
    assert meta[POSTED_NOTHING_META] is True


def _steered(handler, count):
    handler._note_steering({"count": count, "messages": [], "timestamp": 1.0})
    return handler


def test_a_turn_that_took_in_the_persons_message_is_theirs():
    """Regression: a report-back or wake turn the person steered answers
    them, so it never posts nothing; another agent's or a report's delivery
    (count 0) does not make it theirs."""
    assert _steered(_handler(None), 1).posted_nothing is False
    assert _steered(_handler(None), 0).posted_nothing is True


@pytest.mark.asyncio
async def test_the_finalize_never_marks_a_turn_the_person_steered():
    assert POSTED_NOTHING_META not in await _finalize(_steered(_handler(None), 2))


@pytest.mark.asyncio
async def test_a_settle_without_the_handlers_record_announces_the_turn():
    # Recovery or another worker settles with no stream handler.
    assert POSTED_NOTHING_META not in await _finalize(None)


def test_only_the_main_graphs_messages_reach_the_record():
    """The producer notes posts only for messages with no stream namespace,
    the main graph's: a subagent's lane streams under ``task:`` and is never
    passed to ``_note_post``."""
    import inspect

    source = inspect.getsource(RunSSEProducer)
    call = source.index("self._note_post(message_chunk)")
    guard = source.rindex("if not agent_from_stream and not is_compaction_chunk:", 0, call)
    assert source[guard:call].count("\n") == 2


def test_only_the_main_graphs_deliveries_make_the_turn_the_persons():
    """A subagent's lane takes in its own steers under its namespace; only
    the main agent's delivery is the turn's."""
    import inspect

    source = inspect.getsource(RunSSEProducer)
    call = source.index("self._note_steering(event_data)")
    guard = source.rindex("if not agent_from_stream:", 0, call)
    assert source[guard:call].count("\n") == 1


@pytest.mark.parametrize(
    "meta, expected",
    [
        ({POSTED_NOTHING_META: True}, True),
        ({WAKEUP_QUIET_META: {"changed": False}}, True),
        ({WAKEUP_QUIET_META: {"changed": True}}, False),
        ({POSTED_NOTHING_META: "yes"}, False),
        ({}, False),
    ],
)
def test_news_to_nobody_is_a_quiet_check_or_a_server_turn_that_posted_nothing(meta, expected):
    assert is_news_to_nobody(meta) is expected


def test_a_server_turn_that_posted_nothing_owes_no_notice():
    silent = {POSTED_NOTHING_META: True}
    assert not notices.push_owed("completed", "thread-1", silent)
    # One that failed or waits on the user still is.
    assert notices.push_owed("error", "thread-1", silent)
    assert notices.push_owed("interrupted", "thread-1", silent)


_BOT_ROW = {
    "bot_id": "b-1",
    "name": "Quill",
    "handle": "quill",
    "description": "",
    "workspace_id": None,
    "reach": "all",
}


@pytest.mark.parametrize(
    "style, query_type, platform, expected",
    [
        ("messages", "system", None, True),
        ("messages", "wakeup", None, True),
        ("messages", "market_target", None, True),
        # The person's own turns, an answer to a pause and a retry (no type).
        ("messages", "initial", "web", False),
        ("messages", "resume_feedback", None, False),
        ("messages", None, None, False),
        # A bot that answers once shows its answer whoever sent the turn.
        ("one_answer", "system", None, False),
    ],
)
def test_only_a_server_turn_of_a_bot_that_answers_in_messages_shows_only_its_posts(
    style, query_type, platform, expected
):
    bot = BotTurn.of_row({**_BOT_ROW, "settings": {"reply_style": style}})
    assert bot.shows_only_posts(query_type, platform) is expected
