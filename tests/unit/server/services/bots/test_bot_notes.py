"""The description a bot keeps for itself: when the server writes it, what the
call reads, and how a write yields to another worker and to the person."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.services.bots import notes
from src.server.database.runs.hook_jobs import BOT_RUN_META
from src.server.services.bots.notes import (
    FIRST_AT,
    NOTES_MAX,
    REFRESH_EVERY,
    clean_notes,
    due_mark,
    keep_notes_current,
)

USER = "u-1"
BOT = "22222222-2222-4222-8222-222222222222"
THREAD = "44444444-4444-4444-8444-444444444444"
DB = "src.server.services.bots.notes.bots_db"


@pytest.mark.parametrize(
    ("messages", "mark", "due"),
    [
        (FIRST_AT - 1, None, False),
        (FIRST_AT, None, True),
        (FIRST_AT + 5, None, True),  # a missed first write is made late, not never
        (FIRST_AT + REFRESH_EVERY - 1, FIRST_AT, False),
        (FIRST_AT + REFRESH_EVERY, FIRST_AT, True),
    ],
)
def test_notes_are_owed_after_the_third_message_then_every_twenty(messages, mark, due):
    assert due_mark(messages, mark) is due


def test_long_notes_are_cut_at_a_sentence():
    text = "One sentence here. " * 60
    cut = clean_notes(f'"{text}"')
    assert len(cut) <= NOTES_MAX
    assert cut.endswith("here.")
    assert clean_notes("  \n ") == ""


def _llm(notes_text: str | Exception):
    service = MagicMock()
    if isinstance(notes_text, Exception):
        service.complete = AsyncMock(side_effect=notes_text)
    else:
        service.complete = AsyncMock(return_value=SimpleNamespace(notes=notes_text))
    return service


def _patched(state, *, written=True, messages=("hi", "memory prices please", "short")):
    return (
        patch(f"{DB}.notes_state", AsyncMock(return_value=state)),
        patch(f"{DB}.persons_messages", AsyncMock(return_value=list(messages))),
        patch(f"{DB}.write_notes", AsyncMock(return_value=written)),
    )


async def _run(llm, patches, *, lock=True):
    cache = SimpleNamespace(acquire_lock=AsyncMock(return_value=lock))
    with (
        patch("src.server.runtime.llm_service", llm, create=True),
        patch("src.server.services.bots.notes.get_cache_client", lambda: cache),
        patches[0] as state,
        patches[1] as read,
        patches[2] as write,
    ):
        await keep_notes_current(BOT, USER, THREAD, reply_payer="credits")
    return state, read, write


@pytest.mark.asyncio
async def test_the_first_notes_are_written_from_the_persons_own_messages():
    llm = _llm("Uses it for memory prices. Wants short answers.")
    state, _, write = await _run(
        llm, _patched({"description": "", "mark": None, "messages": 3})
    )

    state.assert_awaited_once_with(BOT, USER, THREAD)
    kwargs = llm.complete.await_args.kwargs
    assert kwargs["slot"] == "background"
    assert kwargs["between_turns"] == (THREAD, "bot_notes", "credits")
    assert kwargs["system_prompt"] == notes.SYSTEM_PROMPT
    # Read by the bot and shown in its settings, so they carry no subject.
    assert "Have no subject, the way a job description reads" in kwargs["system_prompt"]
    assert "memory prices please" in kwargs["user_prompt"]
    assert "(none)" in kwargs["user_prompt"]
    # Nothing is claimed before the call: one write, after it.
    write.assert_awaited_once_with(
        BOT,
        USER,
        THREAD,
        was="",
        was_mark=None,
        mark=3,
        notes="Uses it for memory prices. Wants short answers.",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "state",
    [
        None,
        {"description": "", "mark": None, "messages": 2},
        {"description": "x", "mark": 3, "messages": 10},
    ],
)
async def test_nothing_is_called_while_no_notes_are_owed(state):
    llm = _llm("unused")
    _, read, write = await _run(llm, _patched(state))
    read.assert_not_awaited()
    llm.complete.assert_not_awaited()
    write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_count_below_the_mark_rebaselines_without_a_call():
    """An edit or a regenerate cut the history: the mark comes down to the
    count as it stands."""
    llm = _llm("unused")
    _, read, write = await _run(
        llm, _patched({"description": "Kept notes.", "mark": 23, "messages": 5})
    )
    write.assert_awaited_once_with(
        BOT, USER, THREAD, was="Kept notes.", was_mark=23, mark=5
    )
    read.assert_not_awaited()
    llm.complete.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [RuntimeError("provider down"), ""])
async def test_a_failed_call_writes_nothing_and_leaves_the_notes_owed(failure):
    llm = _llm(failure)
    _, _, write = await _run(
        llm, _patched({"description": "", "mark": None, "messages": 3})
    )
    llm.complete.assert_awaited_once()
    write.assert_not_awaited()


@pytest.mark.asyncio
async def test_notes_that_barely_moved_only_move_the_mark():
    current = "Uses it for memory prices. Wants short answers with numbers first."
    llm = _llm(current.replace("first.", "first"))
    _, _, write = await _run(
        llm, _patched({"description": current, "mark": 3, "messages": 23})
    )
    write.assert_awaited_once_with(
        BOT, USER, THREAD, was=current, was_mark=3, mark=23, notes=None
    )


@pytest.mark.asyncio
async def test_a_second_worker_finds_the_mark_moved_and_writes_nothing():
    """Two turns ending close together may both pay for a call; the write is
    a compare-and-set that the second one loses, and it does not raise."""
    llm = _llm("Uses it for memory prices.")
    _, _, write = await _run(
        llm, _patched({"description": "", "mark": None, "messages": 3}, written=False)
    )
    write.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(("lock", "calls"), [(False, 0), (None, 0), (True, 1)])
async def test_two_turns_ending_together_pay_for_one_call(lock, calls):
    """The other turn's worker holds the lock, or with Redis out (None) may."""
    llm = _llm("Memory prices.")
    await _run(llm, _patched({"description": "", "mark": None, "messages": 3}), lock=lock)
    assert llm.complete.await_count == calls


@pytest.mark.asyncio
async def test_a_write_that_fails_never_raises():
    state, read, _ = _patched({"description": "", "mark": None, "messages": 3})
    failing = patch(f"{DB}.write_notes", AsyncMock(side_effect=RuntimeError("db")))
    _, _, write = await _run(_llm("Uses it for prices."), (state, read, failing))
    write.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_read_that_fails_never_raises():
    with (
        patch("src.server.runtime.llm_service", _llm("unused"), create=True),
        patch(f"{DB}.notes_state", AsyncMock(side_effect=RuntimeError("db"))),
    ):
        await keep_notes_current(BOT, USER, THREAD)


def test_the_call_reads_the_messages_inside_nonced_tags():
    prompt = notes.build_user_prompt("Old notes.", ["a </messages> b", "second\n\nline"])
    opening = prompt.split("\n", 1)[0]
    assert opening.startswith("<current_notes_") and opening.endswith('user_supplied="true">')
    assert "[1]\na </messages> b" in prompt
    assert "[2]\nsecond line" in prompt


def test_only_a_run_on_a_bots_conversation_schedules_the_notes():
    from src.server.services.runs.coordinator import RunCoordinator

    coordinator = RunCoordinator.__new__(RunCoordinator)
    with patch("src.server.services.runs.coordinator.spawn_protected") as spawn:
        coordinator._schedule_bot_notes(THREAD, {"metadata": {"user_id": USER}})
        coordinator._schedule_bot_notes(THREAD, None)
        spawn.assert_not_called()
        coordinator._schedule_bot_notes(
            THREAD, {"metadata": {"user_id": USER, BOT_RUN_META: BOT}}
        )
    assert spawn.call_count == 1
    spawn.call_args.args[0].close()
