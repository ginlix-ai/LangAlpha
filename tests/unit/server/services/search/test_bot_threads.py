"""A bot's threads are found like any other, and say whose they are as the
thread lists do: its own conversation, or work it handed off."""

from datetime import datetime, timezone

import pytest

from src.server.database.search import read
from src.server.services.search import query

pytestmark = pytest.mark.asyncio

BOT = "6f1c2a3e-0000-4000-8000-0000000000b0"


def _match(thread_id: str, *, bot_id: str | None = None, conversation: bool = False) -> read.ThreadMatch:
    return read.ThreadMatch(
        thread_id=thread_id,
        workspace_id="6f1c2a3e-0000-4000-8000-0000000000ff",
        workspace_name="Home",
        title="Ada",
        automation_name=None,
        updated_at=datetime(2026, 12, 13, tzinfo=timezone.utc),
        is_pinned=False,
        has_title=True,
        handle=None,
        bot_id=bot_id,
        bot_role=None if bot_id is None else "conversation" if conversation else "work",
    )


async def test_thread_hits_carry_the_bot_fields_the_lists_carry(monkeypatch):
    rows = [
        _match("6f1c2a3e-0000-4000-8000-000000000001", bot_id=BOT, conversation=True),
        _match("6f1c2a3e-0000-4000-8000-000000000002", bot_id=BOT),
        _match("6f1c2a3e-0000-4000-8000-000000000003"),
    ]

    async def search_threads(*_args, **_kwargs):
        return rows

    monkeypatch.setattr(query.db, "search_threads", search_threads)
    answer = await query.search("u1", "ada", kinds=["threads"], limit=10)
    assert [(hit.bot_id, hit.bot_role) for hit in answer.threads] == [
        (BOT, "conversation"),
        (BOT, "work"),
        (None, None),
    ]


async def test_turn_hits_carry_their_threads_bot_fields(monkeypatch):
    def turn(thread_id: str, **bot) -> read.TurnMatch:
        return read.TurnMatch(
            thread_id=thread_id,
            thread_title="Ada",
            workspace_id="6f1c2a3e-0000-4000-8000-0000000000ff",
            workspace_name="Home",
            turn_index=0,
            turn_at=datetime(2026, 12, 13, tzinfo=timezone.utc),
            in_user=True,
            text="ask ada",
            is_pinned=False,
            has_title=True,
            **bot,
        )

    rows = [
        turn("6f1c2a3e-0000-4000-8000-000000000001", bot_id=BOT, bot_role="conversation"),
        turn("6f1c2a3e-0000-4000-8000-000000000003"),
    ]

    async def search_turns(*_args, **_kwargs):
        return rows

    monkeypatch.setattr(query.db, "search_turns", search_turns)
    answer = await query.search("u1", "ada", kinds=["turns"], limit=10)
    assert [(hit.bot_id, hit.bot_role) for hit in answer.turns] == [(BOT, "conversation"), (None, None)]
