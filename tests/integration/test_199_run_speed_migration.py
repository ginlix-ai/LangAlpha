"""199 against real PostgreSQL: Fast mode on and off become speeds, wherever a
row held them, and the documented rollback gives them back."""

from __future__ import annotations

import json
import uuid

import psycopg
import pytest

from tests.integration.test_113_claude_code_no_api_key_migration import _alembic, scratch  # noqa: F401

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

#: user -> (model_preference, other_preference) before, then model_preference after
PREFS = {
    "u-fast": ({"fast_mode": True, "preferred_model": "m"}, {}, {"speed": "fast", "preferred_model": "m"}),
    # Off is the default, so the account need not say it.
    "u-off": ({"fast_mode": False}, {}, {}),
    "u-null": ({"fast_mode": None}, {}, {}),
    "u-profiles": (
        {"profiles": {"a": {"fast_mode": True}, "b": {"fast_mode": False, "reasoning_effort": "low"}, "c": {}}},
        {},
        {"profiles": {"a": {"speed": "fast"}, "b": {"speed": "standard", "reasoning_effort": "low"}, "c": {}}},
    ),
    "u-odd": ({"profiles": {"a": "x", "b": {"fast_mode": True}}}, {}, {"profiles": {"a": "x", "b": {"speed": "fast"}}}),
    "u-legacy": ({"preferred_model": "m"}, {"fast_mode": True, "search_depth": "deep"}, {"preferred_model": "m", "speed": "fast"}),
    "u-legacy-loses": ({"fast_mode": False}, {"fast_mode": True}, {}),
    "u-none": ({"preferred_model": "m"}, {}, {"preferred_model": "m"}),
}
#: what a thread held -> its speed after
THREADS = {None: None, True: "fast", False: "standard"}


async def _all(uri: str, sql: str) -> dict:
    async with await psycopg.AsyncConnection.connect(uri, autocommit=True) as conn:
        return dict(await (await conn.execute(sql)).fetchall())


async def test_fast_mode_becomes_a_speed_and_comes_back(scratch):  # noqa: F811
    await _alembic(scratch, "upgrade", "198")
    workspace = uuid.uuid4()
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as conn:
        for user, (model, other, _) in PREFS.items():
            await conn.execute("INSERT INTO users (user_id, email) VALUES (%s, %s)", (user, f"{user}@example.com"))
            await conn.execute(
                "INSERT INTO user_preferences (user_id, model_preference, other_preference) VALUES (%s, %s, %s)",
                (user, json.dumps(model), json.dumps(other)),
            )
        await conn.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name, status) VALUES (%s, 'u-fast', 'w', 'unbound')",
            (workspace,),
        )
        for index, fast in enumerate(THREADS):
            await conn.execute(
                "INSERT INTO conversation_threads"
                " (conversation_thread_id, workspace_id, current_status, thread_index, title, fast_mode)"
                " VALUES (%s, %s, 'completed', %s, %s, %s)",
                (uuid.uuid4(), workspace, index, str(fast), fast),
            )

    await _alembic(scratch, "upgrade", "199")

    assert await _all(scratch, "SELECT user_id, model_preference FROM user_preferences") == {
        user: after for user, (_, _, after) in PREFS.items()
    }
    assert (await _all(scratch, "SELECT user_id, other_preference FROM user_preferences"))["u-legacy"] == {
        "search_depth": "deep"
    }
    assert await _all(scratch, "SELECT title, speed FROM conversation_threads") == {
        str(fast): speed for fast, speed in THREADS.items()
    }

    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as conn:
        await conn.execute("UPDATE conversation_threads SET speed = 'flex' WHERE title = 'True'")
        await conn.execute(
            """UPDATE user_preferences SET model_preference = '{"speed": "flex"}' WHERE user_id = 'u-none'"""
        )
    await _alembic(scratch, "downgrade", "198")

    back = await _all(scratch, "SELECT user_id, model_preference FROM user_preferences")
    assert back["u-fast"] == PREFS["u-fast"][0]
    assert back["u-profiles"] == PREFS["u-profiles"][0]
    # Flex, which that build does not know, follows its default.
    assert back["u-none"] == {}
    assert await _all(scratch, "SELECT title, fast_mode FROM conversation_threads") == {
        "None": None, "True": None, "False": False,
    }
