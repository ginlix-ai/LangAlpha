"""193 against real PostgreSQL: the sign-ins go, every stored choice of a
model on them reads as unset, and their owners alone are told.

Seeds a database at 192, upgrades it and reads each row back, then runs the
documented rollback. The preference rules themselves are pinned in
``tests/unit/migrations/test_193_retire_claude_sign_in.py``.
"""

from __future__ import annotations

import json
import uuid

import psycopg
import pytest

from tests.integration.test_113_claude_code_no_api_key_migration import _alembic, scratch  # noqa: F401

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

SIGNED = "claude-opus-5-6-oauth"
#: One retired before the sign-in was, with the 1M context window.
LONG = "claude-opus-4-6-oauth-1m"
OTHER = "claude-opus-5-6"
CUSTOM = [{"name": SIGNED, "provider": "anthropic"}]
#: A name two users gave a custom model, on the sign-in and on a key.
ALIAS = "my-opus"
#: A custom provider, whose own name can be picked as a model.
BUILT = "my-claude"
OWN_PROVIDER = [{"name": SIGNED, "parent_provider": "anthropic"}]

#: user -> (their sign-ins, model_preference, other_preference), None for no row
USERS = {
    "u-both": (("claude-oauth", "claude-code"), {"preferred_model": SIGNED}, {"starred_models": [SIGNED, LONG]}),
    "u-no-prefs": (("claude-oauth",), None, None),
    "u-codex": (("codex-oauth",), {"preferred_model": OTHER}, {}),
    "u-custom": ((), {"preferred_model": SIGNED, "custom_models": CUSTOM}, {}),
    "u-alias": (("claude-oauth",), {"custom_models": [{"name": ALIAS, "provider": "claude-oauth"}]}, {}),
    "u-alias-key": ((), {"custom_models": [{"name": ALIAS, "provider": "anthropic"}]}, {}),
    "u-odd": ((), {"preferred_model": SIGNED, "custom_models": [{"name": ["x"], "provider": []}]}, {}),
    "u-custom-legacy": ((), {}, {"custom_models": CUSTOM}),
    "u-alias-derived": (
        ("claude-oauth",),
        {
            "preferred_model": ALIAS,
            "custom_providers": [{"name": "my-claude", "parent_provider": "claude-oauth"}],
            "custom_models": [{"name": ALIAS, "provider": "my-claude"}],
        },
        {},
    ),
    "u-own-provider": ((), {"preferred_model": SIGNED, "custom_providers": OWN_PROVIDER}, {}),
    "u-provider-name": (
        (),
        {"preferred_model": BUILT, "custom_providers": [{"name": BUILT, "parent_provider": "claude-oauth"}]},
        {},
    ),
}
#: What each user's thread, automation, subagent and workspace bot name.
NAMED = {user: ALIAS if "alias" in user else SIGNED for user in USERS} | {"u-no-prefs": LONG, "u-provider-name": BUILT}


async def _seed(conn) -> dict[str, dict[str, uuid.UUID]]:
    """Each user's own thread, thread and bot in a shared workspace, automation
    and subagent, all naming its NAMED model."""
    ids: dict[str, dict[str, uuid.UUID]] = {}
    for user, (sign_ins, model, other) in USERS.items():
        await conn.execute("INSERT INTO users (user_id, email) VALUES (%s, %s)", (user, f"{user}@example.com"))
        if model is not None:
            await conn.execute(
                "INSERT INTO user_preferences (user_id, model_preference, other_preference) VALUES (%s, %s, %s)",
                (user, json.dumps(model), json.dumps(other)),
            )
        for provider in sign_ins:
            await conn.execute(
                "INSERT INTO user_oauth_tokens (user_id, provider, access_token, refresh_token, account_id, expires_at)"
                " VALUES (%s, %s, 'x', 'x', '', NOW())",
                (user, provider),
            )
        workspace, thread = uuid.uuid4(), uuid.uuid4()
        await conn.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name, status) VALUES (%s, %s, 'w', 'unbound')",
            (workspace, user),
        )
        await conn.execute(
            "INSERT INTO conversation_threads (conversation_thread_id, workspace_id, current_status, thread_index, llm_model)"
            " VALUES (%s, %s, 'completed', 0, %s)",
            (thread, workspace, NAMED[user]),
        )
        automation = (
            await (
                await conn.execute(
                    "INSERT INTO automations (user_id, name, trigger_type, instruction, llm_model)"
                    " VALUES (%s, 'a', 'cron', 'do', %s) RETURNING automation_id",
                    (user, NAMED[user]),
                )
            ).fetchone()
        )[0]
        await conn.execute(
            "INSERT INTO user_subagents (user_id, name, kind, fields, updated_by) VALUES (%s, 's', 'custom', %s, 'user')",
            (user, json.dumps({"model": NAMED[user], "effort": "high"})),
        )
        ids[user] = {"thread": thread, "automation": automation}
    # A shared workspace belongs to a holder who is no person; its threads and
    # bots name the models of whoever started or made them.
    shared = uuid.uuid4()
    await conn.execute("INSERT INTO users (user_id, email) VALUES ('shared-w', 'shared-w@example.com')")
    await conn.execute(
        "INSERT INTO workspaces (workspace_id, user_id, name, status) VALUES (%s, 'shared-w', 'w', 'unbound')", (shared,)
    )
    for index, user in enumerate(USERS):
        ids[user]["shared_thread"] = uuid.uuid4()
        await conn.execute(
            "INSERT INTO conversation_threads"
            " (conversation_thread_id, workspace_id, current_status, thread_index, llm_model, created_by)"
            " VALUES (%s, %s, 'completed', %s, %s, %s)",
            (ids[user]["shared_thread"], shared, index, NAMED[user], user),
        )
        ids[user]["bot"] = uuid.uuid4()
        await conn.execute(
            "INSERT INTO bots"
            " (bot_id, user_id, name, handle, description, reach, workspace_id, created_by, llm_model, reasoning_effort)"
            " VALUES (%s, 'shared-w', 'b', %s, 'd', 'workspace', %s, %s, %s, 'high')",
            (ids[user]["bot"], user, shared, user, NAMED[user]),
        )
    return ids


async def _one(conn, sql: str, *params):
    row = await (await conn.execute(sql, params)).fetchone()
    return row[0] if row else None


async def test_the_sign_in_and_every_choice_made_on_it_go(scratch):  # noqa: F811
    await _alembic(scratch, "upgrade", "192")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as conn:
        ids = await _seed(conn)
    await _alembic(scratch, "upgrade", "193")

    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as conn:
        tokens = await (await conn.execute("SELECT user_id, provider FROM user_oauth_tokens ORDER BY 1, 2")).fetchall()
        assert tokens == [("u-both", "claude-code"), ("u-codex", "codex-oauth")]

        rows = await (
            await conn.execute("SELECT user_id, model_preference, other_preference FROM user_preferences")
        ).fetchall()
        assert {user: (model, other) for user, model, other in rows} == {
            "u-both": ({}, {"starred_models": [], "claude_sign_in_retired": True}),
            "u-no-prefs": ({}, {"claude_sign_in_retired": True}),
            "u-codex": ({"preferred_model": OTHER}, {}),
            "u-custom": ({"preferred_model": SIGNED, "custom_models": CUSTOM}, {}),
            "u-alias": ({"custom_models": []}, {"claude_sign_in_retired": True}),
            "u-alias-key": ({"custom_models": [{"name": ALIAS, "provider": "anthropic"}]}, {}),
            "u-odd": ({"custom_models": [{"name": ["x"], "provider": []}]}, {}),
            "u-custom-legacy": ({}, {"custom_models": CUSTOM}),
            "u-alias-derived": ({"custom_providers": [], "custom_models": []}, {"claude_sign_in_retired": True}),
            "u-own-provider": ({"preferred_model": SIGNED, "custom_providers": OWN_PROVIDER}, {}),
            "u-provider-name": ({"custom_providers": []}, {}),
        }

        for user, own in ids.items():
            kept = NAMED[user] if user in ("u-custom", "u-custom-legacy", "u-alias-key", "u-own-provider") else None
            thread, shared_thread = [
                await _one(
                    conn, "SELECT llm_model FROM conversation_threads WHERE conversation_thread_id = %s", own[which]
                )
                for which in ("thread", "shared_thread")
            ]
            automation = await _one(
                conn, "SELECT llm_model FROM automations WHERE automation_id = %s", own["automation"]
            )
            bot = await _one(conn, "SELECT llm_model FROM bots WHERE bot_id = %s", own["bot"])
            fields = await _one(conn, "SELECT fields FROM user_subagents WHERE user_id = %s", user)
            assert (thread, shared_thread, bot, automation, fields.get("model")) == (kept,) * 5, user
            assert fields["effort"] == "high"

    await _alembic(scratch, "downgrade", "192")
    async with await psycopg.AsyncConnection.connect(scratch, autocommit=True) as conn:
        assert not await _one(
            conn, "SELECT COUNT(*) FROM user_preferences WHERE other_preference ? 'claude_sign_in_retired'"
        )
