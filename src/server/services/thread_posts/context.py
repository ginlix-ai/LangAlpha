"""A group chat's writers, named for a bot that was not there.

A member is called by their sender tag's label, ``Bo Bell (e950ac)``, and a
bot by its handle and its owner's label, ``Ada (@ada), bot of Bo Bell
(e950ac)``: names repeat, and two members' bots may share a handle, so a
name alone never says who. The call's frame quotes its body escaped as
``report_back.agent_message`` escapes another agent's text, so nothing
quoted can close the element around it or pass for the harness's own words;
a bot reads the chat's messages through ``thread_posts.history``.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Optional

from src.server.services.report_back.agent_message import escape_body, quote_name
from src.server.services.shared_workspaces.turn import member_label


def bot_label(
    name: Optional[str], handle: Optional[str], owner_id: Any, owner_name: Optional[str]
) -> str:
    return f"{name or 'A bot'} (@{handle}), bot of {member_label(str(owner_id), owner_name)}"


def post_author(row: Mapping[str, Any]) -> str:
    """Who wrote a post (a ``database.thread_posts`` row, or a writer)."""
    if row.get("author_kind") == "bot":
        return bot_label(
            row.get("bot_name"), row.get("bot_handle"), row["user_id"], row.get("user_name")
        )
    return member_label(str(row["user_id"]), row.get("user_name"))


def post_recipient(row: Mapping[str, Any]) -> Optional[str]:
    """The bot a member's post called, or None (a bot's post, or one whose
    bot is gone)."""
    if row.get("author_kind") == "bot" or not row.get("to_bot_name"):
        return None
    return bot_label(
        row["to_bot_name"], row.get("to_bot_handle"), row.get("to_bot_owner_id"),
        row.get("to_bot_owner_name"),
    )


def quoted_row(row: Mapping[str, Any]) -> Optional[dict[str, Any]]:
    """The writer of the post ``row`` quotes, as a row of its own that
    :func:`post_author` reads, or None (no quote, or its original gone)."""
    if row.get("quote_post_id") is None or row.get("quote_author_kind") is None:
        return None
    return {
        key: row.get(f"quote_{key}")
        for key in ("author_kind", "user_id", "user_name", "bot_id", "bot_name", "bot_handle")
    }


def quote(tag: str, body: str, **attrs: Optional[str]) -> str:
    """``body`` as the element ``tag``, its attributes and text escaped."""
    named = "".join(f' {key}="{quote_name(value)}"' for key, value in attrs.items() if value)
    return f"<{tag}{named}>\n{escape_body(body)}\n</{tag}>"
