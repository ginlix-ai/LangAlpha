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

from src.server.database.shared_workspaces import is_holder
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


def called_label(bot: Mapping[str, Any]) -> str:
    """A bot a post called, one of its row's ``to_bots``."""
    return bot_label(bot.get("name"), bot.get("handle"), bot.get("owner_id"), bot.get("owner_name"))


def _joined(names: list[str]) -> str:
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} and {names[-1]}"


def _owner_label(bot: Mapping[str, Any]) -> str:
    """Whose bot one of a row's ``to_bots`` is. A workspace bot moves, and
    the bot's work here is read by everyone who reaches the chat, so where
    it lives now is named only where the row says the chat may be told it
    (``database.thread_posts.home_workspace_sql``)."""
    if is_holder(bot.get("owner_id")) and not bot.get("home_workspace_id"):
        return "another workspace"
    return member_label(str(bot.get("owner_id")), bot.get("owner_name"))


def post_recipients(row: Mapping[str, Any], *, leave_out: Optional[str] = None) -> Optional[str]:
    """The bots a member's post called but ``leave_out``, by owner in the
    post's order: ``Ada (@ada) and Rex (@rex), bots of Bo Bell (e950ac)``,
    owners apart by ``;``. None for none (a bot's post, or one whose bots
    are gone)."""
    if row.get("author_kind") == "bot":
        return None
    owners: dict[str, list[str]] = {}
    for b in row.get("to_bots") or ():
        if b.get("bot_id") != leave_out:
            owners.setdefault(_owner_label(b), []).append(f"{b.get('name') or 'A bot'} (@{b.get('handle')})")
    return "; ".join(
        f"{_joined(names)}, bot{'s' if len(names) > 1 else ''} of {owner}"
        for owner, names in owners.items()
    ) or None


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
