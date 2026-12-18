"""The thread list's item, built from any thread row: a list's, which carries
the turn count and the latest attempt's columns, or a single read's, which
leaves them out."""

from __future__ import annotations

from typing import Any

from src.server.contracts.group_chat import is_group_chat
from src.server.contracts.thread_lifecycle import project_lifecycle
from src.server.models.bot import bot_fields
from src.server.models.conversation import GroupChatLastPost, WorkspaceThreadListItem

#: How much of a group chat's newest message its row shows.
LAST_POST_CHARS = 140


def _lifecycle_fields(row: dict) -> dict:
    """Derive the lifecycle enrichment from a list row carrying the
    latest-attempt LATERAL columns; {} when the row wasn't enriched (detail,
    rename and external-id sites, whose model fields are optional)."""
    if "latest_run_seq" not in row:
        return {}
    return dict(project_lifecycle(row))


def _group_chat_fields(row: dict) -> dict:
    """A group chat's row in its list (``group_chats_for_member``): its
    newest post stands where a thread's latest run does, so the reader's
    seen cursor says whether it is unread, and no run ever shows."""
    if "latest_post_seq" not in row:
        return {}
    latest = int(row.get("latest_post_seq") or 0)
    seen = int(row.get("last_seen_run_seq") or 0)
    last_post = None
    if row.get("latest_post_id"):
        text = " ".join((row.get("last_post_text") or "").split())
        if len(text) > LAST_POST_CHARS:
            text = text[: LAST_POST_CHARS - 1].rstrip() + "…"
        last_post = GroupChatLastPost(
            author_kind=row["last_post_author_kind"],
            author_name=row.get("last_post_author_name"),
            mine=bool(row.get("last_post_mine")),
            text=text,
            created_at=row["last_post_created_at"],
            comment=bool(row.get("last_post_comment")),
            file_names=list(row.get("last_post_file_names") or ()),
            file_count=int(row.get("last_post_file_count") or 0),
        )
    return {
        "run_status": "idle",
        "latest_run_id": row.get("latest_post_id"),
        "latest_run_seq": latest,
        "last_seen_run_seq": seen,
        "unseen": latest > seen,
        "last_post": last_post,
    }


def thread_list_item(row: dict[str, Any]) -> WorkspaceThreadListItem:
    return WorkspaceThreadListItem(
        thread_id=str(row["conversation_thread_id"]),
        workspace_id=str(row["workspace_id"]),
        thread_index=row["thread_index"],
        current_status=row["current_status"],
        msg_type=row.get("msg_type"),
        title=row.get("title"),
        first_query_content=row.get("first_query_content"),
        platform=row.get("platform"),
        metadata=row.get("metadata") or {},
        is_shared=bool(row.get("is_shared", False)),
        is_pinned=bool(row.get("is_pinned", False)),
        archived_at=row.get("archived_at"),
        llm_model=row.get("llm_model"),
        latest_run_model=row.get("latest_run_model") or None,
        subagents_allowed=row["subagents_allowed"],
        reasoning_effort=row.get("reasoning_effort"),
        fast_mode=row.get("fast_mode"),
        turn_count=row.get("turn_count"),
        handle=row.get("handle"),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        group_chat=is_group_chat(row),
        **bot_fields(row.get("bot_id"), row.get("bot_role")),
        **(_group_chat_fields(row) if is_group_chat(row) else _lifecycle_fields(row)),
    )
