"""The thread list's item, built from any thread row: a list's, which carries
the turn count and the latest attempt's columns, or a single read's, which
leaves them out."""

from __future__ import annotations

from typing import Any

from src.server.contracts.thread_lifecycle import project_lifecycle
from src.server.models.bot import bot_fields
from src.server.models.conversation import WorkspaceThreadListItem


def _lifecycle_fields(row: dict) -> dict:
    """Derive the lifecycle enrichment from a list row carrying the
    latest-attempt LATERAL columns; {} when the row wasn't enriched (detail,
    rename and external-id sites, whose model fields are optional)."""
    if "latest_run_seq" not in row:
        return {}
    return dict(project_lifecycle(row))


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
        **bot_fields(row.get("bot_id"), row.get("bot_role")),
        **_lifecycle_fields(row),
    )
