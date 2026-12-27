"""A thread's row as the reads that authorize and route a turn give it."""

from __future__ import annotations

from typing import Any

#: What ``threads_read.get_thread_auth_meta`` selects, on a plain thread of a
#: live workspace. Readers index the columns that decide who may read a
#: thread, so a stub that leaves one out raises, as a read that does would.
_PLAIN: dict[str, Any] = {
    "is_shared": False,
    "msg_type": "agent",
    "llm_model": None,
    "reasoning_effort": None,
    "fast_mode": None,
    "title": None,
    "created_at": None,
    "bot_id": None,
    "bot_role": None,
    "bot_member_id": None,
    "bot_chat_id": None,
    "workspace_shared_at": None,
    "group_chat": False,
    "is_side_chat": None,
    "workspace_status": "running",
}


def thread_row(**columns: Any) -> dict[str, Any]:
    return {**_PLAIN, **columns}
