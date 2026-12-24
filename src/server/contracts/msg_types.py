"""The producer a conversation row names in ``msg_type``.

``conversation_threads.msg_type`` and ``conversation_usages.msg_type`` carry a
CHECK, and the run and query rows keep a copy in their ``metadata``. Readers
tell only a subagent's row (``'task'``) from the rest, so every other value
reads as the main agent's.
"""

from __future__ import annotations

#: A thread the agent runs on, and the usage, run and query rows of its turns.
AGENT_MSG_TYPE = "agent"

#: The same producer in rows written before this release, and by the build
#: before this one while it drains. Migration 160's CHECK takes both until a
#: later revision narrows it, and
#: ``scripts/ops/rewrite_msg_type.py`` rewrites them.
EARLIER_AGENT_MSG_TYPE = "ptc"
