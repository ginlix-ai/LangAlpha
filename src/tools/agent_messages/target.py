"""Reading ``message_agent``'s ``to``: a thread id, or a link to the thread.

The app's "Copy link" gives ``https://<host>/chat/t/<thread id>``, and the
agent links a thread as ``[title](/chat/t/<thread id>)``, so any text holding
``/chat/t/<uuid>`` names that thread, whatever comes before or after it.
"""

from __future__ import annotations

import re
import uuid

_UUID = r"[0-9a-fA-F]{8}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{12}"
_LINK = re.compile(rf"/chat/t/({_UUID})(?![0-9a-fA-F-])")


def parse_thread_target(to: str) -> str | None:
    """The thread id ``to`` names, canonical, or None when it names none."""
    text = (to or "").strip().strip("<>").strip()
    if not text:
        return None
    found = _LINK.search(text)
    candidate = found.group(1) if found else text
    try:
        return str(uuid.UUID(candidate))
    except ValueError:
        return None
