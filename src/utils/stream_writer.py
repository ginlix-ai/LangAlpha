"""The running graph's custom stream, for code that may also run outside one."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any


def current_stream_writer() -> Callable[[Any], None] | None:
    """LangGraph's stream writer, or None outside a streaming graph run
    (tests, sync invocations)."""
    try:
        from langgraph.config import get_stream_writer

        return get_stream_writer()
    except Exception:
        return None
