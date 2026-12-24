"""What this package keeps in agent state, and the one way to read it.

State arrives as a plain dict on some paths and as a state object on others, so
without this every reader grows its own accessor and they drift. Decoding the
epoch itself happens once, at the state boundary in ``epoch.py``, which is also
why the checkpoint readers there share one coercion rather than each guarding
the shape of a key an older build may never have written.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

#: The per-thread epoch, written by the baseline middleware at the turn boundary.
STATE_BASELINE = "runtime_baseline"

# A context variable is the model call's own context, so it is execution
# context, not state another request reads.
_rebuilt: ContextVar[Mapping[str, Any] | None] = ContextVar("runtime_context_rebuilt", default=None)


@contextmanager
def answering_from_rebuild(update: Mapping[str, Any]) -> Iterator[None]:
    """Mark the model calls made inside as the call answering from a summary
    that kept no turn (a rebuild), ``update`` being the state the summary
    leaves (its ``_summarization_event``). Nothing in that call binds the
    system message the thread was pinned to, so whatever model answers it,
    the call takes the build's message and the baseline block a rebuild
    waited for (``rebuilt_summary``)."""
    token = _rebuilt.set(update)
    try:
        yield
    finally:
        _rebuilt.reset(token)


def rebuilt_summary() -> Mapping[str, Any] | None:
    """The state the rebuild being answered leaves, inside
    ``answering_from_rebuild``; None in any other call."""
    return _rebuilt.get()


def state_get(state: Any, key: str) -> Any:
    """One value out of agent state, whether it is a dict or an object."""
    if state is None:
        return None
    if isinstance(state, dict):
        return state.get(key)
    getter = getattr(state, "get", None)
    if callable(getter):
        try:
            return getter(key)
        except Exception:  # noqa: BLE001 - a missing key is never a turn failure
            return None
    return getattr(state, key, None)


def as_dict(value: Any) -> dict[str, Any]:
    """A checkpointed value as a dict, or empty when it is anything else."""
    return dict(value) if isinstance(value, dict) else {}
