"""What every domain needs of the hook outbox without the drainer: the
executor registry, the lease constants and the nudge.

The tables are filled at boot, before the drainer starts, by the same calls on
every worker, and the drainer reads these very objects.
"""

from contextvars import ContextVar
from typing import Any, Awaitable, Callable, Dict, Optional

LEASE_SECONDS = 60
MAX_ATTEMPTS = 5


_EXECUTORS: Dict[str, Callable[[Dict[str, Any]], Awaitable[None]]] = {}
# Optional per-type followups once a row stops being open: run best-effort
# AFTER a successful fenced ack, or once the row is parked dead (e.g. a
# "reconcile now" wake whose whole point is that the row is no longer open).
# A failure never un-acks the job.
_CLOSE_FOLLOWUPS: Dict[str, Callable[[Dict[str, Any]], Awaitable[None]]] = {}
# Best-effort followups for a row its type settles itself at the attempts
# ceiling rather than parking it dead (a steer, ``outbox._exhaust_steers``;
# an alert, ``outbox._exhaust_alerts``).
_EXHAUST_FOLLOWUPS: Dict[str, Callable[[Dict[str, Any]], Awaitable[None]]] = {}


def register_hook_executor(
    hook_type: str,
    executor: Callable[[Dict[str, Any]], Awaitable[None]],
    *,
    on_closed: Optional[Callable[[Dict[str, Any]], Awaitable[None]]] = None,
    on_exhausted: Optional[Callable[[Dict[str, Any]], Awaitable[None]]] = None,
) -> None:
    """Bind a hook_type to its executor. Idempotent for the same function;
    a different executor for a registered type is a wiring bug — raise."""
    existing = _EXECUTORS.get(hook_type)
    if existing is not None and existing is not executor:
        raise ValueError(
            f"hook_type {hook_type!r} already registered to "
            f"{existing.__qualname__}; refusing {executor.__qualname__}"
        )
    _EXECUTORS[hook_type] = executor
    if on_closed is not None:
        _CLOSE_FOLLOWUPS[hook_type] = on_closed
    if on_exhausted is not None:
        _EXHAUST_FOLLOWUPS[hook_type] = on_exhausted


#: Set by the drainer around the job it runs, for :func:`only_waits_now`.
ONLY_WAITS: ContextVar[Optional[Callable[[], None]]] = ContextVar("outbox_only_waits", default=None)


def only_waits_now() -> None:
    """Said by an executor whose job has nothing left to do but wait, lease
    held, for the turn it started to end, or for the model, page or script a
    wakeup's check reads: the drainer then stops counting it against the slots
    every type of job shares (``hook_outbox``)."""
    if (tell := ONLY_WAITS.get()) is not None:
        tell()


# The wake of this process's drainer, handed over when the drainer is made.
_wake: Optional[Callable[[], None]] = None


def bind_drainer_wake(wake: Callable[[], None]) -> None:
    """Called by the drainer as it is made, so ``nudge`` reaches its loop."""
    global _wake
    _wake = wake


def nudge() -> None:
    """Post-commit hint that new jobs exist; the 5s poll is the backstop.

    Before this process has made a drainer there is nothing to wake, and
    nothing is lost: a drainer claims before it first waits, so its first
    pass takes any job committed before it."""
    if _wake is not None:
        _wake()
