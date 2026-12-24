"""Generic async retry utility with exponential backoff."""

import asyncio
import time
from collections.abc import Awaitable, Callable
from enum import Enum
from typing import Any

import structlog

from harness.core.sandbox.runtime import (
    CALL_DEADLINE_S,
    SandboxGoneError,
    SandboxHostUnavailableError,
    SandboxStillStartingError,
    SandboxTransientError,
)

logger = structlog.get_logger(__name__)


class RetryPolicy(str, Enum):
    """Retry behaviour for sandbox operations."""

    SAFE = "safe"  # Idempotent operations — auto-retry with backoff
    UNSAFE = "unsafe"  # Mutating operations — raise on first transient error


async def async_retry_with_backoff(
    func: Callable[..., Any],
    *args: Any,
    retry_policy: RetryPolicy,
    is_transient: Callable[[Exception], bool],
    on_transient: Callable[[], Awaitable[None]] | None = None,
    rebind: Callable[[Callable[..., Any]], Callable[..., Any]] | None = None,
    retries: int = 5,
    initial_delay_s: float = 0.25,
    total_timeout: float = CALL_DEADLINE_S,
    retry_window: float = CALL_DEADLINE_S,
    cut_attempts: bool = True,
    **kwargs: Any,
) -> Any:
    """Retry *func* with exponential backoff on transient errors.

    Args:
        func: Async callable to invoke.
        *args: Positional arguments forwarded to *func*.
        retry_policy: SAFE retries automatically; UNSAFE raises immediately.
        is_transient: Predicate — return True if the exception is transient.
        on_transient: Optional async callback invoked once after the first
            transient error (e.g. to trigger a reconnect).
        rebind: Optional hook applied to *func* after ``on_transient`` runs. A
            reconnect can replace the object *func* was bound to, leaving the
            remaining attempts pointed at a dead receiver; the hook re-resolves it.
        retries: Maximum number of attempts.
        initial_delay_s: Backoff seed (doubles each attempt).
        total_timeout: Deadline in seconds at which a running attempt is cut
            off. A reconnect that served the call is not counted, since it has
            its own budget.
        retry_window: Seconds from the call's start past which no new attempt
            begins, however long the deadline. A long command's deadline is
            not a licence to rerun it late: its first run may still be going
            on the machine, and two would write the same files.
        cut_attempts: Whether an attempt still running at the deadline is cut
            off. False leaves an attempt to the call itself, as a provider's
            create, start or stop is bounded by its own timeout and is unsafe
            to abandon halfway.
        **kwargs: Keyword arguments forwarded to *func*.

    Returns:
        The return value of *func* on success.

    Raises:
        SandboxGoneError: When *func* or the reconnect callback determines the
            sandbox no longer exists — propagated so the caller can recover rather
            than burning every remaining attempt against a sandbox that is not there.
        SandboxHostUnavailableError: When the reconnect callback finds the
            sandbox's host not answering, which no attempt within this budget
            outlasts. ``SandboxStillStartingError`` when it gave up waiting on a
            reconnect that goes on, which another attempt would only wait on again.
        SandboxTransientError: When retries or timeout are exhausted, or when
            an UNSAFE policy encounters a transient error.
    """
    started = time.monotonic()
    deadline = started + total_timeout
    window_end = min(started + retry_window, deadline)
    delay_s = initial_delay_s
    on_transient_called = False
    # Chained into a deadline reached between attempts or within one, so the
    # caller still reads why the earlier attempt failed (a machine that did
    # not answer) rather than only that time ran out.
    last_error: Exception | None = None

    def timed_out(now: float) -> SandboxTransientError:
        limit = total_timeout if now >= deadline else min(retry_window, total_timeout)
        return SandboxTransientError(f"Operation timed out after {limit:g}s")

    for attempt in range(1, retries + 1):
        now = time.monotonic()
        if now >= window_end:
            raise timed_out(now) from last_error

        cap = asyncio.timeout(deadline - now if cut_attempts else None)
        try:
            async with cap:
                return await func(*args, **kwargs)
        except Exception as e:
            # Our cap, whatever the call turned its cancel into (an SDK may
            # raise its own timeout error): the deadline is spent, so no retry.
            if cap.expired():
                raise timed_out(deadline) from (last_error or e)
            last_error = e
            # Gone is a verdict, whatever words its reason carries; the
            # transient check scans messages for "timed out" and the like.
            if isinstance(e, SandboxGoneError) or not is_transient(e):
                raise

            # Fire the on_transient callback at most once.
            if on_transient is not None and not on_transient_called:
                reconnect_started = time.monotonic()
                try:
                    await on_transient()
                    on_transient_called = True
                except (
                    SandboxGoneError,
                    SandboxHostUnavailableError,
                    SandboxStillStartingError,
                ):
                    # The reconnect proved the sandbox is gone, or that its host
                    # does not answer, or it is still running past what a call
                    # waits: a verdict, not a callback failure. Swallowing it
                    # costs four more doomed attempts, each paying a reconnect's
                    # connect timeout again, and hands the caller a generic
                    # transient in place of the reason, so the recovery path
                    # that recreates a gone sandbox never runs and the person is
                    # never told the machine is unreachable.
                    raise
                except Exception as cb_err:
                    logger.debug(
                        "on_transient callback failed",
                        error=str(cb_err),
                    )
                else:
                    if rebind is not None:
                        func = rebind(func)
                    # A reconnect that served the call does not spend its
                    # deadline; one that took longer than the deadline would
                    # otherwise fail the call it had just made servable. The
                    # retry window stays fixed from the call's start, since a
                    # first run may still be writing on the machine. A failed
                    # reconnect is counted, so it cannot stretch the call.
                    deadline += time.monotonic() - reconnect_started
                    window_end = min(started + retry_window, deadline)
                    # The machine answered the reconnect, so the failure before
                    # it no longer says why a later attempt ran out.
                    last_error = None

            if retry_policy == RetryPolicy.UNSAFE:
                message = (
                    "Sandbox disconnected during unsafe operation; not retrying automatically"
                )
                logger.warning(
                    message,
                    func=getattr(func, "__name__", str(func)),
                    attempt=attempt,
                    error=str(e),
                )
                raise SandboxTransientError(message) from e

            if attempt == retries:
                raise SandboxTransientError(
                    "Transient sandbox transport error; operation failed after retries"
                ) from e

            logger.debug(
                "Retrying after transient error",
                func=getattr(func, "__name__", str(func)),
                attempt=attempt,
                error=str(e),
            )
            now = time.monotonic()
            remaining = window_end - now
            if remaining <= 0:
                raise timed_out(now) from e
            await asyncio.sleep(min(delay_s, remaining))
            delay_s *= 2

    # Should be unreachable, but guard defensively.
    raise SandboxTransientError("Transient sandbox transport error")
