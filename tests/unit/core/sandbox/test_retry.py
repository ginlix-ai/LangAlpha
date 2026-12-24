"""
Tests for harness.core.sandbox.retry — async_retry_with_backoff utility.

Covers:
- Succeeds on first try
- Retries on transient errors (SAFE policy)
- UNSAFE policy raises SandboxTransientError immediately
- Non-transient errors raise immediately
- on_transient callback invoked
- Total timeout exceeded
- Max retries exceeded
"""

from unittest.mock import AsyncMock

import pytest

from harness.core.sandbox.sandbox import SandboxTransientError
from harness.core.sandbox.retry import RetryPolicy, async_retry_with_backoff
from harness.core.sandbox.runtime import SandboxGoneError, SandboxHostUnavailableError


class TestAsyncRetryWithBackoff:
    @pytest.mark.asyncio
    async def test_succeeds_first_try(self):
        async def ok():
            return "success"

        result = await async_retry_with_backoff(
            ok,
            retry_policy=RetryPolicy.SAFE,
            is_transient=lambda _: True,
        )
        assert result == "success"

    @pytest.mark.asyncio
    async def test_retries_on_transient_error(self):
        call_count = 0

        async def flaky():
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise ConnectionError("reset")
            return "ok"

        result = await async_retry_with_backoff(
            flaky,
            retry_policy=RetryPolicy.SAFE,
            is_transient=lambda e: isinstance(e, ConnectionError),
            initial_delay_s=0.01,
        )
        assert result == "ok"
        assert call_count == 3

    @pytest.mark.asyncio
    async def test_gone_is_raised_even_when_its_reason_reads_transient(self):
        call_count = 0

        async def gone():
            nonlocal call_count
            call_count += 1
            raise SandboxGoneError("sb-1", "container start timed out")

        with pytest.raises(SandboxGoneError):
            await async_retry_with_backoff(
                gone,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: "timed out" in str(e),
                initial_delay_s=0.01,
            )
        assert call_count == 1

    @pytest.mark.asyncio
    async def test_unsafe_policy_no_retry(self):
        """UNSAFE policy raises SandboxTransientError on first transient error."""
        call_count = 0

        async def fail():
            nonlocal call_count
            call_count += 1
            raise ConnectionError("reset")

        with pytest.raises(SandboxTransientError, match="unsafe"):
            await async_retry_with_backoff(
                fail,
                retry_policy=RetryPolicy.UNSAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
            )
        assert call_count == 1

    @pytest.mark.asyncio
    async def test_non_transient_error_raises_immediately(self):
        """Non-transient errors should propagate without retry."""
        call_count = 0

        async def bad():
            nonlocal call_count
            call_count += 1
            raise ValueError("bad argument")

        with pytest.raises(ValueError, match="bad argument"):
            await async_retry_with_backoff(
                bad,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
            )
        assert call_count == 1

    @pytest.mark.asyncio
    async def test_on_transient_callback_called(self):
        callback_called = False

        async def on_transient():
            nonlocal callback_called
            callback_called = True

        call_count = 0

        async def flaky():
            nonlocal call_count
            call_count += 1
            if call_count < 2:
                raise ConnectionError("reset")
            return "ok"

        result = await async_retry_with_backoff(
            flaky,
            retry_policy=RetryPolicy.SAFE,
            is_transient=lambda e: isinstance(e, ConnectionError),
            on_transient=on_transient,
            initial_delay_s=0.01,
        )
        assert result == "ok"
        assert callback_called is True

    @pytest.mark.asyncio
    async def test_total_timeout_exceeded(self):
        """Should raise SandboxTransientError when total_timeout is exceeded."""
        async def always_fail():
            raise ConnectionError("timeout test")

        with pytest.raises(SandboxTransientError, match="timed out"):
            await async_retry_with_backoff(
                always_fail,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                total_timeout=0.0,  # Immediate timeout
                retries=5,
            )

    @pytest.mark.asyncio
    async def test_a_deadline_reached_between_attempts_keeps_the_last_error(self):
        """The budget ran out while waiting to try again: the timeout raised
        there carried no cause, so a machine that did not answer read as a
        plain transport failure."""
        async def always_fail():
            raise ConnectionError("machine silent")

        with pytest.raises(SandboxTransientError, match="timed out") as raised:
            await async_retry_with_backoff(
                always_fail,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                initial_delay_s=1.0,
                total_timeout=0.05,
                retries=5,
            )
        assert isinstance(raised.value.__cause__, ConnectionError)

    @pytest.mark.asyncio
    async def test_max_retries_exceeded(self):
        """Should raise SandboxTransientError after exhausting retries."""
        call_count = 0

        async def always_fail():
            nonlocal call_count
            call_count += 1
            raise ConnectionError("always fails")

        with pytest.raises(SandboxTransientError, match="after retries"):
            await async_retry_with_backoff(
                always_fail,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                retries=3,
                initial_delay_s=0.01,
                total_timeout=60.0,
            )
        assert call_count == 3

    @pytest.mark.asyncio
    async def test_on_transient_callback_called_only_once(self):
        """on_transient should be called at most once even with multiple retries."""
        callback_count = 0

        async def on_transient():
            nonlocal callback_count
            callback_count += 1

        call_count = 0

        async def flaky():
            nonlocal call_count
            call_count += 1
            if call_count < 4:
                raise ConnectionError("reset")
            return "ok"

        result = await async_retry_with_backoff(
            flaky,
            retry_policy=RetryPolicy.SAFE,
            is_transient=lambda e: isinstance(e, ConnectionError),
            on_transient=on_transient,
            initial_delay_s=0.01,
        )
        assert result == "ok"
        assert callback_count == 1

    @pytest.mark.asyncio
    async def test_a_reconnect_finding_the_host_silent_ends_the_retries(self):
        """Each further attempt would pay the reconnect's connect timeout again,
        and the person would read a generic transient for the reason."""
        verdict = SandboxHostUnavailableError(
            "sb-1", "did not answer within 10 seconds"
        )
        on_transient = AsyncMock(side_effect=verdict)
        func = AsyncMock(side_effect=ConnectionError("reset"))

        with pytest.raises(SandboxHostUnavailableError) as raised:
            await async_retry_with_backoff(
                func,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                on_transient=on_transient,
                initial_delay_s=0.01,
            )

        assert raised.value is verdict
        assert func.await_count == 1
        assert on_transient.await_count == 1

    @pytest.mark.asyncio
    async def test_a_reconnect_that_fails_otherwise_is_retried(self):
        """A provider 5xx under the reconnect may pass; the next attempt
        reconnects again rather than reuse the client it closed."""
        on_transient = AsyncMock(side_effect=[SandboxTransientError("503"), None])
        func = AsyncMock(
            side_effect=[ConnectionError("reset"), ConnectionError("reset"), "ok"]
        )

        result = await async_retry_with_backoff(
            func,
            retry_policy=RetryPolicy.SAFE,
            is_transient=lambda e: isinstance(e, ConnectionError),
            on_transient=on_transient,
            initial_delay_s=0.01,
        )

        assert result == "ok"
        assert on_transient.await_count == 2

    @pytest.mark.asyncio
    async def test_passes_args_and_kwargs(self):
        """func should receive positional and keyword args."""
        async def add(a, b, multiplier=1):
            return (a + b) * multiplier

        result = await async_retry_with_backoff(
            add,
            3,
            4,
            retry_policy=RetryPolicy.SAFE,
            is_transient=lambda _: False,
            multiplier=2,
        )
        assert result == 14


class TestHardDeadline:
    """``total_timeout`` bounds the attempts themselves, not only the waits
    between them: a computer stop once sat 14 h on one call that never
    answered."""

    @pytest.mark.asyncio
    async def test_an_attempt_that_never_answers_is_cut_off_at_the_deadline(self):
        import asyncio

        calls = 0

        async def hangs():
            nonlocal calls
            calls += 1
            await asyncio.Event().wait()

        with pytest.raises(SandboxTransientError, match="timed out after 0.2s"):
            await async_retry_with_backoff(
                hangs,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda _: True,
                total_timeout=0.2,
            )
        assert calls == 1

    @pytest.mark.asyncio
    async def test_a_cut_reads_as_ours_whatever_the_call_turns_its_cancel_into(self):
        """An SDK can catch the cancel and raise its own timeout error, which
        reads as transient; the deadline is still spent, so nothing retries."""
        import asyncio

        calls = 0

        async def converts_cancel():
            nonlocal calls
            calls += 1
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise ConnectionError("request timed out") from None

        with pytest.raises(SandboxTransientError, match="timed out"):
            await async_retry_with_backoff(
                converts_cancel,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                total_timeout=0.2,
            )
        assert calls == 1

    @pytest.mark.asyncio
    async def test_an_attempt_left_uncut_runs_on_past_the_deadline(self):
        import asyncio

        async def slow():
            await asyncio.sleep(0.3)
            return "done"

        assert (
            await async_retry_with_backoff(
                slow,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda _: True,
                total_timeout=0.1,
                cut_attempts=False,
            )
            == "done"
        )

    @pytest.mark.asyncio
    async def test_an_attempt_left_uncut_still_starts_no_other_past_the_deadline(self):
        """A provider's start bounds each try itself, but the deadline still
        keeps a failing one from being tried five times over."""
        import asyncio

        calls = 0

        async def slow_failure():
            nonlocal calls
            calls += 1
            await asyncio.sleep(0.15)
            raise ConnectionError("start timed out")

        with pytest.raises(SandboxTransientError, match="timed out after 0.1s") as caught:
            await async_retry_with_backoff(
                slow_failure,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                initial_delay_s=0.01,
                total_timeout=0.1,
                cut_attempts=False,
            )
        assert calls == 1
        assert isinstance(caught.value.__cause__, ConnectionError)

    @pytest.mark.asyncio
    async def test_a_cut_keeps_the_earlier_failure_of_a_machine_that_did_not_answer(self):
        """The person is told the machine did not answer, which the earlier
        attempt learned, rather than only that time ran out."""
        import asyncio

        from harness.core.sandbox.providers.ssh_errors import SSHConnectError
        from harness.core.sandbox.unreachable import unreachable_code

        calls = 0

        async def silent_then_hangs():
            nonlocal calls
            calls += 1
            if calls == 1:
                raise SSHConnectError("not_connected", "asleep")
            await asyncio.Event().wait()

        with pytest.raises(SandboxTransientError, match="timed out") as caught:
            await async_retry_with_backoff(
                silent_then_hangs,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda _: True,
                initial_delay_s=0.01,
                total_timeout=0.2,
            )
        assert calls == 2
        assert unreachable_code(caught.value) == "not_connected"

    @pytest.mark.asyncio
    async def test_a_cut_after_a_served_reconnect_names_the_attempt_it_cut(self):
        """The machine answered the reconnect, so the failure before it no
        longer says why the attempt after it ran out."""
        import asyncio

        calls = 0

        async def fails_then_hangs():
            nonlocal calls
            calls += 1
            if calls == 1:
                raise ConnectionError("reset")
            await asyncio.Event().wait()

        with pytest.raises(SandboxTransientError, match="timed out") as caught:
            await async_retry_with_backoff(
                fails_then_hangs,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                on_transient=AsyncMock(),
                initial_delay_s=0.01,
                total_timeout=0.2,
            )
        assert calls == 2
        assert not isinstance(caught.value.__cause__, ConnectionError)

    @pytest.mark.asyncio
    async def test_a_long_deadline_starts_no_new_attempt_past_the_retry_window(
        self, monkeypatch
    ):
        """A transfer's exec may run for two hours, but one that failed late
        is not run again: its first run may still be writing on the machine."""
        from types import SimpleNamespace

        from harness.core.sandbox import retry

        # The module's own clock only: the event loop's stays real.
        clock = SimpleNamespace(now=0.0)
        monkeypatch.setattr(retry, "time", SimpleNamespace(monotonic=lambda: clock.now))
        calls = 0

        async def fails_late_once():
            nonlocal calls
            calls += 1
            if calls == 1:
                clock.now += 50 * 60
                raise ConnectionError("reset")
            return "ran twice"

        with pytest.raises(SandboxTransientError, match="timed out after 120s") as caught:
            await async_retry_with_backoff(
                fails_late_once,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                initial_delay_s=0.01,
                total_timeout=2 * 7200 + 60,
            )
        assert calls == 1
        assert isinstance(caught.value.__cause__, ConnectionError)

    @pytest.mark.asyncio
    async def test_a_served_reconnect_does_not_move_the_retry_window(self, monkeypatch):
        """A reconnect extends the deadline, not the window: a run that failed
        at 110 s may still be writing when a 40 s reconnect ends."""
        from types import SimpleNamespace

        from harness.core.sandbox import retry

        clock = SimpleNamespace(now=0.0)
        monkeypatch.setattr(retry, "time", SimpleNamespace(monotonic=lambda: clock.now))
        calls = 0

        async def fails_late():
            nonlocal calls
            calls += 1
            clock.now += 110
            raise ConnectionError("reset")

        async def slow_reconnect():
            clock.now += 40

        with pytest.raises(SandboxTransientError, match="timed out after 120s"):
            await async_retry_with_backoff(
                fails_late,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                on_transient=slow_reconnect,
                initial_delay_s=0.01,
                total_timeout=1000,
            )
        assert calls == 1

    @pytest.mark.asyncio
    async def test_a_long_deadline_still_retries_inside_the_window(self):
        calls = 0

        async def fails_once():
            nonlocal calls
            calls += 1
            if calls == 1:
                raise ConnectionError("reset")
            return "ok"

        assert (
            await async_retry_with_backoff(
                fails_once,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                initial_delay_s=0.01,
                total_timeout=2 * 7200 + 60,
            )
            == "ok"
        )

    @pytest.mark.asyncio
    async def test_a_failed_reconnect_does_not_stretch_the_deadline(self):
        import asyncio
        import time

        async def fails():
            raise ConnectionError("reset")

        async def slow_failed_reconnect():
            await asyncio.sleep(0.3)
            raise RuntimeError("could not reconnect")

        started = time.monotonic()
        with pytest.raises(SandboxTransientError, match="timed out"):
            await async_retry_with_backoff(
                fails,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                on_transient=slow_failed_reconnect,
                initial_delay_s=0.05,
                retries=50,
                total_timeout=0.2,
            )
        assert time.monotonic() - started < 0.45

    @pytest.mark.asyncio
    async def test_a_reconnect_does_not_spend_the_calls_deadline(self):
        """A reconnect that made the machine servable again, however long it
        took, leaves the call its attempts."""
        import asyncio

        calls = 0

        async def fails_once():
            nonlocal calls
            calls += 1
            if calls == 1:
                raise ConnectionError("reset")
            return "ok"

        async def slow_reconnect():
            await asyncio.sleep(0.4)

        assert (
            await async_retry_with_backoff(
                fails_once,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                on_transient=slow_reconnect,
                initial_delay_s=0.01,
                total_timeout=0.3,
            )
            == "ok"
        )

    @pytest.mark.asyncio
    async def test_a_reconnect_still_running_ends_the_call(self):
        from harness.core.sandbox.runtime import SandboxStillStartingError

        calls = 0

        async def fails():
            nonlocal calls
            calls += 1
            raise ConnectionError("reset")

        async def still_starting():
            raise SandboxStillStartingError("sandbox s is still starting")

        with pytest.raises(SandboxStillStartingError):
            await async_retry_with_backoff(
                fails,
                retry_policy=RetryPolicy.SAFE,
                is_transient=lambda e: isinstance(e, ConnectionError),
                on_transient=still_starting,
                initial_delay_s=0.01,
            )
        assert calls == 1
