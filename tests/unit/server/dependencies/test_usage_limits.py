"""
Tests for usage_limits dependency — service-to-service auth headers,
credit limit enforcement (platform + BYOK paths), and burst guard.
"""

from contextlib import contextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from fastapi import HTTPException


MODULE = "src.server.dependencies.usage_limits"


# ===================================================================
# Burst guard tests (_check_burst_guard + release_burst_slot)
# ===================================================================


def _mock_redis_cache(enabled=True, zcard=1):
    """Return a mock Redis cache for the ZSET burst guard tests.

    Pipeline result order mirrors the implementation:
    [zremrangebyscore, zadd, zcard, expire].
    """
    cache = MagicMock()
    cache.enabled = enabled
    cache.client = MagicMock() if enabled else None

    if enabled and cache.client:
        pipe = AsyncMock()
        pipe.zremrangebyscore = MagicMock(return_value=pipe)
        pipe.zadd = MagicMock(return_value=pipe)
        pipe.zcard = MagicMock(return_value=pipe)
        pipe.expire = MagicMock(return_value=pipe)
        pipe.execute = AsyncMock(return_value=[0, 1, zcard, True])
        cache.client.pipeline = MagicMock(return_value=pipe)
        cache.client.zrem = AsyncMock(return_value=1)

    return cache


class TestCheckBurstGuard:
    """_check_burst_guard: ZSET-membership admission (slot per request)."""

    @pytest.mark.asyncio
    async def test_under_limit_allowed_returns_slot(self):
        """Admission under the limit returns the held slot's id — the caller
        must thread it through to release_burst_slot."""
        cache = _mock_redis_cache(zcard=3)

        with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
            from src.server.dependencies.usage_limits import _check_burst_guard

            result = await _check_burst_guard("user-1", max_concurrent=10)

        assert result["allowed"] is True
        assert result["current"] == 3
        assert result["limit"] == 10
        assert result["slot_id"]
        # The slot registered in the ZSET is the one handed back.
        pipe = cache.client.pipeline()
        zadd_members = pipe.zadd.call_args[0][1]
        assert list(zadd_members.keys()) == [result["slot_id"]]

    @pytest.mark.asyncio
    async def test_at_limit_allowed(self):
        """Request landing exactly at max_concurrent is still allowed."""
        cache = _mock_redis_cache(zcard=10)

        with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
            from src.server.dependencies.usage_limits import _check_burst_guard

            result = await _check_burst_guard("user-1", max_concurrent=10)

        assert result["allowed"] is True
        assert result["current"] == 10
        assert result["slot_id"]

    @pytest.mark.asyncio
    async def test_over_limit_removes_own_member_only(self):
        """Denial rolls back the request's OWN ZSET member — never another
        in-flight request's slot (the old counter DECR could)."""
        cache = _mock_redis_cache(zcard=11)

        with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
            from src.server.dependencies.usage_limits import _check_burst_guard

            result = await _check_burst_guard("user-1", max_concurrent=10)

        assert result["allowed"] is False
        assert result["current"] == 10
        assert result["limit"] == 10
        assert "slot_id" not in result
        pipe = cache.client.pipeline()
        own_slot = list(pipe.zadd.call_args[0][1].keys())[0]
        cache.client.zrem.assert_awaited_once()
        assert cache.client.zrem.call_args[0][1] == own_slot

    @pytest.mark.asyncio
    async def test_redis_disabled_fail_open(self):
        """When Redis is disabled, burst guard allows the request."""
        cache = _mock_redis_cache(enabled=False)
        cache.client = None

        with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
            from src.server.dependencies.usage_limits import _check_burst_guard

            result = await _check_burst_guard("user-1", max_concurrent=10)

        assert result["allowed"] is True
        assert "current" not in result

    @pytest.mark.asyncio
    async def test_redis_error_fail_open(self):
        """When Redis raises an exception, burst guard allows the request."""
        cache = _mock_redis_cache()
        pipe = cache.client.pipeline()
        pipe.execute = AsyncMock(side_effect=ConnectionError("Redis down"))

        with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
            from src.server.dependencies.usage_limits import _check_burst_guard

            result = await _check_burst_guard("user-1", max_concurrent=10)

        assert result["allowed"] is True
        assert "slot_id" not in result


class TestReleaseBurstSlot:
    """release_burst_slot: idempotent ZREM of the held slot member."""

    @pytest.mark.asyncio
    async def test_release_zrems_the_held_slot(self):
        cache = _mock_redis_cache()

        with (
            patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
        ):
            from src.server.dependencies.usage_limits import release_burst_slot

            await release_burst_slot("user-1", "slot-abc")

        cache.client.zrem.assert_awaited_once()
        assert cache.client.zrem.call_args[0][1] == "slot-abc"

    @pytest.mark.asyncio
    async def test_release_without_slot_is_noop(self):
        """No slot id means fail-open admission held no member (or a legacy
        pre-cutover request): nothing to remove, never touch the ZSET."""
        cache = _mock_redis_cache()

        with (
            patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
        ):
            from src.server.dependencies.usage_limits import release_burst_slot

            await release_burst_slot("user-1")

        cache.client.zrem.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_redis_error_swallowed(self):
        """Redis errors during release are swallowed (no exception raised);
        the ZSET reap-by-score self-heals the leaked slot."""
        cache = _mock_redis_cache()
        cache.client.zrem = AsyncMock(side_effect=ConnectionError("Redis down"))

        with (
            patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
        ):
            from src.server.dependencies.usage_limits import release_burst_slot

            # Should not raise
            await release_burst_slot("user-1", "slot-abc")

    @pytest.mark.asyncio
    async def test_strict_reraises_redis_error(self):
        """strict=True (hook-outbox executor path) re-raises so the drainer
        nacks and retries — a swallowed ZREM would ack a still-held slot."""
        cache = _mock_redis_cache()
        cache.client.zrem = AsyncMock(side_effect=ConnectionError("Redis down"))

        with (
            patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
        ):
            from src.server.dependencies.usage_limits import release_burst_slot

            with pytest.raises(ConnectionError):
                await release_burst_slot("user-1", "slot-abc", strict=True)

    @pytest.mark.asyncio
    async def test_strict_raises_when_cache_unavailable(self):
        """`enabled` flips off on a failed startup connect: strict release
        must raise (drainer nack), never return as if the slot were freed."""
        cache = _mock_redis_cache(enabled=False)
        cache.client = None

        with (
            patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
        ):
            from src.server.dependencies.usage_limits import release_burst_slot

            with pytest.raises(RuntimeError):
                await release_burst_slot("user-1", "slot-abc", strict=True)
            # Non-strict callers keep the quiet no-op (reap self-heals).
            await release_burst_slot("user-1", "slot-abc")


class TestBurstReapHorizon:
    """The leak-reap horizon must cover the longest legitimate run — a
    shorter horizon reaps live slots, so long turns stop counting."""

    def test_horizon_covers_workflow_timeout(self, monkeypatch):
        monkeypatch.delenv("BURST_COUNTER_TTL", raising=False)
        from src.config.settings import get_workflow_timeout
        from src.server.dependencies.usage_limits import _burst_reap_horizon

        assert _burst_reap_horizon() >= get_workflow_timeout()

    def test_env_override_wins(self, monkeypatch):
        monkeypatch.setenv("BURST_COUNTER_TTL", "42")
        from src.server.dependencies.usage_limits import _burst_reap_horizon

        assert _burst_reap_horizon() == 42


@pytest.mark.asyncio
async def test_call_validate_for_user_uses_x_service_token_header():
    """call_validate sends X-Service-Token, not Authorization: Bearer."""
    mock_response = httpx.Response(
        200,
        json={"valid": True, "quota": {"allowed": True}},
    )
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(return_value=mock_response)

    with (
        patch(f"{MODULE}.HOST_MODE", "platform"),
        patch("src.server.services.platform_client.HOST_MODE", "platform"),
        patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.get_http_client", return_value=mock_client),
        patch("os.getenv", return_value="my-secret-token"),
    ):
        from src.server.services.platform_client import call_validate

        result = await call_validate("user-123", check_quota="chat")

    assert result is not None
    assert result["valid"] is True

    # Verify the actual headers sent
    call_kwargs = mock_client.post.call_args
    headers = call_kwargs.kwargs.get("headers") or call_kwargs[1].get("headers")

    assert "X-Service-Token" in headers
    assert headers["X-Service-Token"] == "my-secret-token"
    assert "Authorization" not in headers
    assert headers["X-User-Id"] == "user-123"


@pytest.mark.asyncio
async def test_call_validate_for_user_no_token_omits_service_header():
    """When INTERNAL_SERVICE_TOKEN is empty, X-Service-Token is not sent."""
    mock_response = httpx.Response(200, json={"valid": True})
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(return_value=mock_response)

    with (
        patch(f"{MODULE}.HOST_MODE", "platform"),
        patch("src.server.services.platform_client.HOST_MODE", "platform"),
        patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.get_http_client", return_value=mock_client),
        patch("os.getenv", return_value=""),
    ):
        from src.server.services.platform_client import call_validate

        await call_validate("user-456")

    call_kwargs = mock_client.post.call_args
    headers = call_kwargs.kwargs.get("headers") or call_kwargs[1].get("headers")

    assert "X-Service-Token" not in headers
    assert "Authorization" not in headers
    assert headers["X-User-Id"] == "user-456"


@pytest.mark.asyncio
async def test_call_validate_for_user_returns_none_when_no_auth_url():
    """When PLATFORM_SERVICE_URL is unset, call_validate returns None immediately."""
    with patch(f"{MODULE}.PLATFORM_SERVICE_URL", ""), patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", ""):
        from src.server.services.platform_client import call_validate

        result = await call_validate("user-789")

    assert result is None


@pytest.mark.asyncio
async def test_call_validate_for_user_sends_check_quota_in_body():
    """check_quota and byok flags are included in the request body."""
    mock_response = httpx.Response(200, json={"valid": True})
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(return_value=mock_response)

    with (
        patch(f"{MODULE}.HOST_MODE", "platform"),
        patch("src.server.services.platform_client.HOST_MODE", "platform"),
        patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.get_http_client", return_value=mock_client),
        patch("os.getenv", return_value="token"),
    ):
        from src.server.services.platform_client import call_validate

        await call_validate("user-123", check_quota="workspace", byok=True)

    call_kwargs = mock_client.post.call_args
    body = call_kwargs.kwargs.get("json") or call_kwargs[1].get("json")

    assert body["check_quota"] == "workspace"
    assert body["byok"] is True


@pytest.mark.asyncio
async def test_call_validate_for_user_fails_open_on_exception():
    """Network errors return None (fail-open) for callers that don't ask to know."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=httpx.ConnectError("connection refused"))

    with _unreachable_service(mock_client):
        from src.server.services.platform_client import call_validate

        result = await call_validate("user-123")

    assert result is None


# ===================================================================
# Retry + strict mode: telling "no verdict" apart from "no"
# ===================================================================


def _unreachable_service(mock_client):
    """Platform mode pointed at a mock transport, with the retry sleep removed."""
    from contextlib import ExitStack

    stack = ExitStack()
    stack.enter_context(patch(f"{MODULE}.HOST_MODE", "platform"))
    stack.enter_context(patch("src.server.services.platform_client.HOST_MODE", "platform"))
    stack.enter_context(patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"))
    stack.enter_context(patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"))
    stack.enter_context(patch("src.server.services.platform_client.get_http_client", return_value=mock_client))
    stack.enter_context(patch("src.server.services.platform_client._VALIDATE_RETRY_DELAYS", (0,) * _retries()))
    stack.enter_context(patch("os.getenv", return_value="token"))
    return stack


def _retries():
    from src.server.services.platform_client import _VALIDATE_RETRY_DELAYS

    return len(_VALIDATE_RETRY_DELAYS)


@pytest.mark.asyncio
async def test_transport_failure_is_retried_for_strict_callers():
    """The quota service restarts in place, so the first failures mean little."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=httpx.ConnectError("connection refused"))

    with _unreachable_service(mock_client):
        from src.server.services.platform_client import (
            call_validate,
            QuotaServiceUnavailable,
        )

        with pytest.raises(QuotaServiceUnavailable):
            await call_validate("user-1", strict=True)

    assert mock_client.post.await_count == 1 + _retries()


@pytest.mark.asyncio
async def test_a_strict_caller_may_take_no_verdict_without_the_retries():
    """A check that stands on an earlier read gains nothing from waiting out
    a restart but seconds."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=httpx.ConnectError("connection refused"))

    with _unreachable_service(mock_client):
        from src.server.services.platform_client import (
            call_validate,
            QuotaServiceUnavailable,
        )

        with pytest.raises(QuotaServiceUnavailable):
            await call_validate("user-1", strict=True, retry=False)

    assert mock_client.post.await_count == 1


@pytest.mark.asyncio
async def test_fail_open_callers_do_not_retry():
    """They already treat no answer as "carry on", so a second ask only costs.

    Notably the always-on reconciler probes once per owner; retrying there
    would add a second per owner to every cycle the service is down, to reach
    the same fail-safe conclusion.
    """
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=httpx.ConnectError("connection refused"))

    with _unreachable_service(mock_client):
        from src.server.services.platform_client import call_validate

        assert await call_validate("user-1") is None

    assert mock_client.post.await_count == 1


@pytest.mark.asyncio
async def test_retry_recovers_a_restarting_service():
    """A blip on the first attempt must not cost the user their turn."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(
        side_effect=[httpx.ConnectError("refused"), httpx.Response(200, json={"valid": True})]
    )

    with _unreachable_service(mock_client):
        from src.server.services.platform_client import call_validate

        assert await call_validate("user-1", strict=True) == {"valid": True}


@pytest.mark.asyncio
async def test_a_rejected_service_token_is_not_retried():
    """A 4xx is a decision, not a blip — asking twice returns the same answer."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(return_value=httpx.Response(403, text="Invalid service token"))

    with _unreachable_service(mock_client):
        from src.server.services.platform_client import (
            call_validate,
            QuotaServiceUnavailable,
        )

        with pytest.raises(QuotaServiceUnavailable):
            await call_validate("user-1", strict=True)

    assert mock_client.post.await_count == 1


@pytest.mark.asyncio
async def test_strict_callers_are_told_there_was_no_verdict():
    """Returning None would be indistinguishable from OSS mode, which allows."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(return_value=httpx.Response(500, text="boom"))

    with _unreachable_service(mock_client):
        from src.server.services.platform_client import (
            call_validate,
            QuotaServiceUnavailable,
        )

        with pytest.raises(QuotaServiceUnavailable):
            await call_validate("user-1", strict=True)


@pytest.mark.asyncio
async def test_an_unreadable_200_is_no_verdict_and_still_retried():
    """A 200 carrying a proxy's HTML is as empty as a connection refusal.

    It reaches ``resp.json()`` rather than the transport ``except``, so without
    its own guard it leaves the gate as an unhandled 500 instead of the 503 the
    fail-closed contract promises.
    """
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(
        return_value=httpx.Response(200, text="<html>502 Bad Gateway</html>")
    )

    with _unreachable_service(mock_client):
        from src.server.services.platform_client import (
            call_validate,
            QuotaServiceUnavailable,
        )

        with pytest.raises(QuotaServiceUnavailable):
            await call_validate("user-1", strict=True)

    assert mock_client.post.await_count == 1 + _retries()


@pytest.mark.asyncio
async def test_an_unreadable_200_still_fails_open_for_everyone_else():
    """Same asymmetry as every other no-verdict case, and the behaviour that
    was in place before the credit gate learned to fail closed."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(return_value=httpx.Response(200, text="not json"))

    with _unreachable_service(mock_client):
        from src.server.services.platform_client import call_validate

        assert await call_validate("user-1") is None


def _restarting_service(refused_for: float, *, attempt_takes: float = 0.0):
    """A quota service that refuses connections for ``refused_for`` seconds of a
    fake clock, then answers. The real retry schedule runs against that clock."""
    from contextlib import ExitStack

    clock = [0.0]

    async def sleep(seconds):
        clock[0] += seconds

    async def post(*_args, **_kwargs):
        started = clock[0]
        clock[0] += attempt_takes
        if started < refused_for:
            raise httpx.ConnectError("connection refused")
        return httpx.Response(200, json={"valid": True, "allowed": True})

    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=post)
    stack = ExitStack()
    stack.enter_context(patch(f"{MODULE}.HOST_MODE", "platform"))
    stack.enter_context(patch("src.server.services.platform_client.HOST_MODE", "platform"))
    stack.enter_context(patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"))
    stack.enter_context(patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"))
    stack.enter_context(patch("src.server.services.platform_client.get_http_client", return_value=mock_client))
    stack.enter_context(patch("os.getenv", return_value="token"))
    stack.enter_context(patch("asyncio.sleep", new=AsyncMock(side_effect=sleep)))
    stack.enter_context(patch(f"{MODULE}.time.monotonic", side_effect=lambda: clock[0]))
    return stack, mock_client, clock


@pytest.mark.asyncio
async def test_strict_callers_wait_out_an_in_place_restart():
    """A deploy refuses connections for about five seconds; a check that lands
    in that gap gets its verdict once the service is back, not a 503."""
    stack, mock_client, clock = _restarting_service(refused_for=5.0)
    with stack:
        from src.server.services.platform_client import call_validate

        assert await call_validate("user-1", strict=True) == {
            "valid": True, "allowed": True,
        }

    assert clock[0] >= 5.0
    assert mock_client.post.await_count > 2


@pytest.mark.asyncio
async def test_strict_callers_give_up_within_the_window():
    """An outage that outlasts the window is real: the wait ends and the caller
    hears there was no verdict, rather than holding the turn indefinitely."""
    stack, _mock_client, clock = _restarting_service(refused_for=float("inf"))
    with stack:
        from src.server.services.platform_client import (
            call_validate,
            QuotaServiceUnavailable,
            _VALIDATE_RETRY_WINDOW,
        )

        with pytest.raises(QuotaServiceUnavailable):
            await call_validate("user-1", strict=True)

    assert clock[0] <= _VALIDATE_RETRY_WINDOW


@pytest.mark.asyncio
async def test_slow_attempts_do_not_stretch_the_window():
    """The window is time, not a count: when each attempt hangs before it fails,
    no wait starts that would end past the window, so only the attempt already
    under way runs over it."""
    stack, mock_client, clock = _restarting_service(
        refused_for=float("inf"), attempt_takes=3.0
    )
    with stack:
        from src.server.services.platform_client import (
            call_validate,
            QuotaServiceUnavailable,
            _VALIDATE_RETRY_WINDOW,
        )

        with pytest.raises(QuotaServiceUnavailable):
            await call_validate("user-1", strict=True)

    assert clock[0] <= _VALIDATE_RETRY_WINDOW + 3.0
    assert mock_client.post.await_count < 1 + _retries()


# ===================================================================
# The credit gate fails closed; the others do not
# ===================================================================


class TestCreditGateFailsClosed:
    """An unanswered credit check blocks the turn.

    Fail-open here means a user the service was about to refuse spends anyway,
    and meets the bill later as debt they never agreed to. The capacity gates
    below keep failing open on purpose: their worst case is a spare workspace.
    """

    @pytest.mark.asyncio
    async def test_unreachable_service_blocks_the_turn(self):
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(side_effect=httpx.ConnectError("refused"))

        with _unreachable_service(mock_client):
            from src.server.dependencies.usage_limits import enforce_credit_limit

            with pytest.raises(HTTPException) as exc_info:
                await enforce_credit_limit("user-1", byok=False)

        assert exc_info.value.status_code == 503
        assert exc_info.value.detail["type"] == "service_unavailable"
        # Not 429: nothing says this user is over anything.
        assert exc_info.value.headers["Retry-After"] == "15"

    @pytest.mark.asyncio
    async def test_a_restart_gap_does_not_block_the_turn(self):
        stack, _mock_client, _clock = _restarting_service(refused_for=5.0)
        with stack:
            from src.server.dependencies.usage_limits import enforce_credit_limit

            await enforce_credit_limit("user-1", byok=False)

    @pytest.mark.asyncio
    async def test_an_unreadable_200_blocks_the_turn_as_a_503(self):
        """The whole point of the gate is *which* failure the user gets.

        An unguarded decode error still refuses the turn, but as a 500 — which
        carries no Retry-After, and which the automation executor counts as a
        strike because it only exempts 503.
        """
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(
            return_value=httpx.Response(200, text="<html>502 Bad Gateway</html>")
        )

        with _unreachable_service(mock_client):
            from src.server.dependencies.usage_limits import enforce_credit_limit

            with pytest.raises(HTTPException) as exc_info:
                await enforce_credit_limit("user-1", byok=False)

        assert exc_info.value.status_code == 503
        assert exc_info.value.detail["type"] == "service_unavailable"
        assert exc_info.value.headers["Retry-After"] == "15"

    @pytest.mark.asyncio
    async def test_byok_turns_are_blocked_too(self):
        """Own-key or not, an unanswered check is unanswered."""
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(side_effect=httpx.ConnectError("refused"))

        with _unreachable_service(mock_client):
            from src.server.dependencies.usage_limits import enforce_credit_limit

            with pytest.raises(HTTPException) as exc_info:
                await enforce_credit_limit("user-1", byok=True)

        assert exc_info.value.status_code == 503

    @pytest.mark.asyncio
    async def test_oss_mode_never_blocks(self):
        """An OSS deployment has no quota service to be down."""
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(side_effect=httpx.ConnectError("refused"))

        with patch(f"{MODULE}.HOST_MODE", "oss"), patch("src.server.services.platform_client.HOST_MODE", "oss"), patch("src.server.services.platform_client.get_http_client", return_value=mock_client):
            from src.server.dependencies.usage_limits import enforce_credit_limit

            await enforce_credit_limit("user-1", byok=False)

        mock_client.post.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_capacity_gate_still_fails_open(self):
        """Deliberate asymmetry — this test exists so a later sweep can't 'fix' it."""
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(side_effect=httpx.ConnectError("refused"))

        with _unreachable_service(mock_client):
            from src.server.dependencies.usage_limits import enforce_capacity

            await enforce_capacity("user-1", "spec_performance")

        # And unchanged in timing too: one attempt, exactly as before this gate
        # learned to fail closed.
        assert mock_client.post.await_count == 1

    @pytest.mark.asyncio
    async def test_computer_gate_still_fails_open(self):
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(side_effect=httpx.ConnectError("refused"))

        with _unreachable_service(mock_client):
            from src.server.dependencies.usage_limits import enforce_computer_limit

            assert await enforce_computer_limit("user-1") == "user-1"

        assert mock_client.post.await_count == 1


# ===================================================================
# Test 4: enforce_credit_limit byok parameter tests
# ===================================================================


class TestEnforceCreditLimitByok:
    """BYOK turns take the same path as any other: relay the platform's verdict.

    Which pools apply to a key the user pays for themselves is a billing rule,
    and it lives in the platform under a ``negative_balance`` limit_type. This
    class previously asserted the opposite — that langalpha held the threshold
    and blocked on ``outstanding_debt`` even when the platform said allowed.
    """

    @pytest.mark.asyncio
    async def test_forwards_platform_denial(self):
        """A platform denial reaches the client with its type and copy intact."""
        quota_response = {
            "quota": {
                "allowed": False,
                "limit_type": "negative_balance",
                "message": "Outstanding credit balance. Top up to continue.",
                "outstanding_debt": 100,
                "retry_after": 30,
            }
        }

        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=quota_response),
        ):
            from src.server.dependencies.usage_limits import enforce_credit_limit

            with pytest.raises(HTTPException) as exc_info:
                await enforce_credit_limit("user-1", byok=True)

            detail = exc_info.value.detail
            assert exc_info.value.status_code == 429
            assert detail["type"] == "negative_balance"
            assert detail["outstanding_debt"] == 100
            # Verbatim: authoring copy here is what put billing wording in OSS.
            assert detail["message"] == "Outstanding credit balance. Top up to continue."

    @pytest.mark.asyncio
    async def test_debt_alone_does_not_block_when_platform_allows(self):
        """Carrying a balance is not itself a denial — only the platform decides.

        A user can owe and still be entitled to run (a grant nets it off), so a
        client that blocked on the number alone turned an allowed turn away.
        """
        quota_response = {"quota": {"allowed": True, "outstanding_debt": 100}}

        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=quota_response),
        ):
            from src.server.dependencies.usage_limits import enforce_credit_limit

            await enforce_credit_limit("user-1", byok=True)

    @pytest.mark.asyncio
    async def test_byok_flag_reaches_the_platform(self):
        """Forwarding ``byok`` is what lets the platform apply the BYOK rule."""
        mock_validate = AsyncMock(return_value={"quota": {"allowed": True}})

        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", mock_validate),
        ):
            from src.server.dependencies.usage_limits import enforce_credit_limit

            await enforce_credit_limit("user-1", byok=True)

        assert mock_validate.await_args.kwargs["byok"] is True
        assert mock_validate.await_args.kwargs["check_quota"] == "chat"

    @pytest.mark.asyncio
    async def test_non_byok_allowed_false_raises_429(self):
        """byok=False with allowed=False raises 429."""
        quota_response = {
            "quota": {
                "allowed": False,
                "limit_type": "credit_limit",
                "message": "Daily credit limit reached",
                "remaining_credits": 0,
                "used_credits": 100.0,
                "credit_limit": 100.0,
                "retry_after": 30,
            }
        }

        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=quota_response),
        ):
            from src.server.dependencies.usage_limits import enforce_credit_limit

            with pytest.raises(HTTPException) as exc_info:
                await enforce_credit_limit("user-1", byok=False)

            assert exc_info.value.status_code == 429
            assert exc_info.value.detail["type"] == "credit_limit"

    @pytest.mark.asyncio
    async def test_non_byok_forwards_platform_message_verbatim(self):
        """Platform message + unknown limit_type pass through unchanged."""
        quota_response = {
            "quota": {
                "allowed": False,
                "limit_type": "some_future_limit",
                "message": "A future limit string from platform",
                "retry_after": 30,
            }
        }
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=quota_response),
        ):
            from src.server.dependencies.usage_limits import enforce_credit_limit
            with pytest.raises(HTTPException) as exc_info:
                await enforce_credit_limit("user-1", byok=False)
            assert exc_info.value.detail["type"] == "some_future_limit"
            assert exc_info.value.detail["message"] == "A future limit string from platform"

    @pytest.mark.asyncio
    async def test_no_auth_service_url_returns_immediately(self):
        """When PLATFORM_SERVICE_URL is unset, enforce_credit_limit is a no-op."""
        with patch(f"{MODULE}.PLATFORM_SERVICE_URL", ""), patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", ""):
            from src.server.dependencies.usage_limits import enforce_credit_limit

            await enforce_credit_limit("user-1", byok=True)
            await enforce_credit_limit("user-1", byok=False)


class TestEnforceCreditLimitSurface:
    """Where the turn came from is relayed, never interpreted.

    The auth service may apply its own policy to a surface; langalpha sends
    the request's ``platform`` as it came and relays whatever verdict returns.
    """

    @staticmethod
    async def _gate(response: httpx.Response, **kwargs):
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(return_value=response)
        with _unreachable_service(mock_client):
            from src.server.dependencies.usage_limits import enforce_credit_limit

            await enforce_credit_limit("user-1", **kwargs)
        return mock_client.post.await_args.kwargs["json"]

    @pytest.mark.asyncio
    async def test_a_named_surface_is_in_the_outgoing_body(self):
        allowed = httpx.Response(200, json={"quota": {"allowed": True}})

        body = await self._gate(allowed, byok=False, surface="slack")

        assert body == {"check_quota": "chat", "surface": "slack"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("surface", [None, ""])
    async def test_no_surface_leaves_the_key_out(self, surface):
        """Absent, not null: a body without the key is the one every turn sent
        before, so a service that has not learned the key reads it the same."""
        allowed = httpx.Response(200, json={"quota": {"allowed": True}})

        body = await self._gate(allowed, byok=True, surface=surface)

        assert body == {"check_quota": "chat", "byok": True}

    @pytest.mark.asyncio
    async def test_a_denial_of_an_unfamiliar_type_is_relayed_as_sent(self):
        denied = httpx.Response(
            200,
            json={
                "quota": {
                    "allowed": False,
                    "limit_type": "surface_not_included",
                    "message": "Text from the auth service.",
                    "retry_after": 60,
                }
            },
        )

        with pytest.raises(HTTPException) as exc_info:
            await self._gate(denied, byok=False, surface="telegram")

        assert exc_info.value.status_code == 429
        assert exc_info.value.detail["type"] == "surface_not_included"
        assert exc_info.value.detail["message"] == "Text from the auth service."
        assert exc_info.value.headers["Retry-After"] == "60"


# ===================================================================
# get_capacity_status (read-only count-quota status for the UI)
# ===================================================================


class TestGetCapacityStatus:
    """Verify the display-only capacity reader: parses counts, never raises."""

    @pytest.mark.asyncio
    async def test_oss_mode_returns_none(self):
        """OSS mode has no quotas — returns None without calling the platform."""
        with patch(f"{MODULE}.HOST_MODE", "oss"), patch("src.server.services.platform_client.HOST_MODE", "oss"):
            from src.server.dependencies.usage_limits import get_capacity_status

            assert await get_capacity_status("user-1", "spec_performance") is None

    @pytest.mark.asyncio
    async def test_no_auth_service_url_returns_none(self):
        """No PLATFORM_SERVICE_URL configured — returns None immediately."""
        with patch(f"{MODULE}.PLATFORM_SERVICE_URL", ""), patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", ""):
            from src.server.dependencies.usage_limits import get_capacity_status

            assert await get_capacity_status("user-1", "spec_max") is None

    @pytest.mark.asyncio
    async def test_parses_capacity_used_and_limit(self):
        """Platform count quota maps to {used, limit}."""
        quota_response = {"quota": {"capacity_used": 1, "capacity_limit": 3}}
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=quota_response),
        ):
            from src.server.dependencies.usage_limits import get_capacity_status

            assert await get_capacity_status("user-1", "spec_performance") == {"used": 1, "limit": 3}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("priced", [True, False])
    async def test_computers_held_come_with_what_running_one_takes(self, priced):
        """One platform read answers both, and a platform that names no price is quiet."""
        from src.server.dependencies.usage_limits import get_computers_status

        rates = {"e2b": {"per_vcpu": 50.4, "per_memory_gib": 16.2, "per_disk_gib": 0.0,
                         "free_disk_gib": 0.0, "idle_per_hour": None, "usual_per_hour": None}}
        usual = {"charged": False, "monthly_hours": 1.8, "hours_basis": "others"}
        validate = AsyncMock(return_value={
            "quota": {"active_workspaces": 1, "workspace_limit": 3}
            | ({"compute": {"prices": rates, **usual}} if priced else {})
        })
        with (
            patch("src.server.services.platform_client.platform_gating_active", return_value=True),
            patch("src.server.services.platform_client.call_validate", new=validate),
        ):
            assert await get_computers_status("user-1") == (
                {"used": 1, "limit": 3}, {"rates": rates, **usual} if priced else None
            )
        validate.assert_awaited_once_with("user-1", check_quota="computer_count")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("compute", [
        {}, {"charged": False}, {"prices": {}}, {"prices": {"e2b": {}}, "charged": False}, "free",
    ])
    async def test_a_cost_that_cannot_be_read_leaves_the_count(self, compute):
        from src.server.dependencies.usage_limits import get_computers_status

        validate = AsyncMock(return_value={
            "quota": {"active_workspaces": 1, "workspace_limit": 3, "compute": compute}})
        with (
            patch("src.server.services.platform_client.platform_gating_active", return_value=True),
            patch("src.server.services.platform_client.call_validate", new=validate),
        ):
            assert await get_computers_status("user-1") == ({"used": 1, "limit": 3}, None)

    @pytest.mark.asyncio
    async def test_unlimited_sentinel_preserved(self):
        """limit == -1 (unlimited) is passed through, not clamped."""
        quota_response = {"quota": {"capacity_used": 5, "capacity_limit": -1}}
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=quota_response),
        ):
            from src.server.dependencies.usage_limits import get_capacity_status

            assert await get_capacity_status("user-1", "always_on") == {"used": 5, "limit": -1}

    @pytest.mark.asyncio
    async def test_unlimited_with_omitted_used(self):
        """Platform omits capacity_used on unlimited tiers — still report limit -1.

        Regression: an unlimited tier answers with ``capacity_limit=-1`` and no
        ``capacity_used`` at all, so requiring ``used`` would hide the
        "Unlimited" hint.
        """
        quota_response = {"quota": {"allowed": True, "capacity_limit": -1}}
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=quota_response),
        ):
            from src.server.dependencies.usage_limits import get_capacity_status

            assert await get_capacity_status("user-1", "spec_performance") == {"used": 0, "limit": -1}

    @pytest.mark.asyncio
    async def test_legacy_field_names_fallback(self):
        """Falls back to active/limit when the platform omits capacity_* aliases."""
        quota_response = {"quota": {"active": 2, "limit": 4}}
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=quota_response),
        ):
            from src.server.dependencies.usage_limits import get_capacity_status

            assert await get_capacity_status("user-1", "spec_performance") == {"used": 2, "limit": 4}

    @pytest.mark.asyncio
    async def test_missing_quota_object_returns_none(self):
        """No quota object in the response — degrade to None, no display."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value={"access_tier": 1}),
        ):
            from src.server.dependencies.usage_limits import get_capacity_status

            assert await get_capacity_status("user-1", "spec_performance") is None

    @pytest.mark.asyncio
    async def test_partial_counts_returns_none(self):
        """Quota object present but missing a count field — None rather than a half value."""
        quota_response = {"quota": {"capacity_used": 1}}  # no limit
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=quota_response),
        ):
            from src.server.dependencies.usage_limits import get_capacity_status

            assert await get_capacity_status("user-1", "spec_max") is None

    @pytest.mark.asyncio
    async def test_unreachable_platform_returns_none(self):
        """Validate returns None (platform down) — fail soft to None."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=None),
        ):
            from src.server.dependencies.usage_limits import get_capacity_status

            assert await get_capacity_status("user-1", "always_on") is None


# ===================================================================
# _extract_capacity: the alias set the platform rename is gated on
# ===================================================================


class TestExtractCapacityAliases:
    """The alias set is what lets langalpha and the platform deploy in either
    order while the capacity subject moves from the workspace to the machine.

    This build must read the workspace names it gets today AND the computer
    names the platform will send after its rename, or one side of that pair of
    deploys reads nothing and every capacity gate silently goes dormant.
    """

    def _extract(self):
        from src.server.dependencies.usage_limits import _extract_capacity

        return _extract_capacity

    def test_computer_names_are_read(self):
        assert self._extract()(
            {"active_computers": 2, "computer_limit": 5}
        ) == (2, 5)

    def test_workspace_names_are_still_read(self):
        assert self._extract()(
            {"active_workspaces": 1, "workspace_limit": 3}
        ) == (1, 3)

    def test_computer_names_win_when_both_are_sent(self):
        """During the platform's own transition it may answer with both. They
        carry the same values, so this only pins which one is authoritative."""
        assert self._extract()(
            {
                "active_computers": 2,
                "computer_limit": 5,
                "active_workspaces": 2,
                "workspace_limit": 5,
            }
        ) == (2, 5)

    def test_capacity_names_still_outrank_every_alias(self):
        assert self._extract()(
            {
                "capacity_used": 7,
                "capacity_limit": 9,
                "active_computers": 2,
                "computer_limit": 5,
            }
        ) == (7, 9)

    def test_absent_counts_stay_none(self):
        assert self._extract()({"allowed": True}) == (None, None)

    def test_null_names_fall_through_to_the_counted_ones(self):
        """The platform sends every quota field, the unused ones as null; a
        computer quota carries its counts under the workspace names only."""
        assert self._extract()(
            {
                "allowed": True,
                "capacity_used": None,
                "capacity_limit": None,
                "active_workspaces": 1,
                "workspace_limit": 2,
            }
        ) == (1, 2)


# ===================================================================
# always_on_entitlement_lost — the idle-cleanup reconciler's check.
# Fail-safe: only a definitive "no always-on scope" returns True; OSS,
# unreachable, and ambiguous responses keep always-on (return False).
# ===================================================================


class TestAlwaysOnEntitlementLost:
    @pytest.mark.asyncio
    async def test_oss_mode_keeps_always_on(self):
        """OSS mode never reconciles — returns False without calling validate."""
        with (
            patch(f"{MODULE}.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock) as mock_v,
        ):
            from src.server.dependencies.usage_limits import always_on_entitlement_lost

            assert await always_on_entitlement_lost("user-1") is False
            mock_v.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_scope_present_keeps_always_on(self):
        """200 with the scope present → still entitled → False."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value={"scopes": ["workspace:always_on", "workspace:spec:max"]},
            ),
        ):
            from src.server.dependencies.usage_limits import always_on_entitlement_lost

            assert await always_on_entitlement_lost("user-1") is False

    @pytest.mark.asyncio
    async def test_scope_absent_reports_lost(self):
        """200 with a real scope list lacking always-on → entitlement lost → True."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value={"scopes": ["workspace:spec:performance"]},
            ),
        ):
            from src.server.dependencies.usage_limits import always_on_entitlement_lost

            assert await always_on_entitlement_lost("user-1") is True

    @pytest.mark.asyncio
    async def test_empty_scope_list_reports_lost(self):
        """200 with an explicit empty list (e.g. free tier) → lost → True. The
        list is present, so this is a definitive answer, not an outage."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value={"scopes": []},
            ),
        ):
            from src.server.dependencies.usage_limits import always_on_entitlement_lost

            assert await always_on_entitlement_lost("user-1") is True

    @pytest.mark.asyncio
    async def test_unreachable_keeps_always_on(self):
        """validate None (platform down / non-200) → fail-safe keep → False.
        An outage must never mass-disable always-on."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=None),
        ):
            from src.server.dependencies.usage_limits import always_on_entitlement_lost

            assert await always_on_entitlement_lost("user-1") is False

    @pytest.mark.asyncio
    async def test_ambiguous_response_keeps_always_on(self):
        """200 but scopes missing/None (not a list) → ambiguous → fail-safe keep."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value={"valid": True},
            ),
        ):
            from src.server.dependencies.usage_limits import always_on_entitlement_lost

            assert await always_on_entitlement_lost("user-1") is False


# ===================================================================
# enforce_capacity — the count-quota gate (429). OSS no-op; fail-open
# on unreachable / missing quota; 429 only on an explicit allowed:False.
# ===================================================================


class TestEnforceCapacity:
    @pytest.mark.asyncio
    async def test_oss_mode_is_noop(self):
        """OSS mode never counts — returns without calling the platform."""
        with (
            patch(f"{MODULE}.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock) as mock_v,
        ):
            from src.server.dependencies.usage_limits import enforce_capacity

            await enforce_capacity("user-1", "spec_max")
            mock_v.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_auth_service_url_is_noop(self):
        """No PLATFORM_SERVICE_URL (partial deploy) — fail-open, no platform call."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", ""),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", ""),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock) as mock_v,
        ):
            from src.server.dependencies.usage_limits import enforce_capacity

            await enforce_capacity("user-1", "spec_performance")
            mock_v.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_exhausted_quota_raises_429_with_platform_fields(self):
        """allowed:False → 429 forwarding the platform's limit_type / counts."""
        quota_response = {
            "quota": {
                "allowed": False,
                "capacity_used": 3,
                "capacity_limit": 3,
                "limit_type": "max_limit",
                "message": "You've used all your max workspaces",
            }
        }
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=quota_response),
        ):
            from src.server.dependencies.usage_limits import enforce_capacity

            with pytest.raises(HTTPException) as exc:
                await enforce_capacity("user-1", "spec_max")

            assert exc.value.status_code == 429
            assert exc.value.detail["type"] == "max_limit"
            assert exc.value.detail["current"] == 3
            assert exc.value.detail["limit"] == 3
            assert exc.value.detail["remaining"] == 0
            assert exc.value.headers["X-RateLimit-Remaining"] == "0"

    @pytest.mark.asyncio
    async def test_allowed_quota_passes(self):
        """allowed:True → no raise."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value={"quota": {"allowed": True}},
            ),
        ):
            from src.server.dependencies.usage_limits import enforce_capacity

            await enforce_capacity("user-1", "always_on")  # no exception

    @pytest.mark.asyncio
    async def test_unreachable_platform_fails_open(self):
        """validate None (platform down) → fail-open, never block the user."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=None),
        ):
            from src.server.dependencies.usage_limits import enforce_capacity

            await enforce_capacity("user-1", "spec_performance")  # no exception

    @pytest.mark.asyncio
    async def test_missing_quota_object_fails_open(self):
        """200 without a quota object → fail-open (no count to enforce)."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value={"access_tier": 1},
            ),
        ):
            from src.server.dependencies.usage_limits import enforce_capacity

            await enforce_capacity("user-1", "spec_max")  # no exception


# ===================================================================
# assert_spec_allowed — hybrid spec gate (scope 403 + count 429).
# standard is never gated; the count check is skipped when already at
# the target tier (no new slot consumed), and a move between larger
# tiers hands back the slot the computer already holds.
# ===================================================================


class TestEnforceComputerCount:
    """The create-only cap on computers held, stopped ones included."""

    @pytest.mark.asyncio
    async def test_asks_the_held_count_and_relays_a_full_cap(self):
        from fastapi import HTTPException

        quota_response = {
            "quota": {
                "allowed": False,
                "limit_type": "workspace_limit",
                "message": "Limit reached",
                "active_workspaces": 2,
                "workspace_limit": 2,
            }
        }
        validate = AsyncMock(return_value=quota_response)
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", validate),
        ):
            from src.server.dependencies.usage_limits import enforce_computer_count

            with pytest.raises(HTTPException) as exc:
                await enforce_computer_count("user-1")

        validate.assert_awaited_once_with("user-1", check_quota="computer_count")
        assert exc.value.status_code == 429
        assert exc.value.detail["current"] == 2
        assert exc.value.detail["limit"] == 2

    @pytest.mark.asyncio
    async def test_fails_open_on_a_platform_that_predates_it(self):
        """An older platform answers 422, which reads as no result: the create
        falls back on the running-computer limit it also asks."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):
            from src.server.dependencies.usage_limits import enforce_computer_count

            assert await enforce_computer_count("user-1") is None

    @pytest.mark.asyncio
    async def test_running_limit_still_asks_the_running_count(self):
        validate = AsyncMock(return_value={"quota": {"allowed": True}})
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", validate),
        ):
            from src.server.dependencies.usage_limits import enforce_computer_limit

            assert await enforce_computer_limit("user-1") == "user-1"

        validate.assert_awaited_once_with("user-1", check_quota="workspace")


class TestAssertSpecAllowed:
    @pytest.mark.asyncio
    async def test_standard_is_noop(self):
        """standard tier is never gated — no scope or count check."""
        with (
            patch(f"{MODULE}._get_user_scopes", new_callable=AsyncMock) as mock_scopes,
            patch(f"{MODULE}.enforce_capacity", new_callable=AsyncMock) as mock_cap,
        ):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            await assert_spec_allowed("user-1", "standard")
            mock_scopes.assert_not_awaited()
            mock_cap.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_performance_missing_scope_raises_403(self):
        """Non-empty scope list lacking the performance scope → 403, no count check."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes",
                new_callable=AsyncMock,
                return_value=["workspace:spec:max"],
            ),
            patch(f"{MODULE}.enforce_capacity", new_callable=AsyncMock) as mock_cap,
        ):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            with pytest.raises(HTTPException) as exc:
                await assert_spec_allowed("user-1", "performance", current_tier="standard")

            assert exc.value.status_code == 403
            mock_cap.assert_not_awaited()  # scope failed first

    @pytest.mark.asyncio
    async def test_performance_scope_present_checks_count(self):
        """Scope held + tier change → count quota enforced for spec_performance."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes",
                new_callable=AsyncMock,
                return_value=["workspace:spec:performance"],
            ),
            patch(f"{MODULE}.enforce_capacity", new_callable=AsyncMock) as mock_cap,
        ):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            await assert_spec_allowed("user-1", "performance", current_tier="standard")
            mock_cap.assert_awaited_once_with(
                "user-1", "spec_performance", returning_slot=False
            )

    @pytest.mark.asyncio
    async def test_already_at_tier_skips_count(self):
        """current_tier == tier → scope checked but no new slot counted."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes",
                new_callable=AsyncMock,
                return_value=["workspace:spec:max"],
            ),
            patch(f"{MODULE}.enforce_capacity", new_callable=AsyncMock) as mock_cap,
        ):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            await assert_spec_allowed("user-1", "max", current_tier="max")
            mock_cap.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_step_down_into_a_metered_tier_counts_with_its_slot_returned(self):
        """max → performance still counts, with the slot the Large holds handed
        back: the platform counts it among the computers the quota covers."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes",
                new_callable=AsyncMock,
                return_value=["workspace:spec:performance"],
            ),
            patch(f"{MODULE}.enforce_capacity", new_callable=AsyncMock) as mock_cap,
        ):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            await assert_spec_allowed("user-1", "performance", current_tier="max")
            mock_cap.assert_awaited_once_with(
                "user-1", "spec_performance", returning_slot=True
            )

    @pytest.mark.asyncio
    async def test_max_checks_max_scope_and_count(self):
        """max tier gates on the spec:max scope + spec_max count."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes",
                new_callable=AsyncMock,
                return_value=["workspace:spec:max"],
            ),
            patch(f"{MODULE}.enforce_capacity", new_callable=AsyncMock) as mock_cap,
        ):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            await assert_spec_allowed("user-1", "max", current_tier="standard")
            mock_cap.assert_awaited_once_with("user-1", "spec_max", returning_slot=False)

    @pytest.mark.asyncio
    async def test_xlarge_without_its_scope_raises_403(self):
        """Every other spec scope held is no grant of Extra Large: an absent
        entry would leave the tier ungated."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes",
                new_callable=AsyncMock,
                return_value=["workspace:spec:performance", "workspace:spec:max"],
            ),
            patch(f"{MODULE}.enforce_capacity", new_callable=AsyncMock) as mock_cap,
        ):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            with pytest.raises(HTTPException) as exc:
                await assert_spec_allowed("user-1", "xlarge", current_tier="max")

            assert exc.value.status_code == 403
            mock_cap.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_xlarge_at_its_count_raises_429(self):
        """Small to Extra Large takes a new slot, so the platform's count decides."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes",
                new_callable=AsyncMock,
                return_value=["workspace:spec:xlarge"],
            ),
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value={
                    "quota": {
                        "allowed": False,
                        "limit_type": "xlarge_limit",
                        "message": "Extra Large limit reached",
                        "capacity_used": 1,
                        "capacity_limit": 1,
                    }
                },
            ) as validate,
        ):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            with pytest.raises(HTTPException) as exc:
                await assert_spec_allowed("user-1", "xlarge", current_tier="standard")

        validate.assert_awaited_once_with("user-1", check_quota="spec_xlarge")
        assert exc.value.status_code == 429
        assert exc.value.detail["type"] == "xlarge_limit"
        assert (exc.value.detail["current"], exc.value.detail["limit"]) == (1, 1)

    @pytest.mark.asyncio
    async def test_a_step_down_from_xlarge_counts_the_target_tier(self):
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes",
                new_callable=AsyncMock,
                return_value=["workspace:spec:max"],
            ),
            patch(f"{MODULE}.enforce_capacity", new_callable=AsyncMock) as mock_cap,
        ):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            await assert_spec_allowed("user-1", "max", current_tier="xlarge")
            mock_cap.assert_awaited_once_with("user-1", "spec_max", returning_slot=True)

    @staticmethod
    @contextmanager
    def _platform(scope: str, quota: dict | None):
        """A platform granting ``scope`` and answering every count with ``quota``.
        Yields the scope and validate mocks."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes", new_callable=AsyncMock, return_value=[scope]
            ) as scopes,
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value=None if quota is None else {"quota": quota},
            ) as validate,
        ):
            yield scopes, validate

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("tier", "quota_name"),
        [("performance", "spec_performance"), ("xlarge", "spec_xlarge")],
    )
    async def test_a_large_moves_in_the_slot_it_holds(self, tier, quota_name):
        """Holding one Large on a plan with one larger slot: the platform
        reports the slot used, and a move down or up reuses it."""
        quota = {
            "allowed": False,
            "limit_type": f"{tier}_limit",
            "capacity_used": 1,
            "capacity_limit": 1,
        }
        with self._platform(f"workspace:spec:{tier}", quota) as (_, v):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            await assert_spec_allowed("user-1", tier, current_tier="max")

        v.assert_awaited_once_with("user-1", check_quota=quota_name)

    @pytest.mark.asyncio
    async def test_a_held_slot_does_not_cover_a_second_larger_computer(self):
        """Two held at a limit of one (a plan changed under them): handing one
        back still leaves the slot full."""
        quota = {
            "allowed": False,
            "limit_type": "max_limit",
            "message": "Large limit reached",
            "capacity_used": 2,
            "capacity_limit": 1,
        }
        with self._platform("workspace:spec:max", quota):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            with pytest.raises(HTTPException) as exc:
                await assert_spec_allowed("user-1", "max", current_tier="performance")

        assert exc.value.status_code == 429
        assert exc.value.detail["type"] == "max_limit"
        assert exc.value.detail["message"] == "Large limit reached"
        assert (exc.value.detail["current"], exc.value.detail["limit"]) == (2, 1)

    @pytest.mark.asyncio
    async def test_a_held_slot_is_no_grant_of_a_size_the_plan_leaves_out(self):
        """A limit of 0 is the plan leaving the size out, whatever is held."""
        quota = {
            "allowed": False,
            "limit_type": "xlarge_limit",
            "capacity_used": 1,
            "capacity_limit": 0,
        }
        with self._platform("workspace:spec:xlarge", quota):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            with pytest.raises(HTTPException) as exc:
                await assert_spec_allowed("user-1", "xlarge", current_tier="max")

        assert exc.value.status_code == 429
        assert exc.value.detail["type"] == "xlarge_limit"

    @pytest.mark.asyncio
    async def test_an_unlimited_plan_moves_between_larger_sizes(self):
        quota = {"allowed": True, "capacity_used": 4, "capacity_limit": -1}
        with self._platform("workspace:spec:xlarge", quota):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            await assert_spec_allowed("user-1", "xlarge", current_tier="performance")

    @pytest.mark.asyncio
    async def test_a_held_slot_without_counts_takes_the_platforms_answer(self):
        """No counts to hand a slot back from: the platform's own flag stands,
        and a missing quota object stays fail-open."""
        with self._platform(
            "workspace:spec:max", {"allowed": False, "limit_type": "max_limit"}
        ):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            with pytest.raises(HTTPException):
                await assert_spec_allowed("user-1", "max", current_tier="performance")

        with self._platform("workspace:spec:max", None):
            await assert_spec_allowed("user-1", "max", current_tier="performance")

    @pytest.mark.asyncio
    async def test_a_move_to_standard_never_asks(self):
        with self._platform("workspace:spec:max", {}) as (scopes, v):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            await assert_spec_allowed("user-1", "standard", current_tier="max")

        scopes.assert_not_awaited()
        v.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_oss_mode_is_noop(self):
        """OSS mode: scope + count gates both fail open, so any tier is allowed."""
        with (
            patch(f"{MODULE}.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock) as mock_v,
            patch(f"{MODULE}._get_user_scopes", new_callable=AsyncMock) as mock_scopes,
        ):
            from src.server.dependencies.usage_limits import assert_spec_allowed

            await assert_spec_allowed("user-1", "max", current_tier="standard")
            mock_v.assert_not_awaited()
            mock_scopes.assert_not_awaited()


# ===================================================================
# assert_always_on_allowed — always-on gate (scope 403 + count 429).
# ===================================================================


class TestAssertAlwaysOnAllowed:
    @pytest.mark.asyncio
    async def test_missing_scope_raises_403(self):
        """Non-empty scope list lacking always-on → 403, count not reached."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes",
                new_callable=AsyncMock,
                return_value=["workspace:spec:max"],
            ),
            patch(f"{MODULE}.enforce_capacity", new_callable=AsyncMock) as mock_cap,
        ):
            from src.server.dependencies.usage_limits import assert_always_on_allowed

            with pytest.raises(HTTPException) as exc:
                await assert_always_on_allowed("user-1")

            assert exc.value.status_code == 403
            mock_cap.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_scope_present_checks_count(self):
        """always-on scope held → count quota enforced for always_on."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes",
                new_callable=AsyncMock,
                return_value=["workspace:always_on"],
            ),
            patch(f"{MODULE}.enforce_capacity", new_callable=AsyncMock) as mock_cap,
        ):
            from src.server.dependencies.usage_limits import assert_always_on_allowed

            await assert_always_on_allowed("user-1")
            mock_cap.assert_awaited_once_with("user-1", "always_on", returning_slot=False)

    @pytest.mark.asyncio
    async def test_oss_mode_is_noop(self):
        """OSS mode: both gates fail open — always-on never blocked."""
        with (
            patch(f"{MODULE}.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.HOST_MODE", "oss"),
            patch(f"{MODULE}._get_user_scopes", new_callable=AsyncMock) as mock_scopes,
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock) as mock_v,
        ):
            from src.server.dependencies.usage_limits import assert_always_on_allowed

            await assert_always_on_allowed("user-1")
            mock_scopes.assert_not_awaited()
            mock_v.assert_not_awaited()


# ===================================================================
# require_workspace_scope — the scope-403 half of the hybrid gate.
# Fail-open (allow) only on OSS mode or an unreachable/omitted scope
# response (None); a definitive list — including an empty one — is
# enforced so a no-scope user can't slip through as if the service were
# down.
# ===================================================================


class TestRequireWorkspaceScope:
    @pytest.mark.asyncio
    async def test_oss_mode_allows(self):
        """OSS mode: gate inactive → returns without fetching scopes."""
        with (
            patch(f"{MODULE}.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.HOST_MODE", "oss"),
            patch(f"{MODULE}._get_user_scopes", new_callable=AsyncMock) as mock_scopes,
        ):
            from src.server.dependencies.usage_limits import require_workspace_scope

            await require_workspace_scope("user-1", "workspace:always_on")
            mock_scopes.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_none_scopes_fails_open(self):
        """Unreachable platform (None) → fail-open, no 403."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes", new_callable=AsyncMock, return_value=None
            ),
        ):
            from src.server.dependencies.usage_limits import require_workspace_scope

            await require_workspace_scope("user-1", "workspace:always_on")  # no raise

    @pytest.mark.asyncio
    async def test_definitive_empty_list_denies(self):
        """A platform-confirmed empty list lacks every scope → 403."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(f"{MODULE}._get_user_scopes", new_callable=AsyncMock, return_value=[]),
        ):
            from src.server.dependencies.usage_limits import require_workspace_scope

            with pytest.raises(HTTPException) as exc:
                await require_workspace_scope("user-1", "workspace:always_on")
            assert exc.value.status_code == 403

    @pytest.mark.asyncio
    async def test_present_scope_allows(self):
        """Definitive list containing the scope → no raise."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes",
                new_callable=AsyncMock,
                return_value=["workspace:always_on"],
            ),
        ):
            from src.server.dependencies.usage_limits import require_workspace_scope

            await require_workspace_scope("user-1", "workspace:always_on")  # no raise

    @pytest.mark.asyncio
    async def test_a_cached_list_lacking_the_scope_is_read_again_before_refusing(self):
        """A plan upgraded while an older list is cached passes at once; a new list still lacking it refuses,
        and so does a platform that cannot answer, which leaves the cached list in place."""
        import time

        from src.server.dependencies.usage_limits import _scope_cache, require_workspace_scope

        for answer, refused, kept in (
            [{"scopes": ["workspace:spec:performance"]}, False, ["workspace:spec:performance"]],
            [{"scopes": []}, True, []],
            [None, True, []],
        ):
            # Read 20 s ago: past the re-read age, still inside the cache's life.
            _scope_cache["user-up"] = ([], time.time() + 300 - 20)
            with (
                patch(f"{MODULE}.HOST_MODE", "platform"),
                patch("src.server.services.platform_client.HOST_MODE", "platform"),
                patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
                patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
                patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=answer) as validate,
            ):
                if refused:
                    with pytest.raises(HTTPException):
                        await require_workspace_scope("user-up", "workspace:spec:performance")
                else:
                    await require_workspace_scope("user-up", "workspace:spec:performance")
            validate.assert_awaited_once()
            assert _scope_cache["user-up"][0] == kept
        _scope_cache.pop("user-up", None)

    @pytest.mark.asyncio
    async def test_a_list_read_moments_ago_is_not_read_again_before_refusing(self):
        """Refusals for a scope the plan lacks cost no platform call while the list is newer than the re-read age."""
        import time

        from src.server.dependencies.usage_limits import _scope_cache, require_workspace_scope

        _scope_cache["user-new"] = ([], time.time() + 300 - 5)
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock) as validate,
        ):
            with pytest.raises(HTTPException):
                await require_workspace_scope("user-new", "workspace:spec:performance")
        validate.assert_not_awaited()
        _scope_cache.pop("user-new", None)

    @pytest.mark.asyncio
    async def test_back_from_the_plan_page_a_list_read_moments_ago_is_read_again(self):
        """A plan changed in seconds is not refused on the list read just before it, while a list
        read inside the floor still answers, so the flag cannot turn every request into a read."""
        import time

        from src.server.dependencies.usage_limits import _scope_cache, require_workspace_scope

        for age, answer, refused in (
            (5, {"scopes": ["workspace:spec:performance"]}, False),
            (1, None, True),
        ):
            _scope_cache["user-back"] = ([], time.time() + 300 - age)
            with (
                patch(f"{MODULE}.HOST_MODE", "platform"),
                patch("src.server.services.platform_client.HOST_MODE", "platform"),
                patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
                patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
                patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=answer) as validate,
            ):
                if refused:
                    with pytest.raises(HTTPException):
                        await require_workspace_scope("user-back", "workspace:spec:performance", plan_changed=True)
                    validate.assert_not_awaited()
                else:
                    await require_workspace_scope("user-back", "workspace:spec:performance", plan_changed=True)
                    validate.assert_awaited_once()
        _scope_cache.pop("user-back", None)

    @pytest.mark.asyncio
    async def test_a_cached_list_holding_the_scope_is_not_read_again(self):
        import time

        from src.server.dependencies.usage_limits import _scope_cache, require_workspace_scope

        _scope_cache["user-ok"] = (["workspace:spec:performance"], time.time() + 300)
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock) as validate,
        ):
            await require_workspace_scope("user-ok", "workspace:spec:performance")
        validate.assert_not_awaited()
        _scope_cache.pop("user-ok", None)


# ===================================================================
# Provider gate: a computer on a non-default sandbox provider needs
# workspace:provider:<kind>; the deployment default is never gated.
# ===================================================================


def _platform_scopes(scopes):
    """Patches for platform mode with the given cached scope answer."""
    return (
        patch("src.server.services.platform_client.HOST_MODE", "platform"),
        patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch(f"{MODULE}._get_user_scopes", new_callable=AsyncMock, return_value=scopes),
    )


class TestAssertProviderAllowed:
    @pytest.mark.asyncio
    async def test_the_default_kind_is_never_gated(self):
        mode, url, scopes = _platform_scopes([])
        with mode, url, scopes as mock_scopes:
            from src.server.dependencies.usage_limits import assert_provider_allowed

            await assert_provider_allowed("user-1", "daytona", default_kind="daytona")
            mock_scopes.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_oss_mode_is_noop(self):
        with (
            patch(f"{MODULE}.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.HOST_MODE", "oss"),
            patch(f"{MODULE}._get_user_scopes", new_callable=AsyncMock) as mock_scopes,
        ):
            from src.server.dependencies.usage_limits import assert_provider_allowed

            await assert_provider_allowed("user-1", "e2b", default_kind="daytona")
            mock_scopes.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_missing_scope_raises_403(self):
        mode, url, scopes = _platform_scopes(["workspace:spec:max"])
        with mode, url, scopes:
            from src.server.dependencies.usage_limits import assert_provider_allowed

            with pytest.raises(HTTPException) as exc:
                await assert_provider_allowed("user-1", "e2b", default_kind="daytona")
        assert exc.value.status_code == 403
        assert exc.value.detail == "Requires scope: workspace:provider:e2b"

    @pytest.mark.asyncio
    async def test_scope_present_allows(self):
        mode, url, scopes = _platform_scopes(["workspace:provider:e2b"])
        with mode, url, scopes:
            from src.server.dependencies.usage_limits import assert_provider_allowed

            await assert_provider_allowed("user-1", "e2b", default_kind="daytona")

    @pytest.mark.asyncio
    async def test_unknown_scopes_fail_open(self):
        mode, url, scopes = _platform_scopes(None)
        with mode, url, scopes:
            from src.server.dependencies.usage_limits import assert_provider_allowed

            await assert_provider_allowed("user-1", "e2b", default_kind="daytona")


class TestGetProviderAllowances:
    @pytest.mark.asyncio
    async def test_oss_mode_reads_the_default_as_allowed_and_others_as_ungated(self):
        with (
            patch(f"{MODULE}.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.HOST_MODE", "oss"),
            patch(f"{MODULE}._get_user_scopes", new_callable=AsyncMock) as mock_scopes,
        ):
            from src.server.dependencies.usage_limits import get_provider_allowances

            allowed = await get_provider_allowances(
                "user-1", ("daytona", "e2b"), default_kind="daytona"
            )
        assert allowed == {"daytona": True, "e2b": None}
        mock_scopes.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_reads_each_kind_from_the_scopes_once(self):
        mode, url, scopes = _platform_scopes(["workspace:provider:docker"])
        with mode, url, scopes as mock_scopes:
            from src.server.dependencies.usage_limits import get_provider_allowances

            allowed = await get_provider_allowances(
                "user-1", ("daytona", "e2b", "docker"), default_kind="daytona"
            )
        assert allowed == {"daytona": True, "e2b": False, "docker": True}
        mock_scopes.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_unknown_scopes_read_as_unknown(self):
        mode, url, scopes = _platform_scopes(None)
        with mode, url, scopes:
            from src.server.dependencies.usage_limits import get_provider_allowances

            allowed = await get_provider_allowances(
                "user-1", ("daytona", "e2b"), default_kind="daytona"
            )
        assert allowed == {"daytona": True, "e2b": None}

    @pytest.mark.asyncio
    async def test_only_the_default_asks_the_platform_nothing(self):
        mode, url, scopes = _platform_scopes([])
        with mode, url, scopes as mock_scopes:
            from src.server.dependencies.usage_limits import get_provider_allowances

            allowed = await get_provider_allowances(
                "user-1", ("daytona",), default_kind="daytona"
            )
        assert allowed == {"daytona": True}
        mock_scopes.assert_not_awaited()


# ===================================================================
# _get_user_scopes — None (unreachable/omitted) vs a definitive list.
# ===================================================================


class TestGetUserScopes:
    @pytest.mark.asyncio
    async def test_unreachable_returns_none(self):
        """validate None → None (the fail-open signal), not []."""
        with patch(
            "src.server.services.platform_client.call_validate",
            new_callable=AsyncMock,
            return_value=None,
        ):
            from src.server.dependencies.usage_limits import (
                _get_user_scopes,
                _scope_cache,
            )

            _scope_cache.pop("user-1", None)
            assert await _get_user_scopes("user-1") is None

    @pytest.mark.asyncio
    async def test_omitted_scopes_key_returns_none(self):
        """A 200 without a scopes key → None (can't confirm), not []."""
        with patch(
            "src.server.services.platform_client.call_validate",
            new_callable=AsyncMock,
            return_value={"valid": True},
        ):
            from src.server.dependencies.usage_limits import (
                _get_user_scopes,
                _scope_cache,
            )

            _scope_cache.pop("user-2", None)
            assert await _get_user_scopes("user-2") is None

    @pytest.mark.asyncio
    async def test_definitive_empty_list_preserved(self):
        """A 200 with scopes: [] → [] (definitive), distinct from None."""
        with patch(
            "src.server.services.platform_client.call_validate",
            new_callable=AsyncMock,
            return_value={"scopes": []},
        ):
            from src.server.dependencies.usage_limits import (
                _get_user_scopes,
                _scope_cache,
            )

            _scope_cache.pop("user-3", None)
            assert await _get_user_scopes("user-3") == []

    @pytest.mark.asyncio
    async def test_fail_open_result_gets_short_negative_ttl(self):
        """None (fail-open) is cached ~15 s; a definitive answer gets the full TTL."""
        import time

        from src.server.dependencies.usage_limits import (
            _SCOPE_CACHE_TTL,
            _get_user_scopes,
            _scope_cache,
        )

        with patch(
            "src.server.services.platform_client.call_validate",
            new_callable=AsyncMock,
            return_value=None,
        ):
            _scope_cache.pop("user-4", None)
            await _get_user_scopes("user-4")
        assert _scope_cache["user-4"][1] - time.time() <= 15.5

        with patch(
            "src.server.services.platform_client.call_validate",
            new_callable=AsyncMock,
            return_value={"scopes": ["workspace.spec.performance"]},
        ):
            _scope_cache.pop("user-4", None)
            await _get_user_scopes("user-4")
        assert _scope_cache["user-4"][1] - time.time() > _SCOPE_CACHE_TTL - 5
        _scope_cache.pop("user-4", None)


# ===================================================================
# spec_grantable — non-raising form of the full spec gate (scope 403 +
# count 429). True unless assert_spec_allowed would reject; fail-open in
# OSS mode. Confines HTTPException to this dependency layer so service
# callers can branch on a bool.
# ===================================================================


class TestSpecGrantable:
    @pytest.mark.asyncio
    async def test_standard_is_grantable(self):
        """standard is never gated → True without touching scopes/count."""
        with patch(f"{MODULE}._get_user_scopes", new_callable=AsyncMock) as mock_scopes:
            from src.server.dependencies.usage_limits import spec_grantable

            assert await spec_grantable("user-1", "standard") is True
            mock_scopes.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_oss_mode_fails_open_true(self):
        """OSS mode: gate inactive → grantable, no scope fetch."""
        with (
            patch(f"{MODULE}.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.HOST_MODE", "oss"),
            patch(f"{MODULE}._get_user_scopes", new_callable=AsyncMock) as mock_scopes,
        ):
            from src.server.dependencies.usage_limits import spec_grantable

            assert await spec_grantable("user-1", "max") is True
            mock_scopes.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_grantable_when_gate_passes_and_forwards_current_tier(self):
        """Scope + count satisfied → True; current_tier forwarded verbatim."""
        with patch(
            f"{MODULE}.assert_spec_allowed", new_callable=AsyncMock
        ) as mock_assert:
            from src.server.dependencies.usage_limits import spec_grantable

            assert (
                await spec_grantable(
                    "user-1", "performance", current_tier="standard"
                )
                is True
            )
            mock_assert.assert_awaited_once_with(
                "user-1", "performance", current_tier="standard"
            )

    @pytest.mark.asyncio
    async def test_not_grantable_on_missing_scope_403(self):
        """assert raising 403 (missing scope) → False, not propagated."""
        with patch(
            f"{MODULE}.assert_spec_allowed",
            new=AsyncMock(
                side_effect=HTTPException(status_code=403, detail="not on plan")
            ),
        ):
            from src.server.dependencies.usage_limits import spec_grantable

            assert await spec_grantable("user-1", "max") is False

    @pytest.mark.asyncio
    async def test_not_grantable_on_count_429(self):
        """assert raising 429 (over per-tier count) → False.

        This is the count half a scope-only predicate would miss — a duplicate
        must not carry an elevated tier past the per-tier quota.
        """
        with patch(
            f"{MODULE}.assert_spec_allowed",
            new=AsyncMock(
                side_effect=HTTPException(status_code=429, detail="limit reached")
            ),
        ):
            from src.server.dependencies.usage_limits import spec_grantable

            assert (
                await spec_grantable(
                    "user-1", "performance", current_tier="standard"
                )
                is False
            )

    @pytest.mark.asyncio
    async def test_none_scopes_fails_open_true(self):
        """Unreachable scopes (None) + count no-op → fail-open True (never block)."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                f"{MODULE}._get_user_scopes", new_callable=AsyncMock, return_value=None
            ),
            patch(f"{MODULE}.enforce_capacity", new_callable=AsyncMock),
        ):
            from src.server.dependencies.usage_limits import spec_grantable

            assert (
                await spec_grantable("user-1", "max", current_tier="standard") is True
            )

    @pytest.mark.asyncio
    async def test_definitive_empty_scopes_not_grantable(self):
        """A platform-confirmed empty scope list is enforced, not treated as
        fail-open: the scope gate rejects, so spec_grantable is False."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(f"{MODULE}._get_user_scopes", new_callable=AsyncMock, return_value=[]),
            patch(f"{MODULE}.enforce_capacity", new_callable=AsyncMock) as mock_cap,
        ):
            from src.server.dependencies.usage_limits import spec_grantable

            assert (
                await spec_grantable("user-1", "max", current_tier="standard") is False
            )
            mock_cap.assert_not_awaited()  # scope gate rejected first


# ===================================================================
# spec_entitlement_lost — lazy spec reclaim's check at (re)provision time.
# Shares _scope_entitlement_lost's fail-safe semantics: only a definitive
# "no spec scope" returns True; OSS, unreachable, and ambiguous responses
# keep the tier (return False). standard/unknown tiers are never reclaimed.
# ===================================================================


class TestSpecEntitlementLost:
    @pytest.mark.asyncio
    async def test_oss_mode_keeps_tier(self):
        """OSS mode never reconciles — returns False without calling validate."""
        with (
            patch(f"{MODULE}.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.HOST_MODE", "oss"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock) as mock_v,
        ):
            from src.server.dependencies.usage_limits import spec_entitlement_lost

            assert await spec_entitlement_lost("user-1", "max") is False
            mock_v.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_unreachable_keeps_tier(self):
        """validate None (platform down / non-200) → fail-safe keep → False.
        An outage must never mass-reclaim elevated tiers."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock, return_value=None),
        ):
            from src.server.dependencies.usage_limits import spec_entitlement_lost

            assert await spec_entitlement_lost("user-1", "max") is False

    @pytest.mark.asyncio
    async def test_ambiguous_response_keeps_tier(self):
        """200 but scopes missing/None (not a list) → ambiguous → fail-safe keep."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value={"valid": True},
            ),
        ):
            from src.server.dependencies.usage_limits import spec_entitlement_lost

            assert await spec_entitlement_lost("user-1", "performance") is False

    @pytest.mark.asyncio
    async def test_scope_absent_reports_lost(self):
        """200 with a real scope list lacking the max scope → tier lost → True."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value={"scopes": ["workspace:spec:performance"]},
            ),
        ):
            from src.server.dependencies.usage_limits import spec_entitlement_lost

            assert await spec_entitlement_lost("user-1", "max") is True

    @pytest.mark.asyncio
    async def test_scope_present_keeps_tier(self):
        """200 with the performance scope present → still entitled → False."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value={"scopes": ["workspace:spec:performance", "workspace:always_on"]},
            ),
        ):
            from src.server.dependencies.usage_limits import spec_entitlement_lost

            assert await spec_entitlement_lost("user-1", "performance") is False

    @pytest.mark.asyncio
    async def test_xlarge_is_reclaimed_when_its_scope_is_gone(self):
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch(
                "src.server.services.platform_client.call_validate",
                new_callable=AsyncMock,
                return_value={"scopes": ["workspace:spec:max"]},
            ),
        ):
            from src.server.dependencies.usage_limits import spec_entitlement_lost

            assert await spec_entitlement_lost("user-1", "xlarge") is True

    @pytest.mark.asyncio
    async def test_standard_and_unknown_tiers_never_reclaimed(self):
        """Ungated tiers short-circuit to False before any platform call."""
        with (
            patch(f"{MODULE}.HOST_MODE", "platform"),
            patch("src.server.services.platform_client.HOST_MODE", "platform"),
            patch(f"{MODULE}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
            patch("src.server.services.platform_client.call_validate", new_callable=AsyncMock) as mock_v,
        ):
            from src.server.dependencies.usage_limits import spec_entitlement_lost

            assert await spec_entitlement_lost("user-1", "standard") is False
            assert await spec_entitlement_lost("user-1", "titanium") is False
            mock_v.assert_not_awaited()
