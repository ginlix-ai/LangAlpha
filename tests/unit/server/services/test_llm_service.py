"""Tests for LLMService — the canonical one-shot LLM wrapper.

Covers:
- ``user_id=None`` bypasses ``resolve_llm_config`` and uses ``create_llm``
  on ``agent_config.llm.background`` (or ``request_model`` when provided).
- ``user_id="..."`` calls ``resolve_llm_config`` with the correct args and
  uses the resolved ``llm_client``.
- ``response_schema=None`` returns the raw string from ``make_api_call``.
- ``response_schema=SomeModel`` returns a pydantic instance.
- ``return_token_usage=True`` returns a tuple.
- ``request_model`` override reaches both code paths (None + user_id).
- ``platform_key_fallback`` log fires for PLATFORM/NONE credential sources
  and is suppressed for OAUTH/BYOK and the ``user_id=None`` system path.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pydantic import BaseModel

from harness.config.agent import CredentialSource
from src.server.services.llm.service import LLMService


class _DummySchema(BaseModel):
    summary: str


def _make_agent_config(background: str = "claude-haiku-4-5-20251001", name: str = "claude-opus-4") -> SimpleNamespace:
    """Minimal agent_config stub with an ``llm.background`` / ``llm.name`` shape."""
    return SimpleNamespace(llm=SimpleNamespace(background=background, name=name))


# ---------------------------------------------------------------------------
# user_id=None path — no DB lookup, use platform default
# ---------------------------------------------------------------------------


class TestUserIdNone:
    @pytest.mark.asyncio
    async def test_bypasses_resolve_llm_config(self):
        """With ``user_id=None``, ``resolve_llm_config`` must never be called."""
        agent_config = _make_agent_config(background="background-default-model")
        service = LLMService(agent_config=agent_config)

        fake_llm = MagicMock(name="fake_llm")

        with (
            patch(
                "src.server.services.llm.service.resolve_llm_config",
                new_callable=AsyncMock,
            ) as mock_resolve,
            patch(
                "src.server.services.llm.service.create_llm",
                return_value=fake_llm,
            ) as mock_create,
            patch(
                "src.server.services.llm.service.make_api_call",
                new_callable=AsyncMock,
                return_value="raw string response",
            ) as mock_call,
        ):
            result = await service.complete(
                user_id=None,
                user_prompt="hi",
            )

        assert result == "raw string response"
        mock_resolve.assert_not_called()
        mock_create.assert_called_once_with(
            "background-default-model", reasoning_effort=None
        )
        mock_call.assert_awaited_once_with(
            fake_llm,
            system_prompt="",
            user_prompt="hi",
            response_schema=None,
            return_token_usage=False,
            disable_tracing=True,
        )

    @pytest.mark.asyncio
    async def test_request_model_override_forwarded_to_create_llm(self):
        """``request_model`` overrides ``agent_config.llm.background`` on the None path."""
        agent_config = _make_agent_config(background="background-default")
        service = LLMService(agent_config=agent_config)

        fake_llm = MagicMock(name="fake_llm")

        with (
            patch(
                "src.server.services.llm.service.resolve_llm_config",
                new_callable=AsyncMock,
            ) as mock_resolve,
            patch(
                "src.server.services.llm.service.create_llm",
                return_value=fake_llm,
            ) as mock_create,
            patch(
                "src.server.services.llm.service.make_api_call",
                new_callable=AsyncMock,
                return_value="ok",
            ),
        ):
            await service.complete(
                user_id=None,
                user_prompt="hi",
                request_model="gpt-5.6-terra",
                reasoning_effort="low",
            )

        mock_resolve.assert_not_called()
        mock_create.assert_called_once_with("gpt-5.6-terra", reasoning_effort="low")


# ---------------------------------------------------------------------------
# user_id="..." path — full resolution
# ---------------------------------------------------------------------------


class TestUserIdProvided:
    @pytest.mark.asyncio
    async def test_calls_resolve_llm_config_with_correct_args(self):
        """Confirms every kwarg is forwarded verbatim to ``resolve_llm_config``."""
        agent_config = _make_agent_config()
        service = LLMService(agent_config=agent_config)

        resolved_llm = MagicMock(name="resolved_llm")
        resolved_config = SimpleNamespace(
            llm=SimpleNamespace(background="background-resolved", name="name-resolved"),
            llm_client=resolved_llm,
            credential_source=CredentialSource.BYOK,
        )

        with (
            patch(
                "src.server.services.llm.service.resolve_llm_config",
                new_callable=AsyncMock,
                return_value=resolved_config,
            ) as mock_resolve,
            patch(
                "src.server.services.llm.service.create_llm",
            ) as mock_create,
            patch(
                "src.server.services.llm.service.make_api_call",
                new_callable=AsyncMock,
                return_value="ok",
            ) as mock_call,
        ):
            result = await service.complete(
                user_id="u1",
                user_prompt="prompt",
                system_prompt="sys",
                slot="background",
                request_model="mymodel",
                is_byok=False,
                reasoning_effort="medium",
            )

        assert result == "ok"
        mock_resolve.assert_awaited_once_with(
            base_config=agent_config,
            user_id="u1",
            request_model="mymodel",
            is_byok=False,
            slot="background",
            reasoning_effort="medium",
            speed=None,
            user_facing=False,
        )
        # llm_client was present on the resolved config — no create_llm fallback
        mock_create.assert_not_called()
        mock_call.assert_awaited_once_with(
            resolved_llm,
            system_prompt="sys",
            user_prompt="prompt",
            response_schema=None,
            return_token_usage=False,
            disable_tracing=True,
        )

    @pytest.mark.asyncio
    async def test_falls_back_to_create_llm_when_llm_client_none(self):
        """When no BYOK/OAuth: ``resolved_config.llm_client`` is None → use
        ``create_llm(effective_model)`` on the resolved model name."""
        agent_config = _make_agent_config()
        service = LLMService(agent_config=agent_config)

        resolved_config = SimpleNamespace(
            llm=SimpleNamespace(background="background-resolved", name="name-resolved"),
            llm_client=None,
            credential_source=CredentialSource.NONE,
        )
        fake_llm = MagicMock(name="fallback_llm")

        with (
            patch(
                "src.server.services.llm.service.resolve_llm_config",
                new_callable=AsyncMock,
                return_value=resolved_config,
            ),
            patch(
                "src.server.services.llm.service.create_llm",
                return_value=fake_llm,
            ) as mock_create,
            patch(
                "src.server.services.llm.service.make_api_call",
                new_callable=AsyncMock,
                return_value="ok",
            ) as mock_call,
        ):
            await service.complete(
                user_id="u1",
                user_prompt="prompt",
                slot="background",
            )

        # slot=background → model_field="background" → picks resolved_config.llm.background
        mock_create.assert_called_once_with(
            "background-resolved", reasoning_effort=None
        )
        assert mock_call.await_args.args[0] is fake_llm


# ---------------------------------------------------------------------------
# make_api_call return-shape plumbing
# ---------------------------------------------------------------------------


class TestReturnShapes:
    @pytest.mark.asyncio
    async def test_response_schema_none_returns_string(self):
        agent_config = _make_agent_config()
        service = LLMService(agent_config=agent_config)

        with (
            patch(
                "src.server.services.llm.service.create_llm",
                return_value=MagicMock(),
            ),
            patch(
                "src.server.services.llm.service.make_api_call",
                new_callable=AsyncMock,
                return_value="free-form reply",
            ) as mock_call,
        ):
            result = await service.complete(
                user_id=None,
                user_prompt="hello",
            )

        assert isinstance(result, str)
        assert result == "free-form reply"
        assert mock_call.await_args.kwargs["response_schema"] is None

    @pytest.mark.asyncio
    async def test_response_schema_returns_pydantic_instance(self):
        agent_config = _make_agent_config()
        service = LLMService(agent_config=agent_config)

        instance = _DummySchema(summary="a summary")

        with (
            patch(
                "src.server.services.llm.service.create_llm",
                return_value=MagicMock(),
            ),
            patch(
                "src.server.services.llm.service.make_api_call",
                new_callable=AsyncMock,
                return_value=instance,
            ) as mock_call,
        ):
            result = await service.complete(
                user_id=None,
                user_prompt="extract",
                response_schema=_DummySchema,
            )

        assert isinstance(result, _DummySchema)
        assert result.summary == "a summary"
        assert mock_call.await_args.kwargs["response_schema"] is _DummySchema

    @pytest.mark.asyncio
    async def test_return_token_usage_returns_tuple(self):
        agent_config = _make_agent_config()
        service = LLMService(agent_config=agent_config)

        payload = ("content", {"input_tokens": 10, "output_tokens": 5})

        with (
            patch(
                "src.server.services.llm.service.create_llm",
                return_value=MagicMock(),
            ),
            patch(
                "src.server.services.llm.service.make_api_call",
                new_callable=AsyncMock,
                return_value=payload,
            ) as mock_call,
        ):
            result = await service.complete(
                user_id=None,
                user_prompt="hi",
                return_token_usage=True,
            )

        assert result == payload
        assert mock_call.await_args.kwargs["return_token_usage"] is True


# ---------------------------------------------------------------------------
# request_model override reaches both paths
# ---------------------------------------------------------------------------


class TestRequestModelOverride:
    @pytest.mark.asyncio
    async def test_forwarded_to_resolve_llm_config(self):
        agent_config = _make_agent_config()
        service = LLMService(agent_config=agent_config)

        resolved_config = SimpleNamespace(
            llm=SimpleNamespace(background="background-resolved", name="name-resolved"),
            llm_client=MagicMock(),
            credential_source=CredentialSource.BYOK,
        )

        with (
            patch(
                "src.server.services.llm.service.resolve_llm_config",
                new_callable=AsyncMock,
                return_value=resolved_config,
            ) as mock_resolve,
            patch(
                "src.server.services.llm.service.make_api_call",
                new_callable=AsyncMock,
                return_value="ok",
            ),
        ):
            await service.complete(
                user_id="u1",
                user_prompt="hi",
                request_model="custom-model-slug",
            )

        assert mock_resolve.await_args.kwargs["request_model"] == "custom-model-slug"


# ---------------------------------------------------------------------------
# platform_key_fallback signal — driven by credential_source, not llm is None
# ---------------------------------------------------------------------------


def _make_resolved_config(
    *,
    credential_source: CredentialSource,
    llm_client=None,
    background: str = "background-model",
    name: str = "name-model",
) -> SimpleNamespace:
    return SimpleNamespace(
        llm=SimpleNamespace(background=background, name=name),
        llm_client=llm_client,
        credential_source=credential_source,
    )


class TestPlatformKeyFallbackSignal:
    """``platform_key_fallback`` must fire for PLATFORM and NONE, not for OAUTH/BYOK."""

    async def _run(self, service, *, credential_source, llm_client):
        """Helper: patch resolve_llm_config with given source/client, run complete()."""
        resolved_config = _make_resolved_config(
            credential_source=credential_source, llm_client=llm_client
        )
        fake_llm = MagicMock(name="fake_llm")
        with (
            patch(
                "src.server.services.llm.service.resolve_llm_config",
                new_callable=AsyncMock,
                return_value=resolved_config,
            ),
            patch(
                "src.server.services.llm.service.create_llm",
                return_value=fake_llm,
            ),
            patch(
                "src.server.services.llm.service.make_api_call",
                new_callable=AsyncMock,
                return_value="ok",
            ),
        ):
            await service.complete(user_id="user-a", user_prompt="test", slot="background")

    @pytest.mark.asyncio
    async def test_platform_eager_emits_signal(self):
        """PLATFORM + llm_client SET (eager case missed by the old code) → signal fires."""
        agent_config = _make_agent_config()
        mock_logger = MagicMock()
        service = LLMService(agent_config=agent_config, logger=mock_logger)

        eager_client = MagicMock(name="eager_platform_client")
        await self._run(
            service,
            credential_source=CredentialSource.PLATFORM,
            llm_client=eager_client,
        )

        mock_logger.info.assert_called_once()
        call_args = mock_logger.info.call_args
        assert call_args.args[0] == "llm_service.platform_key_fallback"
        extra = call_args.kwargs["extra"]
        assert extra["user_id"] == "user-a"
        assert extra["credential_source"] == str(CredentialSource.PLATFORM)

    @pytest.mark.asyncio
    async def test_none_lazy_emits_signal(self):
        """NONE + llm_client None (lazy create_llm path) → signal fires."""
        agent_config = _make_agent_config()
        mock_logger = MagicMock()
        service = LLMService(agent_config=agent_config, logger=mock_logger)

        await self._run(
            service,
            credential_source=CredentialSource.NONE,
            llm_client=None,
        )

        mock_logger.info.assert_called_once()
        call_args = mock_logger.info.call_args
        assert call_args.args[0] == "llm_service.platform_key_fallback"
        extra = call_args.kwargs["extra"]
        assert extra["credential_source"] == str(CredentialSource.NONE)

    @pytest.mark.asyncio
    async def test_byok_suppresses_signal(self):
        """BYOK → no platform log."""
        agent_config = _make_agent_config()
        mock_logger = MagicMock()
        service = LLMService(agent_config=agent_config, logger=mock_logger)

        await self._run(
            service,
            credential_source=CredentialSource.BYOK,
            llm_client=MagicMock(name="byok_client"),
        )

        mock_logger.info.assert_not_called()

    @pytest.mark.asyncio
    async def test_oauth_suppresses_signal(self):
        """OAUTH → no platform log."""
        agent_config = _make_agent_config()
        mock_logger = MagicMock()
        service = LLMService(agent_config=agent_config, logger=mock_logger)

        await self._run(
            service,
            credential_source=CredentialSource.OAUTH,
            llm_client=MagicMock(name="oauth_client"),
        )

        mock_logger.info.assert_not_called()

    @pytest.mark.asyncio
    async def test_user_id_none_system_path_suppresses_signal(self):
        """user_id=None (system task) → no resolution → no platform log."""
        agent_config = _make_agent_config(background="sys-background-model")
        mock_logger = MagicMock()
        service = LLMService(agent_config=agent_config, logger=mock_logger)

        with (
            patch(
                "src.server.services.llm.service.create_llm",
                return_value=MagicMock(),
            ),
            patch(
                "src.server.services.llm.service.make_api_call",
                new_callable=AsyncMock,
                return_value="ok",
            ),
        ):
            await service.complete(user_id=None, user_prompt="system task")

        mock_logger.info.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("return_token_usage", [False, True])
async def test_a_reasoning_models_blocks_come_back_as_the_answers_text(return_token_usage):
    blocks = [{"type": "thinking", "thinking": "hmm"}, {"type": "text", "text": "The answer."}]
    answered = (blocks, {"input_tokens": 3}) if return_token_usage else blocks
    with (
        patch("src.server.services.llm.service.create_llm", return_value=MagicMock()),
        patch("src.server.services.llm.service.make_api_call", new_callable=AsyncMock, return_value=answered),
    ):
        result = await LLMService(agent_config=_make_agent_config()).complete(
            user_id=None, user_prompt="hi", return_token_usage=return_token_usage
        )
    assert result == (("The answer.", {"input_tokens": 3}) if return_token_usage else "The answer.")


class TestFlex:
    """A call at the speed picked for background work, and what it falls to."""

    @staticmethod
    async def _complete(client, outcomes, **kwargs):
        service = LLMService(agent_config=_make_agent_config())
        resolved = SimpleNamespace(
            llm_client=client, credential_source=CredentialSource.BYOK, llm=SimpleNamespace(name="m"),
        )
        with (
            patch(
                "src.server.services.llm.service.resolve_llm_config",
                new_callable=AsyncMock, return_value=resolved,
            ) as resolve,
            patch(
                "src.server.services.llm.service.make_api_call",
                new_callable=AsyncMock, side_effect=outcomes,
            ) as call,
        ):
            try:
                answer = await service.complete(user_id="u-1", user_prompt="hi", **kwargs)
            except Exception as exc:
                answer = exc
        return answer, resolve, [c.args[0] for c in call.await_args_list]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("waited_on", "speed"), [(True, "standard"), (False, None)])
    async def test_an_answer_somebody_waits_for_is_never_flex(self, waited_on, speed):
        _, resolve, _ = await self._complete(MagicMock(), ["ok"], waited_on=waited_on)
        assert resolve.await_args.kwargs["speed"] == speed

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [None, 404, 429, 503])
    async def test_a_flex_call_that_fails_is_asked_again_at_standard_speed(self, status):
        from src.llms.client_copy import client_speed
        from src.llms.llm import create_llm

        flex = create_llm("gpt-6.1-terra", api_key="k", speed="flex")
        failure = RuntimeError("no room")
        if status is not None:
            failure.status_code = status
        answer, _, asked = await self._complete(flex, [failure, "ok"])
        assert answer == "ok"
        assert [client_speed(c) for c in asked] == ["flex", "standard"]

    @pytest.mark.asyncio
    async def test_a_flex_call_still_queued_at_its_limit_is_asked_again_at_standard_speed(self):
        from src.llms.client_copy import client_speed
        from src.llms.llm import create_llm

        async def answer_unless_flex(client, **_):
            if client_speed(client) == "flex":
                await asyncio.sleep(60)
            return "ok"

        flex = create_llm("gpt-6.1-terra", api_key="k", speed="flex")
        answer, _, asked = await self._complete(flex, answer_unless_flex, timeout=0.05)
        assert answer == "ok"
        assert [client_speed(c) for c in asked] == ["flex", "standard"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("failure", "status"), [
        (ValueError("not JSON"), None), (RuntimeError("bad key"), 401), (RuntimeError("bad request"), 400),
        (RuntimeError("Error code: 429 - {'error': {'code': 'insufficient_quota'}}"), 429),
        (RuntimeError("context_length_exceeded"), None),
    ])
    async def test_a_failure_speed_has_no_part_in_is_not_asked_again(self, failure, status):
        from src.llms.llm import create_llm

        if status is not None:
            failure.status_code = status
        flex = create_llm("gpt-6.1-terra", api_key="k", speed="flex")
        answer, _, asked = await self._complete(flex, [failure])
        assert answer is failure and asked == [flex]
