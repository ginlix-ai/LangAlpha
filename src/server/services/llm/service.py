"""Canonical one-shot LLM call wrapper.

``LLMService.complete`` is the single entry point every server-layer utility
should use when it needs a single-shot LLM invocation (structured output or
free-form text). It delegates credential resolution to
``resolve_llm_config`` — the same function the chat workflow uses — so BYOK, Anthropic/Codex OAuth, custom providers, and
user-preferred models are all respected automatically. Contrast with direct
``create_llm(model_name)`` calls, which always bill through the platform key
regardless of what the user has configured.

Two code paths:

- ``user_id=None`` — system/scheduled task, no per-user resolution. Uses
  the deployment's model for ``slot`` (or ``request_model``) with platform
  credentials. No DB hit.
- ``user_id="..."`` — full user-aware resolution through
  ``resolve_llm_config``. A ``platform_key_fallback`` log is emitted
  whenever ``credential_source`` is not OAUTH or BYOK (i.e. the user's own
  credential did NOT pay for the call). This fires for both the eager-PLATFORM
  case (``llm_client`` already set by resolver) and the lazy-NONE case
  (``llm_client`` is None → ``create_llm`` fallback).

Its callers include thread titles, the insight service, and MCP server
descriptions. The interface accepts both structured
(``response_schema=Type[BaseModel]``) and free-form (``response_schema=None``)
modes. A caller working for one thread names it (``between_turns``), which
records the call's usage there; the rest are recorded nowhere yet, since a
usage row names a thread.
"""

from __future__ import annotations

import contextlib
import logging
from typing import Any, Literal, Type, TypeVar

from pydantic import BaseModel

from harness.config.agent import CredentialSource
from src.llms.api_call import ask_at_its_speed, make_api_call
from src.llms.content_utils import format_llm_content
from src.llms.llm import create_llm
from src.server.services.persistence.between_turns import BetweenTurns, recorded
from .config import resolve_llm_config, slot_model

T = TypeVar("T", bound=BaseModel)


class LLMService:
    """Generic one-shot LLM call wrapper with user-aware credential resolution."""

    def __init__(self, *, agent_config: Any, logger: logging.Logger | None = None) -> None:
        self._agent_config = agent_config
        self._logger = logger or logging.getLogger(__name__)

    async def client(
        self,
        user_id: str,
        *,
        slot: Literal["background", "primary"] = "background",
        request_model: str | None = None,
        is_byok: bool = True,
        reasoning_effort: str | None = None,
        speed: str | None = None,
    ) -> tuple[Any, Any]:
        """The model a call of the user's runs on, on the credential a turn of
        theirs would use, and the config it was resolved with: what ``complete``
        calls once, for work that makes several calls. Raises the
        ``HTTPException`` a turn on that model would be refused with."""
        resolved_config = await resolve_llm_config(
            base_config=self._agent_config,
            user_id=user_id,
            request_model=request_model,
            is_byok=is_byok,
            slot=slot,
            reasoning_effort=reasoning_effort,
            speed=speed,
            user_facing=False,
        )
        llm = resolved_config.llm_client
        effective_model = slot_model(resolved_config.llm, slot)
        if llm is None:
            # No BYOK / OAuth configured and no reasoning override: fall back
            # to a platform-keyed client on the resolved model name.
            llm = create_llm(effective_model, reasoning_effort=reasoning_effort)
        if resolved_config.credential_source not in (CredentialSource.OAUTH, CredentialSource.BYOK):
            self._logger.info(
                "llm_service.platform_key_fallback",
                extra={
                    "user_id": user_id,
                    "model": effective_model,
                    "slot": slot,
                    "credential_source": str(resolved_config.credential_source),
                },
            )
        return llm, resolved_config

    async def complete(
        self,
        *,
        user_id: str | None,
        user_prompt: str,
        system_prompt: str | None = None,
        response_schema: Type[T] | None = None,
        slot: Literal["background", "primary"] = "background",
        request_model: str | None = None,
        is_byok: bool = True,
        reasoning_effort: str | None = None,
        waited_on: bool = False,
        timeout: float | None = None,
        disable_tracing: bool = True,
        return_token_usage: bool = False,
        between_turns: BetweenTurns | None = None,
    ) -> Any:
        """Run a single-shot LLM call.

        ``between_turns`` names the thread the call is made for, which its
        usage is then recorded on; without it the call is recorded nowhere.
        ``waited_on`` is a call somebody will see the answer of in seconds, or
        that gives up after a few: it runs at standard speed. Any other runs
        at the speed the user picked for background work. ``timeout`` is the
        seconds each try may take: a Flex one that runs past it is asked again
        at standard speed, which a limit around the whole call would cut off.

        Returns:
            - ``response_schema=None`` → the answer's text, without its reasoning.
            - ``response_schema=MyModel`` → validated pydantic instance.
            - ``return_token_usage=True`` → ``(response, token_usage_dict)`` tuple.
        """
        if user_id is not None:
            llm, _ = await self.client(
                user_id, slot=slot, request_model=request_model, is_byok=is_byok,
                reasoning_effort=reasoning_effort, speed="standard" if waited_on else None,
            )
        else:
            # Scheduled task / system warmup — no BYOK/OAuth lookup, use
            # platform default. ``resolve_llm_config`` is typed ``user_id: str``
            # and makes a DB lookup via ``get_model_preference``; skipping it
            # keeps system callers DB-free.
            model_name = request_model or slot_model(self._agent_config.llm, slot)
            llm = create_llm(model_name, reasoning_effort=reasoning_effort)

        async with (
            recorded(between_turns, user_id, traced=not disable_tracing)
            if between_turns and user_id else contextlib.nullcontext()
        ):
            answer = await ask_at_its_speed(
                llm,
                lambda client: make_api_call(
                    client,
                    system_prompt=system_prompt or "",
                    user_prompt=user_prompt,
                    response_schema=response_schema,
                    return_token_usage=return_token_usage,
                    disable_tracing=disable_tracing,
                ),
                timeout=timeout,
            )
        if response_schema is not None:
            return answer
        # A model that reasons answers in blocks, its reasoning among them.
        if return_token_usage:
            content, usage = answer
            return format_llm_content(content)["text"], usage
        return format_llm_content(answer)["text"]
