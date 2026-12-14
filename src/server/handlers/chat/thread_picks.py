"""When a send's explicit choices become the thread's own."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from src.server.database.conversation.thread_settings import (
    Pick,
    Tuning,
    remember_picks,
)
from src.server.models.chat import ChatRequest
from src.server.services.thread_feed import publish_thread_tuning

from .admission_gate import is_agent_hand_off

StartHook = Callable[[Any], Awaitable[None]]


@dataclass
class ThreadPicks:
    model: Pick | None = None
    effort: Pick | None = None
    handoff: bool = False
    _changed: Tuning | None = field(default=None, init=False)

    @classmethod
    def for_send(
        cls, request: ChatRequest, thread: dict | None, *, dispatched: bool
    ) -> "ThreadPicks":
        held = thread or {}
        handoff = is_agent_hand_off(request, dispatched=dispatched)
        # Foreground effort overrides are per-turn. The composer saves its
        # own persistent tuning separately.
        effort = request.reasoning_effort if handoff else None
        return cls(
            model=Pick(request.llm_model, held.get("llm_model"))
            if request.llm_model
            else None,
            effort=Pick(effort, held.get("reasoning_effort"))
            if effort is not None
            else None,
            handoff=handoff,
        )

    def in_start(self, thread_id: str, before: StartHook | None) -> StartHook | None:
        """Both picks must be durable before the dispatch receipt."""
        if not self.handoff or not (self.model or self.effort):
            return before

        async def save(conn: Any) -> None:
            if before:
                await before(conn)
            self._changed = await remember_picks(
                thread_id, model=self.model, effort=self.effort, conn=conn
            )

        return save

    async def after_admission(
        self, thread_id: str, user_id: str, workspace_id: str | None, *, steered: bool = False
    ) -> None:
        # A steer has no START of its own and can name only a model.
        changed = self._changed
        if (steered or not self.handoff) and self.model:
            changed = await remember_picks(thread_id, model=self.model, effort=None)
        if self.handoff and changed:
            await publish_thread_tuning(
                user_id=user_id,
                thread_id=thread_id,
                workspace_id=workspace_id,
                llm_model=changed.llm_model,
                reasoning_effort=changed.reasoning_effort,
                fast_mode=changed.fast_mode,
            )
