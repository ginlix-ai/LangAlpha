"""Members' messages, and a scripted model that records what it is sent."""

from __future__ import annotations

from typing import Any

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, AnyMessage, HumanMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from pydantic import Field

from harness.agent.transcript.sender import MEMBER_SENDER_KEY

ANA = "a0000000-0000-4000-8000-000000000001"


def says(text: str, user_id: str = ANA, name: str = "Ana", *, mid: str) -> HumanMessage:
    return HumanMessage(content=text, id=mid, additional_kwargs={MEMBER_SENDER_KEY: {"user_id": user_id, "name": name}})


def turn(text: str, user_id: str = ANA, name: str = "Ana", *, mid: str) -> dict:
    """``says`` as a turn's input."""
    return {"messages": [{"role": "user", "content": text, "id": mid, MEMBER_SENDER_KEY: {"user_id": user_id, "name": name}}]}


class RecordingModel(BaseChatModel):
    """Answers from a script and records every request it is sent."""

    script: list[AIMessage] = Field(default_factory=list)
    requests: list[list[AnyMessage]] = Field(default_factory=list)

    @property
    def _llm_type(self) -> str:
        return "recording"

    def bind_tools(self, tools: Any, **kwargs: Any) -> RecordingModel:
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs) -> ChatResult:
        self.requests.append(list(messages))
        return ChatResult(generations=[ChatGeneration(message=self.script.pop(0))])
