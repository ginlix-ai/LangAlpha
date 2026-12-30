"""Tests for ChatCodexOpenAI's request payload."""

from langchain_core.messages import AIMessage, HumanMessage, SystemMessage

from src.llms.extension.codex import ChatCodexOpenAI


def _make_llm(**overrides):
    defaults = {
        "model": "gpt-5.6-sol",
        "api_key": "fake",
        "output_version": "responses/v1",
        "store": False,
    }
    defaults.update(overrides)
    return ChatCodexOpenAI(**defaults)


class TestSystemToDeveloper:
    """The system prompt goes out as a developer message where it stood, the
    shape codex-rs sends, and never in ``instructions``, which GPT-6.2 leaves
    out of the cached prefix."""

    def test_system_message_sent_as_leading_developer_message(self):
        payload = _make_llm()._get_request_payload(
            [SystemMessage(content="You are a research agent."), HumanMessage(content="Hello")]
        )

        assert "instructions" not in payload
        first, second = payload["input"]
        assert first["role"] == "developer"
        assert first["content"] == "You are a research agent."
        assert second["role"] == "user"

    def test_multiblock_system_message_keeps_its_blocks(self):
        payload = _make_llm()._get_request_payload(
            [
                SystemMessage(content=[{"type": "text", "text": "Part one."}, {"type": "text", "text": "Part two."}]),
                HumanMessage(content="Hello"),
            ]
        )

        first = payload["input"][0]
        assert first["role"] == "developer"
        assert [b["text"] for b in first["content"]] == ["Part one.", "Part two."]


class TestStatelessIdContract:
    """Pins the langchain-openai store=False behavior we depend on since
    dropping our own reasoning-id stripping: unpersisted msg_ ids are removed
    from replayed assistant items, while encrypted reasoning items are kept
    with their rs_ id. A dependency bump that regresses this breaks codex
    turn replay (400s), so it must fail here first.
    """

    def test_msg_id_dropped_encrypted_reasoning_kept(self):
        llm = _make_llm(
            model_kwargs={}, include=["reasoning.encrypted_content"]
        )
        messages = [
            HumanMessage(content="q1"),
            AIMessage(
                content=[
                    {
                        "type": "reasoning",
                        "id": "rs_abc123",
                        "summary": [],
                        "encrypted_content": "enc-blob",
                    },
                    {"type": "text", "text": "Answer one.", "id": "msg_abc123"},
                ]
            ),
            HumanMessage(content="q2"),
        ]
        payload = llm._get_request_payload(messages)

        items = [i for i in payload["input"] if isinstance(i, dict)]
        reasoning = [i for i in items if i.get("type") == "reasoning"]
        assert reasoning == [
            {
                "type": "reasoning",
                "id": "rs_abc123",
                "summary": [],
                "encrypted_content": "enc-blob",
            }
        ]
        assistant = [i for i in items if i.get("role") == "assistant"]
        assert len(assistant) == 1
        assert "id" not in assistant[0]
