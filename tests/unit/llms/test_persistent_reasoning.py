"""Persistent reasoning (GPT-6.3 Astra): the effort mapping, the resolution in
``LLM``, the validator, and the Responses items langchain-openai would drop."""

import copy
import json
from pathlib import Path

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_openai import ChatOpenAI

import src.llms  # noqa: F401  (installs the langchain-openai patches)
from src.llms.llm import LLM
from src.llms.persistent_items import PERSISTENT_ITEM_TYPES
from src.llms.reasoning import (
    PERSISTENT,
    ReasoningSurfaceError,
    apply_reasoning_effort,
    validate_surface,
)
from src.llms.reasoning_payload import strip_reasoning

FIXTURES = Path(__file__).parent / "fixtures"
WRITE = "parameters.reasoning.effort"


def _apply(mode, parameters):
    surface = {"write": WRITE, "persistent": mode}
    p = copy.deepcopy(parameters)
    apply_reasoning_effort(PERSISTENT, p, {}, surface)
    return p


class TestApplyPersistent:
    def test_hosted_drops_effort_and_sets_the_deadline(self):
        p = _apply("hosted", {"reasoning": {"effort": "medium", "summary": "auto"}})
        assert p["reasoning"] == {
            "summary": "auto",
            "experimental": {"persistent": {"deadline": "24h"}},
        }

    def test_client_disables_effort_and_sends_no_deadline(self):
        p = _apply("client", {"reasoning": {"effort": "medium", "summary": "auto"}})
        assert p["reasoning"] == {"effort": "disabled", "summary": "auto"}

    def test_a_model_without_the_mode_is_left_alone(self):
        p = {"reasoning": {"effort": "medium"}}
        apply_reasoning_effort(PERSISTENT, p, {}, {"write": WRITE})
        assert p == {"reasoning": {"effort": "medium"}}


class TestValidateSurface:
    def test_modes_are_accepted(self):
        for mode in ("hosted", "client"):
            validate_surface("m", {"write": WRITE, "persistent": mode})

    def test_unknown_mode_is_refused(self):
        with pytest.raises(ReasoningSurfaceError):
            validate_surface("m", {"write": WRITE, "persistent": "forever"})

    def test_needs_the_responses_effort_write(self):
        with pytest.raises(ReasoningSurfaceError):
            validate_surface("m", {"persistent": "hosted"})


class TestLLMResolution:
    def test_hosted_model_runs_persistent(self):
        llm = LLM("gpt-6.3-astra", api_key="k", reasoning_effort="persistent")
        assert llm.resolved_reasoning_effort == PERSISTENT
        assert "effort" not in llm.parameters["reasoning"]
        assert (
            llm.parameters["reasoning"]["experimental"]["persistent"]["deadline"]
            == "24h"
        )
        assert LLM.get_model_config().get_persistent_mode("gpt-6.3-astra") == "hosted"

    def test_client_model_runs_persistent_with_effort_disabled(self):
        llm = LLM("gpt-6.3-astra-oauth", api_key="k", reasoning_effort="persistent")
        assert llm.resolved_reasoning_effort == PERSISTENT
        assert llm.parameters["reasoning"]["effort"] == "disabled"
        assert (
            LLM.get_model_config().get_persistent_mode("gpt-6.3-astra-oauth")
            == "client"
        )

    def test_model_without_the_mode_runs_at_its_default(self):
        llm = LLM("gpt-6.2-sol", api_key="k", reasoning_effort="persistent")
        assert llm.resolved_reasoning_effort == "medium"
        assert llm.parameters["reasoning"]["effort"] == "medium"
        assert LLM.get_model_config().get_persistent_mode("gpt-6.2-sol") is None

    def test_manifest_resolver_matches(self):
        config = LLM.get_model_config()
        assert (
            config.resolve_reasoning_effort("gpt-6.3-astra", PERSISTENT) == PERSISTENT
        )
        assert config.resolve_reasoning_effort("gpt-6.2-sol", PERSISTENT) != PERSISTENT


# ---------------------------------------------------------------------------
# Responses items
# ---------------------------------------------------------------------------

HOSTED = {"summary": "auto", "experimental": {"persistent": {"deadline": "24h"}}}


def _model(reasoning):
    return ChatOpenAI(
        model="gpt-6.3-astra",
        api_key="x",
        use_responses_api=True,
        output_version="responses/v1",
        reasoning=reasoning,
        store=False,
    )


def _parsed_message():
    from openai._models import construct_type
    from openai.types.responses import Response

    import langchain_openai.chat_models.base as base

    raw = json.loads((FIXTURES / "persistent_response.json").read_text())
    resp = construct_type(type_=Response, value=raw)
    return (
        base._construct_lc_result_from_responses_api(
            resp, output_version="responses/v1"
        )
        .generations[0]
        .message
    )


def _kinds(items):
    return [i.get("type", i.get("role")) for i in items]


def _history():
    msg = _parsed_message()
    return [
        HumanMessage("hi"),
        msg,
        ToolMessage("5", tool_call_id=msg.tool_calls[0]["id"]),
    ]


class TestPersistentItems:
    def test_a_response_keeps_its_items_in_order(self):
        types = [b["type"] for b in _parsed_message().content]
        assert [t for t in types if t in PERSISTENT_ITEM_TYPES] == [
            "reasoning_deadline",
            "current_time_reminder",
            "clock_call",
            "clock_call_output",
            "current_time_reminder",
        ]
        assert types.index("reasoning_deadline") == 0
        assert not any(b.get("type") == "compaction" for b in _parsed_message().content)

    def test_a_stream_keeps_its_item(self):
        import langchain_openai.chat_models.base as base
        from openai._models import construct_type
        from openai.types.responses import ResponseStreamEvent

        events = json.loads((FIXTURES / "persistent_stream_events.json").read_text())
        ci = coi = csi = -1
        full = None
        out_idx: dict = {}
        for raw in events:
            ev = construct_type(type_=ResponseStreamEvent, value=raw)
            ci, coi, csi, gen = base._convert_responses_chunk_to_generation_chunk(
                ev,
                ci,
                coi,
                csi,
                output_version="responses/v1",
                item_output_indices=out_idx,
                function_call_arguments={},
            )
            if gen is not None:
                full = gen.message if full is None else full + gen.message
        types = [b.get("type") for b in full.content]
        assert "current_time_reminder" in types
        assert "compaction" not in types

    def test_a_persistent_request_replays_them_and_adds_the_clock(self):
        payload = _model(HOSTED)._get_request_payload(_history())
        kinds = _kinds(payload["input"])
        for t in PERSISTENT_ITEM_TYPES:
            assert t in kinds
        assert kinds.index("reasoning_deadline") < kinds.index("clock_call")
        assert {"type": "clock"} in payload["tools"]

    def test_the_clock_is_not_added_twice(self):
        payload = _model(HOSTED)._get_request_payload(
            _history(), tools=[{"type": "clock"}]
        )
        assert [t for t in payload["tools"] if t.get("type") == "clock"] == [
            {"type": "clock"}
        ]

    def test_a_request_that_is_not_persistent_drops_them(self):
        payload = _model({"effort": "medium"})._get_request_payload(_history())
        assert not PERSISTENT_ITEM_TYPES & set(_kinds(payload["input"]))
        assert {"type": "clock"} not in (payload.get("tools") or [])

    def test_strip_reasoning_drops_them(self):
        stripped = strip_reasoning(_parsed_message())
        assert not PERSISTENT_ITEM_TYPES & {b.get("type") for b in stripped.content}
        assert (
            any(b.get("type") == "function_call" for b in stripped.content)
            or stripped.tool_calls
        )

    def test_strip_reasoning_drops_a_message_of_only_items(self):
        msg = AIMessage(content=[{"type": "clock_call", "call_id": "c", "id": "cc_1"}])
        out = strip_reasoning(msg)
        assert out is None or not out.content
