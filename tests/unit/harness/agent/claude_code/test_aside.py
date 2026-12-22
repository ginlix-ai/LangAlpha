"""A question beside a finished turn, on the bundled CLI and the loopback API:
it opens on exactly what the turn sent, and keeps nothing."""

from __future__ import annotations

import json
from dataclasses import replace

import pytest
from langchain_core.messages import HumanMessage

from harness.agent.claude_code.launcher import LocalLauncher
from harness.agent.claude_code import aside
from harness.agent.claude_code.runtime import ClaudeTurn
from harness.agent.claude_code.session import RULES_KEY
from harness.agent.middleware.compaction import CacheCold

from .fake_api import FakeMessagesAPI
from .harness import new_graph, run_turn, spec

pytestmark = [pytest.mark.enable_socket, pytest.mark.asyncio, pytest.mark.needs_host("loopback")]

SPEC = spec("claude-sonnet-5-6")


def _launcher(api: FakeMessagesAPI) -> LocalLauncher:
    return LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})


async def _finished(api: FakeMessagesAPI) -> dict:
    graph = new_graph()
    await run_turn(SPEC, _launcher(api), graph, "t", [HumanMessage("RUN_TOOL please")])
    return await run_turn(SPEC, _launcher(api), graph, "t", [HumanMessage("Compare them")])


async def _ask(api: FakeMessagesAPI, values: dict, question: str = "What next?", of=SPEC):
    turn = ClaudeTurn(of, _launcher(api), identity="test-user", thread_key="t")
    return await turn.reply_between_turns(values, question)


def _unmarked(value) -> str:
    """``value`` without the cache marks, which each request places at its own
    end; a message the CLI marks is a list of blocks, one it doesn't its text."""
    if isinstance(value, dict):
        if isinstance(value.get("content"), str):
            value = {**value, "content": [{"type": "text", "text": value["content"]}]}
        return json.dumps({k: json.loads(_unmarked(v)) for k, v in value.items() if k != "cache_control"}, sort_keys=True)
    return json.dumps([json.loads(_unmarked(v)) for v in value] if isinstance(value, list) else value)


async def test_the_question_opens_on_what_the_turn_sent():
    async with FakeMessagesAPI() as api:
        values = await _finished(api)
        before, sent = json.dumps(values["claude_session"]), api.requests[-1]
        asked_from = len(api.requests)

        replied = await _ask(api, values)

        [request] = api.requests[asked_from:]
    assert replied.text == "ECHO What next?"
    assert (replied.input_tokens, replied.cached_tokens) == (3160, 3000)
    # Tools and prompt come first in the cache key, then the messages.
    assert request["tools"] == sent["tools"] and request["tools"]
    assert _unmarked(request["system"]) == _unmarked(sent["system"])
    shared = len(sent["messages"])
    assert [m["role"] for m in request["messages"][shared:]] == ["assistant", "user"]
    assert _unmarked(request["messages"][:shared]) == _unmarked(sent["messages"])
    for field in ("model", "thinking", "output_config", "max_tokens"):
        assert request.get(field) == sent.get(field)
    assert json.dumps(values["claude_session"]) == before


@pytest.mark.parametrize("question", ["FAIL_LIMIT", "RUN_TOOL"])
async def test_a_refusal_or_a_tool_call_is_no_answer(question):
    async with FakeMessagesAPI() as api:
        values = await _finished(api)
        assert (await _ask(api, values, question)).text == ""


async def _cold(api: FakeMessagesAPI, values: dict, of=SPEC) -> str:
    asked_from = len(api.requests)
    with pytest.raises(CacheCold) as cold:
        await _ask(api, values, of=of)
    assert len(api.requests) == asked_from
    return cold.value.reason


async def test_nothing_is_sent_on_a_cache_that_may_be_cold():
    async with FakeMessagesAPI() as api:
        values = await _finished(api)
        session = values["claude_session"]

        def with_entries(change) -> dict:
            return {**values, "claude_session": {**session, "entries": [change(json.loads(json.dumps(e))) for e in session["entries"]]}}

        def with_rules(**changed) -> dict:
            return {**values, RULES_KEY: {**values[RULES_KEY], **changed}}

        def uncached(tokens):
            def change(entry):
                usage = (entry.get("message") or {}).get("usage")
                if usage:
                    usage.update(input_tokens=tokens, cache_read_input_tokens=0, cache_creation_input_tokens=0)
                return entry

            return change

        # By this server's clock: the computer's may run ahead of it.
        assert await _cold(api, with_rules(requested_at=values[RULES_KEY]["requested_at"] - 3600)) == "expired"
        assert await _cold(api, with_rules(requested_at=None)) == "expired"
        assert await _cold(api, with_entries(uncached(3000))) == "not_cached"
        assert await _cold(api, with_entries(uncached(0))) == "not_cached"
        assert await _cold(api, values, of=replace(SPEC, effort="max")) == "request_changed"
        assert await _cold(api, values, of=spec("claude-opus-5-6")) == "request_changed"
        assert await _cold(api, {**values, "claude_session": None}) == "no_answer"


async def test_the_call_is_metered_even_where_its_close_fails(monkeypatch):
    metered = []

    async def meter(spec, usage):
        metered.append(usage)

    async def broken(client, launcher, prepared):
        await close(client, launcher, prepared)
        raise OSError("the computer went away")

    close = aside.end_launch
    monkeypatch.setattr(aside, "meter", meter)
    monkeypatch.setattr(aside, "end_launch", broken)
    async with FakeMessagesAPI() as api:
        values = await _finished(api)
        with pytest.raises(OSError):
            await _ask(api, values)
    [usage] = metered
    assert usage
