"""``ChatResponses`` over the installed OpenAI SDK and langchain-openai: raw
reasoning kept and sent back, and a stored response continued only while it
stands for the history held here.

Requests are read off the wire (``responses_mock``), and every case that has a
stream and an async twin runs all four ways.
"""

import asyncio
import json

import httpx2
import openai
import pytest
from langchain.agents import create_agent
from langchain_core.messages import AIMessage, ChatMessage, HumanMessage, SystemMessage, ToolMessage
from langchain_core.tools import tool
from langchain_openai import ChatOpenAI
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer

import src.llms  # noqa: F401  installs the langchain-openai patches
from harness.agent.middleware.model_resilience import ModelResilienceMiddleware
from harness.agent.middleware.reasoning_compat import (
    ReasoningCompatibilityMiddleware,
    _sanitize,
)
from src.llms.content_normalizer import normalize_text_content
from src.llms.content_utils import ReasoningSpacer, format_llm_content
from src.llms.extension import ChatDashScope, ChatResponses
from src.llms.extension.responses import CHAIN_KEY
from src.llms.llm import LLM
from src.llms.provider_compaction import native_kind
from src.llms.reasoning_payload import strip_reasoning_references
from src.server.utils.assistant_content import visible_ai_content
from tests.unit.llms.responses_mock import (
    ResponsesServer,
    call,
    message,
    reasoning,
    refusal,
    response,
    sse,
    stream_events,
)

THOUGHT = "First the price, then the volume; the tool has both, so one lookup is enough."
SYSTEM = SystemMessage("Follow the house rules.")
ASK = HumanMessage("Look it up.")


@pytest.fixture(autouse=True)
def _no_tracing(monkeypatch):
    monkeypatch.setenv("LANGSMITH_TRACING", "false")
    monkeypatch.setenv("LANGCHAIN_TRACING_V2", "false")


@pytest.fixture(params=["sync-stream", "async-stream", "sync-whole", "async-whole"])
def ask(request):
    """Calls a client one of the four ways and returns the message a caller gets."""
    way, shape = request.param.split("-")

    def run(client, messages, **kwargs):
        client = client.model_copy(update={"streaming": shape == "stream"})
        if way == "async":
            return asyncio.run(client.ainvoke(messages, **kwargs))
        return client.invoke(messages, **kwargs)

    return run


def lookup_reply(n=1, thought=THOUGHT):
    return [reasoning(f"rs_{n}", thought), call(f"fc_{n}", f"call_{n}", "lookup", symbol="X")]


def result(n=1, text="42"):
    return ToolMessage(text, tool_call_id=f"call_{n}")


def stored(msg):
    """The message as the next turn reads it, out of a checkpoint."""
    serde = JsonPlusSerializer()
    return serde.loads_typed(serde.dumps_typed(msg))


def raw_texts(items):
    return [
        [part["text"] for part in item["content"]] for item in items if item.get("type") == "reasoning"
    ]


def kinds(items):
    return [item.get("type") for item in items]


def raw_client(server, **kwargs):
    return server.client(ChatResponses, raw_reasoning=True, **kwargs)


def chained_client(server, **kwargs):
    return server.client(ChatResponses, chain_responses=True, raw_reasoning=True, **kwargs)


class TestRawReasoning:
    def test_a_tool_turn_goes_back_with_its_reasoning(self, ask):
        server = ResponsesServer(lookup_reply(), [message("msg_1", "It is 42.")])
        client = raw_client(server)
        first = stored(ask(client, [SYSTEM, ASK]))
        ask(client, [SYSTEM, ASK, first, result()])
        sent = server.requests[1]["input"]
        assert kinds(sent) == ["message", "message", "reasoning", "function_call", "function_call_output"]
        assert sent[2] == {
            "type": "reasoning",
            "id": "rs_1",
            "summary": [],
            "content": [{"type": "reasoning_text", "text": THOUGHT}],
            "status": "completed",
        }
        assert sent[3]["call_id"] == sent[4]["call_id"] == "call_1"
        assert json.loads(sent[3]["arguments"]) == {"symbol": "X"}
        assert "store" not in server.requests[1]

    def test_store_false_keeps_it_too(self, ask):
        """langchain-openai's stateless form drops an item with no encrypted content."""
        server = ResponsesServer(lookup_reply(), [message("msg_1", "ok")])
        client = raw_client(server, store=False)
        first = ask(client, [ASK])
        ask(client, [ASK, first, result()])
        assert raw_texts(server.requests[1]["input"]) == [[THOUGHT]]
        assert server.requests[1]["store"] is False

    def test_parts_and_items_stay_apart_and_in_order(self, ask):
        server = ResponsesServer(
            [
                reasoning("rs_a", "one", "two"),
                call("fc_1", "call_1", "lookup", symbol="X"),
                reasoning("rs_b", "three"),
                call("fc_2", "call_2", "lookup", symbol="Y"),
            ],
            [message("msg_1", "ok")],
        )
        client = raw_client(server)
        first = ask(client, [ASK])
        ask(client, [ASK, first, result(1), result(2)])
        sent = server.requests[1]["input"]
        assert kinds(sent)[1:5] == ["reasoning", "function_call", "reasoning", "function_call"]
        assert raw_texts(sent) == [["one", "two"], ["three"]]
        assert [i["call_id"] for i in sent if "call_id" in i] == ["call_1", "call_2", "call_1", "call_2"]

    @pytest.mark.parametrize("deltas", [True, False])
    def test_text_is_stored_once_however_it_arrives(self, deltas):
        """Deltas repeated by the closing events, or closing events alone."""
        server = ResponsesServer(lookup_reply())
        server.deltas = deltas
        reply = raw_client(server, streaming=True).invoke([ASK])
        assert raw_texts(reply.content) == [[THOUGHT]]

    @pytest.mark.parametrize("extra", [{}, {"encrypted_content": "sealed"}])
    def test_an_item_only_its_closing_event_announces(self, extra):
        body = response("resp_1", [reasoning("rs_1", THOUGHT, **extra), message("msg_1", "ok")])
        events = stream_events(body, deltas=False)
        del events[1]
        server = ResponsesServer()
        server.answer_with = lambda _: sse(events)
        reply = raw_client(server, streaming=True).invoke([ASK])
        assert kinds(reply.content) == ["reasoning", "text"]
        assert raw_texts(reply.content) == [[THOUGHT]]
        assert reply.content[0].get("encrypted_content") == extra.get("encrypted_content")

    def test_encrypted_content_rides_with_the_text(self, ask):
        server = ResponsesServer(
            [reasoning("rs_1", THOUGHT, encrypted_content="sealed"), message("msg_1", "a")],
            [message("msg_2", "b")],
        )
        client = raw_client(server)
        first = ask(client, [ASK])
        ask(client, [ASK, first, HumanMessage("more")])
        item = server.requests[1]["input"][1]
        assert item["encrypted_content"] == "sealed"
        assert item["content"] == [{"type": "reasoning_text", "text": THOUGHT}]

    def test_a_model_that_seals_its_reasoning_works_behind_the_same_flags(self, ask):
        """One endpoint may serve both kinds: a model that shows a summary and
        seals the original goes back as it came, summary unchanged and once."""
        summary = [{"type": "summary_text", "text": "Checked the price."}]
        sealed = reasoning("rs_1", summary=summary, encrypted_content="sealed")
        server = ResponsesServer(
            [sealed, call("fc_1", "call_1", "lookup", symbol="X")], [message("msg_1", "It is 42.")]
        )
        client = chained_client(server)
        first = stored(ask(client, [SYSTEM, ASK]))
        assert format_llm_content(first.content)["reasoning"] == "Checked the price."
        server.expire()
        ask(client, [SYSTEM, ASK, first, result()])
        assert server.requests[1]["previous_response_id"] == "resp_1"
        sent = server.requests[2]["input"]
        assert kinds(sent)[-3:] == ["reasoning", "function_call", "function_call_output"]
        item = sent[-3]
        assert item["encrypted_content"] == "sealed"
        assert [part["text"] for part in item["summary"]] == ["Checked the price."]
        assert not item.get("content")

    def test_a_summary_alone_is_not_sent_as_a_reference(self, ask):
        summary = reasoning("rs_1", summary=[{"type": "summary_text", "text": "Checked."}])
        server = ResponsesServer([summary, *lookup_reply()[1:]], [message("msg_1", "42")])
        client = raw_client(server)
        ask(client, [ASK, ask(client, [ASK]), result()])
        assert kinds(server.requests[1]["input"])[1:] == ["function_call", "function_call_output"]

    def test_late_text_lands_on_its_own_item(self):
        """A closing event after the next item opened neither moves nor splits it."""
        events = stream_events(response("resp_1", [reasoning("rs_1", THOUGHT), message("msg_1", "It is 42.")]))
        done = next(e for e in events if e["type"] == "response.reasoning_text.done")
        events = [e for e in events if not e["type"].startswith("response.reasoning_text")]
        at = next(n for n, e in enumerate(events) if e["type"] == "response.output_text.delta")
        events = [e for e in events[: at + 1] if e.get("item", {}).get("status") != "completed"] + [done] + events[at + 1 :]
        server = ResponsesServer()
        server.answer_with = lambda body: sse(events)
        reply = raw_client(server, streaming=True).invoke([ASK])
        assert raw_texts(reply.content) == [[THOUGHT]]
        assert [b["text"] for b in reply.content if b["type"] == "text"] == ["It is 42."]

    def test_a_late_close_stays_on_its_own_item(self):
        events = stream_events(
            response("resp_1", [reasoning("rs_1", THOUGHT, encrypted_content="sealed"), message("msg_1", "It is 42.")])
        )
        close = next(e for e in events if e["type"] == "response.output_item.done")
        events.remove(close)
        events.insert(-3, close)
        server = ResponsesServer()
        server.answer_with = lambda _: sse(events)
        reply = raw_client(server, streaming=True).invoke([ASK])
        assert kinds(reply.content) == ["reasoning", "text"]
        assert reply.content[0]["encrypted_content"] == "sealed"
        assert reply.text == "It is 42."

    def test_readers_show_it_live_and_from_history(self):
        server = ResponsesServer([reasoning("rs_a", "one", "two"), message("msg_1", "ok")])
        spacer, live, whole = ReasoningSpacer(), "", None
        for chunk in raw_client(server).stream([ASK]):
            whole = chunk if whole is None else whole + chunk
            text, kind = normalize_text_content(chunk.content)
            if kind == "reasoning":
                live += spacer.space(chunk.content, text)
        assert live == "one\n\ntwo"
        assert visible_ai_content(stored(whole))[:2] == ("ok", "one\n\ntwo")
        assert format_llm_content(whole.content)["reasoning"] == "one\n\ntwo"
        assert format_llm_content(whole.content_blocks)["reasoning"] == "one\n\ntwo"

    def test_an_item_with_a_summary_too_reads_the_same_live_and_later(self):
        body = response("resp_1", [reasoning("rs_1", "raw"), message("msg_1", "ok")])
        events = stream_events(body)
        at = {"item_id": "rs_1", "output_index": 0, "summary_index": 0}
        events.insert(2, {"type": "response.reasoning_summary_text.delta", "delta": "short", **at})
        server = ResponsesServer()
        server.answer_with = lambda _: sse(events)
        spacer, live, whole = ReasoningSpacer(), "", None
        for chunk in raw_client(server).stream([ASK]):
            whole = chunk if whole is None else whole + chunk
            text, kind = normalize_text_content(chunk.content)
            if kind == "reasoning":
                live += spacer.space(chunk.content, text)
        assert live == "short\n\nraw"
        assert visible_ai_content(stored(whole))[1] == live

    def test_only_a_marked_client_keeps_it(self):
        plain = ResponsesServer(lookup_reply()).client(ChatOpenAI, streaming=True).invoke([ASK])
        assert raw_texts(plain.content) == [[]]
        unmarked = ResponsesServer(lookup_reply()).client(ChatResponses, streaming=True).invoke([ASK])
        assert raw_texts(unmarked.content) == [[]]
        qwen = ResponsesServer(lookup_reply()).client(ChatDashScope, streaming=True).invoke([ASK])
        assert "".join(p["text"] for p in qwen.content[0]["summary"]) == THOUGHT
        assert qwen.content[0]["content"] == []

    def test_streams_reusing_item_ids_do_not_share_text(self):
        servers = [ResponsesServer(lookup_reply(thought=t)) for t in ("alpha alpha", "beta beta beta")]

        async def both():
            return await asyncio.gather(
                *(raw_client(s, streaming=True).ainvoke([ASK]) for s in servers)
            )

        assert [raw_texts(m.content) for m in asyncio.run(both())] == [[["alpha alpha"]], [["beta beta beta"]]]


class TestReasoningCompatibility:
    def reply(self, origin="here"):
        return AIMessage(
            content=lookup_reply(),
            tool_calls=[{"name": "lookup", "args": {"symbol": "X"}, "id": "call_1"}],
            response_metadata={"reasoning_origin": origin},
        )

    def test_it_never_reaches_another_provider(self):
        out, _ = _sanitize([ASK, self.reply("openai"), result()], "anthropic")
        assert kinds(out[1].content) == ["function_call"]

    def test_a_foreign_tool_turn_is_padded_in_the_shape_the_wire_keeps(self):
        out, stats = _sanitize([ASK, self.reply("openai"), result()], "here", pad_tool_turns=True, raw_reasoning=True)
        server = ResponsesServer([message("msg_1", "ok")])
        raw_client(server).invoke(out)
        assert stats.msgs_padded == 1
        assert raw_texts(server.requests[0]["input"]) == [[" "]]

    def test_an_emptied_item_is_padded_and_not_sent(self):
        """What a stream stored before its raw text was kept."""
        bare = self.reply()
        bare = bare.model_copy(update={"content": [{**reasoning("rs_1"), "content": []}, bare.content[1]]})
        out, _ = _sanitize([ASK, bare, result()], "openai", pad_tool_turns=True, raw_reasoning=True)
        server = ResponsesServer([message("msg_1", "ok")])
        raw_client(server).invoke(out)
        assert raw_texts(server.requests[0]["input"]) == [[" "]]

    def test_a_reference_strip_leaves_an_item_that_carries_its_text(self):
        history = [ASK, self.reply()]
        assert strip_reasoning_references(history) is history


def _offloaded(msg):
    """Compaction's cut: the parsed arguments change, the native block does not."""
    return msg.model_copy(update={"tool_calls": [{**msg.tool_calls[0], "args": {"symbol": "<saved to a file>"}}]})


class TestContinuation:
    def test_the_next_request_sends_only_what_followed(self, ask):
        server = ResponsesServer(lookup_reply(), [message("msg_1", "42")], [message("msg_2", "bye")])
        client = chained_client(server)
        history = [SYSTEM, ASK]
        history += [stored(ask(client, history)), result()]
        history += [stored(ask(client, history)), HumanMessage("Thanks.")]
        ask(client, history)
        assert [r.get("previous_response_id") for r in server.requests] == [None, "resp_1", "resp_2"]
        assert kinds(server.requests[1]["input"]) == ["function_call_output"]
        assert [i["content"] for i in server.requests[2]["input"]] == ["Thanks."]

    def test_the_server_reads_what_a_full_history_would_say(self, ask):
        """The claim the id rests on: continuing leaves the server with the
        conversation held here, and so does starting over once it is dropped."""
        def said(item):
            text = [part["text"] for part in item["content"]] if isinstance(item.get("content"), list) else item.get("content")
            return [item.get("role"), text, *(item.get(k) for k in ("type", "call_id", "name", "arguments", "output"))]

        def converse(chain, expire_before=None):
            replies = [lookup_reply(1), lookup_reply(2, "Now the volume."), [message("m1", "42")], [message("m2", "Bye.")]]
            server = ResponsesServer(*replies)
            client = server.client(ChatResponses, raw_reasoning=True, chain_responses=chain)
            history = [SYSTEM, ASK]
            after = [[result(1)], [result(2)], [HumanMessage("Thanks."), HumanMessage("Anything else?")], []]
            for n, following in enumerate(after):
                if n == expire_before:
                    server.expire()
                history += [stored(ask(client, history)), *following]
            return server, [[said({"type": "message", **item}) for item in read] for read in server.read]

        _, whole = converse(False)
        chained, continued = converse(True)
        assert [len(r["input"]) for r in chained.requests] == [2, 1, 1, 2]
        assert continued == whole
        recovered, rebuilt = converse(True, expire_before=2)
        assert len(recovered.requests) == 5
        assert rebuilt == whole

    def test_storing_is_never_turned_on(self, ask):
        server = ResponsesServer(lookup_reply(), [message("msg_1", "42")])
        client = chained_client(server, store=False)
        first = ask(client, [ASK])
        ask(client, [ASK, first, result()])
        assert CHAIN_KEY not in first.response_metadata
        assert all("previous_response_id" not in r and r["store"] is False for r in server.requests)

    @pytest.mark.parametrize(
        "change",
        [
            pytest.param(lambda h: [SystemMessage("New rules."), *h[1:]], id="system prompt"),
            pytest.param(lambda h: [h[0], HumanMessage("Something else."), *h[2:]], id="edited message"),
            pytest.param(lambda h: [h[0], HumanMessage("Summary so far."), *h[2:]], id="compaction"),
            pytest.param(
                lambda h: [*h[:2], h[2].model_copy(update={"content": h[2].content[1:]}), h[3]],
                id="reply stripped of its reasoning",
            ),
            pytest.param(lambda h: h[1:], id="message removed"),
            pytest.param(lambda h: [*h[:2], _offloaded(h[2]), h[3]], id="tool arguments offloaded"),
        ],
    )
    def test_a_changed_history_is_sent_in_full(self, change):
        server = ResponsesServer(lookup_reply(), [message("msg_1", "42")])
        client = chained_client(server)
        first = client.invoke([SYSTEM, ASK])
        changed = change([SYSTEM, ASK, first, result()])
        client.invoke(changed)
        assert "previous_response_id" not in server.requests[1]
        assert kinds(server.requests[1]["input"])[-2:] == ["function_call", "function_call_output"]

    def test_a_changed_role_is_sent_in_full(self):
        server = ResponsesServer(lookup_reply(), [message("msg_1", "42")])
        client = chained_client(server)
        first = client.invoke([ChatMessage("Look it up.", role="user")])
        client.invoke([ChatMessage("Look it up.", role="developer"), first, result()])
        assert "previous_response_id" not in server.requests[1]

    @pytest.mark.parametrize("other", [{"model": "other-model"}, {"base_url": "https://elsewhere.test/v1"}])
    def test_another_model_or_endpoint_never_sees_the_id(self, other):
        server = ResponsesServer(lookup_reply(), [message("msg_1", "42")])
        first = chained_client(server).invoke([ASK])
        chained_client(server, **other).invoke([ASK, first, result()])
        assert "previous_response_id" not in server.requests[1]
        assert "resp_1" not in json.dumps(server.requests[1])

    def test_a_reply_from_elsewhere_in_between_is_sent_in_full(self):
        server = ResponsesServer([message("msg_1", "a")], [message("msg_2", "c")])
        client = chained_client(server)
        first = client.invoke([ASK])
        other = AIMessage("b", response_metadata={"id": "resp_foreign"})
        client.invoke([ASK, first, HumanMessage("and?"), other, HumanMessage("so?")])
        assert "previous_response_id" not in server.requests[1]
        assert len(server.requests[1]["input"]) == 5

    def test_a_callers_own_id_is_left_to_the_caller(self, ask):
        server = ResponsesServer()
        with pytest.raises(openai.BadRequestError) as raised:
            ask(chained_client(server), [ASK], previous_response_id="resp_mine")
        assert raised.value.code == "InvalidParameter.PreviousResponseNotFound"
        assert [r["previous_response_id"] for r in server.requests] == ["resp_mine"]

    @pytest.mark.parametrize(
        "chosen", [{"input": [{"role": "user", "content": "else"}]}, {"input": []}, {"conversation": "conv_1"}], ids=str
    )
    def test_nothing_continues_from_an_answer_to_other_input(self, chosen):
        first = chained_client(ResponsesServer(lookup_reply()), extra_body=chosen).invoke([ASK])
        assert CHAIN_KEY not in first.response_metadata

    def test_a_caller_who_asks_for_no_parent_gets_the_full_history(self):
        server = ResponsesServer(lookup_reply(), [message("msg_1", "42")])
        first = chained_client(server).invoke([SYSTEM, ASK])
        client = chained_client(server, extra_body={"previous_response_id": None})
        client.invoke([SYSTEM, ASK, first, result()])
        assert server.requests[1]["previous_response_id"] is None
        assert len(server.requests[1]["input"]) == 5

    def test_a_moving_cache_breakpoint_does_not_break_it(self):
        """It sits on the newest message of each request, a tool result included."""
        def marked(msg):
            mark = {"prompt_cache_breakpoint": {"mode": "explicit"}}
            return msg.model_copy(update={"content": [{"type": "text", "text": msg.content, **mark}]})

        server = ResponsesServer(lookup_reply(), [message("msg_1", "a")], [message("msg_2", "b")])
        client = chained_client(server)
        history, more = [SYSTEM, ASK], [result(), HumanMessage("two")]
        for following in [*more, None]:
            reply = client.invoke([*history[:-1], marked(history[-1])])
            history += [reply, following]
        assert "prompt_cache_breakpoint" in json.dumps(server.requests[1]["input"])
        assert [r.get("previous_response_id") for r in server.requests] == [None, "resp_1", "resp_2"]

    def test_an_endpoint_named_by_the_environment_is_told_apart(self, monkeypatch):
        server = ResponsesServer(lookup_reply(), [message("msg_1", "42")])
        monkeypatch.setenv("OPENAI_BASE_URL", "https://one.test/v1")
        first = chained_client(server, base_url=None).invoke([ASK])
        monkeypatch.setenv("OPENAI_BASE_URL", "https://two.test/v1")
        chained_client(server, base_url=None).invoke([ASK, first, result()])
        assert "previous_response_id" not in server.requests[1]

    def test_the_padding_a_route_needs_does_not_break_it(self):
        server = ResponsesServer([call("fc_1", "call_1", "lookup", symbol="X")], [message("msg_1", "42")])
        client = chained_client(server)
        first = client.invoke([ASK])
        first.response_metadata["reasoning_origin"] = "here"
        padded, _ = _sanitize([ASK, first, result()], "here", pad_tool_turns=True, raw_reasoning=True)
        assert padded[1] is not first
        client.invoke(padded)
        assert server.requests[1]["previous_response_id"] == "resp_1"


def _code(code, status=400):
    return lambda parent: refusal(status, code, "gone", None)


GONE = [
    pytest.param(_code("InvalidParameter.PreviousResponseNotFound"), id="namespaced code"),
    pytest.param(_code("previous_response_not_found"), id="openai code"),
    pytest.param(lambda p: refusal(404, None, f"Response with id '{p}' not found.", "response_id"), id="404 naming the id"),
    pytest.param(lambda p: refusal(404, None, "not found", "previous_response_id"), id="404 naming the parameter"),
]

UNRELATED = [
    pytest.param(_code("InvalidParameter"), id="other bad request"),
    pytest.param(lambda p: refusal(400, "unsupported_parameter", "not supported", "previous_response_id"), id="parameter unsupported"),
    pytest.param(_code("model_not_found", 404), id="unknown model"),
    pytest.param(lambda p: refusal(404, "model_not_found", f"No model for {p}", "model"), id="unknown model naming the id"),
    pytest.param(lambda p: refusal(404, None, f"No model for {p}", "model"), id="unknown model with no code"),
    pytest.param(_code("invalid_api_key", 401), id="auth"),
    pytest.param(_code("rate_limit_exceeded", 429), id="rate limit"),
    pytest.param(_code("server_error", 500), id="server error"),
]


class TestRecovery:
    def expired(self, ask, refuse=None, outputs=None):
        server = ResponsesServer(
            lookup_reply(), *(outputs or [[message("msg_1", "42")], [message("msg_2", "bye")]]), refuse=refuse
        )
        client = chained_client(server)
        first = stored(ask(client, [SYSTEM, ASK]))
        server.expire()
        return server, client, [SYSTEM, ASK, first, result()]

    @pytest.mark.parametrize("refuse", GONE)
    def test_a_missing_parent_is_answered_from_the_full_history(self, ask, refuse):
        server, client, history = self.expired(ask, refuse)
        answer = ask(client, history)
        assert answer.text == "42"
        _, continued, full = server.requests
        assert continued["previous_response_id"] == "resp_1"
        assert "previous_response_id" not in full
        assert kinds(full["input"]) == ["message", "message", "reasoning", "function_call", "function_call_output"]
        assert full["input"][0]["content"] == SYSTEM.content
        assert raw_texts(full["input"]) == [[THOUGHT]]
        assert full["input"][-1] == {"type": "function_call_output", "call_id": "call_1", "output": "42"}
        assert "id" not in full["input"][3]
        # The rest of the request is the one that was refused.
        for body in (continued, full):
            body.pop("input"), body.pop("previous_response_id", None)
        assert continued == full

    def test_the_fresh_id_carries_the_next_request(self, ask):
        server, client, history = self.expired(ask)
        history += [stored(ask(client, history)), HumanMessage("Thanks.")]
        ask(client, history)
        assert [r.get("previous_response_id") for r in server.requests] == [None, "resp_1", None, "resp_2"]

    @pytest.mark.parametrize("refuse", UNRELATED)
    def test_any_other_refusal_is_raised_as_it_came(self, ask, refuse):
        server, client, history = self.expired(ask, refuse)
        with pytest.raises(Exception):
            ask(client, history)
        assert len(server.requests) == 2

    def test_the_full_request_is_tried_once(self, ask):
        server, client, history = self.expired(ask)
        server.answer_with = lambda body: refusal(400, "previous_response_not_found", "gone")
        with pytest.raises(Exception) as raised:
            ask(client, history)
        assert len(server.requests) == 3
        assert raised.value.__context__ is None or "resp_1" not in str(raised.value.__context__)

    @pytest.mark.parametrize("shape", ["failed", "error", "sdk"])
    @pytest.mark.parametrize("is_async", [False, True])
    def test_a_refusal_inside_the_stream_leaves_nothing_behind(self, shape, is_async):
        def refuse(parent):
            body = response("resp_dead", [], status="failed", error={"code": "previous_response_not_found", "message": "gone"})
            started = {"type": "response.created", "response": {**body, "status": "in_progress", "error": None}}
            end = {
                "failed": {"type": "response.failed", "response": body},
                "error": {"type": "error", "code": "previous_response_not_found", "message": "gone", "param": None},
                "sdk": {"type": "error", "error": {"code": "previous_response_not_found", "message": "gone"}},
            }[shape]
            return sse([started, end])

        way = (lambda c, m: asyncio.run(c.ainvoke(m))) if is_async else (lambda c, m: c.invoke(m))
        server, client, history = self.expired(way, refuse)
        answer = way(client.model_copy(update={"streaming": True}), history)
        assert answer.text == "42"
        assert answer.response_metadata["id"] == "resp_2"

    def test_a_refusal_in_a_whole_body_is_recovered_too(self):
        body = response("resp_9", [], status="failed", error={"code": "previous_response_not_found", "message": "gone"})
        server, client, history = self.expired(lambda c, m: c.invoke(m), lambda parent: httpx2.Response(200, json=body))
        assert client.invoke(history).text == "42"

    def test_a_failure_after_output_is_not_replayed(self):
        """The client already has part of an answer, whatever the code says."""
        server, client, history = self.expired(lambda c, m: c.invoke(m))
        dead = response("resp_9", [message("msg_9", "It is")], status="failed",
                        error={"code": "previous_response_not_found", "message": "gone"})
        events = [*stream_events(dead)[:-1], {"type": "response.failed", "response": dead}]
        server.answer_with = lambda body: sse(events)
        seen = []
        with pytest.raises(Exception, match="previous_response_not_found"):
            for chunk in client.stream(history):
                seen.append(chunk.text)
        assert "".join(seen) == "It is"
        assert len(server.requests) == 2

    def test_nothing_is_streamed_twice(self):
        server, client, history = self.expired(lambda c, m: c.invoke(m))
        chunks = list(client.stream(history))
        assert "".join(c.text for c in chunks) == "42"
        assert [c.response_metadata["id"] for c in chunks if "id" in c.response_metadata] == ["resp_2"]


class TestAgentLoop:
    """The repo's own stack around the client, over a checkpointer: what a turn
    writes is what the next one reads."""

    def build(self, server):
        ran = []

        @tool
        def lookup(symbol: str) -> str:
            """Look up a symbol."""
            ran.append(symbol)
            return f"{symbol} is 42"

        client = chained_client(server, metadata={"provider_route": "somewhere"})
        agent = create_agent(
            client,
            tools=[lookup],
            system_prompt="Follow the house rules.",
            middleware=[
                ModelResilienceMiddleware(primary_name="m", primary_client=client, max_retries=2, initial_delay=0),
                ReasoningCompatibilityMiddleware(),
            ],
            checkpointer=InMemorySaver(),
        )
        return agent, ran

    async def turn(self, agent, text):
        config = {"configurable": {"thread_id": "t"}}
        said = []
        async for chunk, _ in agent.astream({"messages": [HumanMessage(text)]}, config, stream_mode="messages"):
            if isinstance(chunk, AIMessage):
                said.append(chunk.text)
        return "".join(said), (await agent.aget_state(config)).values["messages"]

    @pytest.mark.asyncio
    async def test_turns_continue_and_one_expiry_costs_one_request(self):
        server = ResponsesServer(
            lookup_reply(1), [message("msg_1", "It is 42.")], lookup_reply(2), [message("msg_2", "Still 42.")]
        )
        agent, ran = self.build(server)
        said, _ = await self.turn(agent, "Look it up.")
        assert said == "It is 42."
        assert [r.get("previous_response_id") for r in server.requests] == [None, "resp_1"]

        server.expire()
        said, history = await self.turn(agent, "And now?")
        assert said == "Still 42."
        assert [r.get("previous_response_id") for r in server.requests[2:]] == ["resp_2", None, "resp_3"]
        assert ran == ["X", "X"]
        full = server.requests[3]["input"]
        assert kinds(full) == [
            "message", "message", "reasoning", "function_call", "function_call_output", "message", "message",
        ]
        assert raw_texts(full) == [[THOUGHT]]
        assert len([m for m in history if isinstance(m, AIMessage)]) == 4

    @pytest.mark.asyncio
    async def test_expiry_in_the_middle_of_a_tool_loop_runs_no_tool_again(self):
        server = ResponsesServer(lookup_reply(1), [message("msg_1", "It is 42.")])
        agent, ran = self.build(server)
        server.answer_with = lambda body: server.expire() if "previous_response_id" in body else None
        said, _ = await self.turn(agent, "Look it up.")
        assert said == "It is 42."
        assert ran == ["X"]
        assert len(server.requests) == 3


class TestOptIn:
    @pytest.fixture
    def build(self, monkeypatch):
        def run(parameters=None, **provider):
            config = LLM.get_model_config()
            info = {"sdk": "openai", "base_url": "https://responses.test/v1", "use_response_api": True, **provider}
            real = config.get_provider_info
            monkeypatch.setattr(config, "get_provider_info", lambda name: info if name == "somewhere" else real(name))
            return LLM.from_custom_config(
                {"name": "m", "model_id": "test-model", "provider": "somewhere", "parameters": parameters or {}},
                api_key="k",
            )

        return run

    def test_no_flag_no_change(self, build):
        assert type(build()) is ChatOpenAI

    def test_each_flag_alone(self, build):
        raw = build(raw_reasoning=True)
        assert isinstance(raw, ChatResponses) and (raw.raw_reasoning, raw.chain_responses) == (True, False)
        chained = build(use_previous_response_id=True)
        assert isinstance(chained, ChatResponses) and (chained.raw_reasoning, chained.chain_responses) == (False, True)
        assert chained.use_previous_response_id is False
        assert chained.store is None

    def test_a_models_own_parameter_gets_the_checked_continuation(self, build):
        client = build({"use_previous_response_id": True})
        assert isinstance(client, ChatResponses) and client.chain_responses

    @pytest.mark.parametrize("flag", [True, False, "false"])
    @pytest.mark.parametrize("provider", [{}, {"raw_reasoning": True}])
    def test_the_sdks_unchecked_continuation_is_never_on(self, build, flag, provider):
        """langchain-openai lifts the key out of ``model_kwargs`` into its own field."""
        client = build({"model_kwargs": {"use_previous_response_id": flag}}, **provider)
        assert client.use_previous_response_id is False
        assert getattr(client, "chain_responses", False) is (flag is True)

    @pytest.mark.parametrize("own", [{"use_previous_response_id": False}, {"model_kwargs": {"use_previous_response_id": False}}])
    def test_a_model_can_opt_out(self, build, own):
        assert type(build(own, use_previous_response_id=True)) is ChatOpenAI

    def test_only_true_opts_a_provider_in(self, build):
        assert type(build(use_previous_response_id="false")) is ChatOpenAI

    def test_reasoning_stays_with_the_endpoint_a_model_names(self, build):
        named = [{}, {"base_url": "https://b.test/v1"}, {"base_url": "https://c.test/v1"}, {"openai_api_base": "https://b.test/v1"}]
        clients = [build(parameters, raw_reasoning=True) for parameters in named]
        dialled = [str(client.root_client.base_url) for client in clients]
        assert len(set(dialled)) == 3
        # Same route exactly where it is the same endpoint, an ignored spelling included.
        routes = [client.metadata["provider_route"] for client in clients]
        assert [routes.index(r) for r in routes] == [dialled.index(d) for d in dialled]

    def test_raw_reasoning_needs_the_responses_api(self, build):
        assert type(build(raw_reasoning=True, use_response_api=False)) is ChatOpenAI

    @pytest.mark.parametrize("flags", [{"raw_reasoning": True}, {"use_previous_response_id": True}])
    @pytest.mark.parametrize("version", ["v0", "v1"])
    @pytest.mark.parametrize("nested", [False, True])
    def test_a_models_output_version_does_not_undo_a_flag(self, build, flags, version, nested):
        """Upstream takes either to Chat Completions, and neither keeps all a
        later request is built from. Named at both levels, it refuses to build."""
        own = {"output_version": version}
        client = build({"model_kwargs": own} if nested else own, **flags)
        assert client.output_version == "responses/v1"
        assert "input" in client._get_request_payload([ASK])

    def test_a_model_can_continue_where_its_provider_defaults_to_chat(self, build):
        own = {"use_previous_response_id": True, "model_kwargs": {"output_version": "v1", "top_logprobs": 2}}
        client = build(own, use_response_api=False)
        assert client.chain_responses and client.output_version == "responses/v1"
        assert client._get_request_payload([ASK])["top_logprobs"] == 2

    def test_openais_own_compaction_is_still_offered(self, build):
        client = build(use_previous_response_id=True, base_url="https://api.openai.com/v1")
        assert native_kind(client) == "openai"
        assert client._plan([ASK], {"extra_body": {"compaction": {"type": "summarize"}}})[1] is None

    def test_no_shipped_provider_opts_in(self):
        for name, info in LLM.get_model_config().flat_providers.items():
            assert not info.get("raw_reasoning") and not info.get("use_previous_response_id"), name
