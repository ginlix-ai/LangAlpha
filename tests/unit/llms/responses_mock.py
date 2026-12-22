"""A Responses API endpoint in memory, behind the OpenAI SDK's own transport.

It stands at the HTTP boundary, so the SDK's parsing and errors and
langchain-openai's request building and stream conversion are the installed
ones. ``ResponsesServer`` keeps the conversation each response it completes
ends, continues a ``previous_response_id`` from it, and refuses one it does not
hold.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import httpx2

BASE_URL = "https://responses.test/v1"


def reasoning(item_id: str, *texts: str, **extra: Any) -> dict:
    return {
        "type": "reasoning",
        "id": item_id,
        "summary": [],
        "content": [{"type": "reasoning_text", "text": t} for t in texts],
        "status": "completed",
        **extra,
    }


def message(item_id: str, text: str) -> dict:
    return {
        "type": "message",
        "id": item_id,
        "role": "assistant",
        "status": "completed",
        "content": [{"type": "output_text", "text": text, "annotations": []}],
    }


def call(item_id: str, call_id: str, name: str, **args: Any) -> dict:
    return {
        "type": "function_call",
        "id": item_id,
        "call_id": call_id,
        "name": name,
        "arguments": json.dumps(args),
        "status": "completed",
    }


def _pieces(text: str, size: int = 7) -> list[str]:
    return [text[i : i + size] for i in range(0, len(text), size)]


def response(response_id: str, output: list[dict], *, model="test-model", status="completed", error=None) -> dict:
    return {
        "id": response_id,
        "object": "response",
        "created_at": 1,
        "model": model,
        "status": status,
        "error": error,
        "output": output,
        "parallel_tool_calls": True,
        "tool_choice": "auto",
        "tools": [],
        "usage": {
            "input_tokens": 10,
            "input_tokens_details": {"cached_tokens": 0},
            "output_tokens": 5,
            "output_tokens_details": {"reasoning_tokens": 3},
            "total_tokens": 15,
        },
    }


def item_events(index: int, item: dict, *, deltas: bool = True) -> list[dict]:
    """The events one output item streams as. Without ``deltas`` its text and
    arguments come only in the events that close it."""
    opening = {**item, "status": "in_progress"}
    inner: list[dict] = []
    if item["type"] == "reasoning":
        opening |= {"summary": [], "content": []}
        opening.pop("encrypted_content", None)
        for part, block in enumerate(item["summary"]):
            at = {"item_id": item["id"], "output_index": index, "summary_index": part}
            inner += [
                {"type": "response.reasoning_summary_text.delta", "delta": d, **at}
                for d in _pieces(block["text"])
            ]
            inner.append({"type": "response.reasoning_summary_text.done", "text": block["text"], **at})
        for part, block in enumerate(item["content"] or []):
            at = {"item_id": item["id"], "output_index": index, "content_index": part}
            if deltas:
                inner += [
                    {"type": "response.reasoning_text.delta", "delta": d, **at}
                    for d in _pieces(block["text"])
                ]
                inner.append({"type": "response.reasoning_text.done", "text": block["text"], **at})
    elif item["type"] == "message":
        opening["content"] = []
        for part, block in enumerate(item["content"]):
            at = {"item_id": item["id"], "output_index": index, "content_index": part}
            inner += [
                {"type": "response.output_text.delta", "delta": d, "logprobs": [], **at}
                for d in _pieces(block["text"])
            ]
            inner.append({"type": "response.output_text.done", "text": block["text"], "logprobs": [], **at})
    elif item["type"] == "function_call":
        opening["arguments"] = ""
        at = {"item_id": item["id"], "output_index": index}
        inner += [
            {"type": "response.function_call_arguments.delta", "delta": d, **at}
            for d in _pieces(item["arguments"])
        ]
        inner.append(
            {"type": "response.function_call_arguments.done", "arguments": item["arguments"],
             "name": item["name"], **at}
        )
    return [
        {"type": "response.output_item.added", "output_index": index, "item": opening},
        *inner,
        {"type": "response.output_item.done", "output_index": index, "item": item},
    ]


def stream_events(body: dict, *, deltas: bool = True) -> list[dict]:
    started = {**body, "status": "in_progress", "output": [], "usage": None}
    events = [{"type": "response.created", "response": started}]
    for index, item in enumerate(body["output"]):
        events += item_events(index, item, deltas=deltas)
    return [*events, {"type": "response.completed", "response": body}]


def sse(events: list[dict]) -> httpx2.Response:
    lines = [
        f"event: {event['type']}\ndata: {json.dumps({'sequence_number': n, **event})}\n\n"
        for n, event in enumerate(events)
    ]
    return httpx2.Response(
        200, headers={"content-type": "text/event-stream"}, content="".join(lines).encode()
    )


def refusal(status: int, code: str | None, message_: str, param: str | None = None) -> httpx2.Response:
    return httpx2.Response(
        status,
        json={"error": {"code": code, "message": message_, "param": param, "type": "invalid_request_error"}},
    )


class ResponsesServer:
    """Answers each request with the next scripted output, keeping it by id.

    ``refuse`` answers for an unknown parent; ``answer_with`` replaces the
    reply to a request altogether, given its parsed body, when it returns one.
    """

    def __init__(self, *outputs: list[dict], refuse: Callable[[str], httpx2.Response] | None = None) -> None:
        self._outputs = list(outputs)
        self.requests: list[dict] = []
        self.kept: dict[str, list[dict]] = {}
        #: The conversation behind each answer, however much of it was sent.
        self.read: list[list[dict]] = []
        self.refuse = refuse or (
            lambda parent: refusal(
                400, "InvalidParameter.PreviousResponseNotFound", f"Previous response {parent} not found"
            )
        )
        self.answer_with: Callable[[dict], httpx2.Response | None] | None = None
        self.deltas = True
        self._answered = 0

    def expire(self) -> None:
        self.kept.clear()

    def handle(self, request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.content)
        self.requests.append(body)
        if self.answer_with is not None and (answer := self.answer_with(body)) is not None:
            return answer
        parent = body.get("previous_response_id")
        if parent is not None and parent not in self.kept:
            return self.refuse(parent)
        self._answered += 1
        reply = response(f"resp_{self._answered}", self._outputs.pop(0), model=body["model"])
        self.read.append([*self.kept.get(parent, []), *body["input"]])
        if body.get("store") is not False:
            self.kept[reply["id"]] = [*self.read[-1], *reply["output"]]
        if body.get("stream"):
            return sse(stream_events(reply, deltas=self.deltas))
        return httpx2.Response(200, json=reply)

    def client(self, cls: type, **kwargs: Any) -> Any:
        async def handle_async(request: httpx2.Request) -> httpx2.Response:
            return self.handle(request)

        return cls(
            **{
                "model": "test-model",
                "api_key": "test",
                "base_url": BASE_URL,
                "output_version": "responses/v1",
                "max_retries": 0,
                "http_client": httpx2.Client(transport=httpx2.MockTransport(self.handle)),
                "http_async_client": httpx2.AsyncClient(transport=httpx2.MockTransport(handle_async)),
                **kwargs,
            }
        )
