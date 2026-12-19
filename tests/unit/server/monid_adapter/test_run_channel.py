"""``run_channel`` against a fake Monid: what each wire outcome settles to."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from src.server.monid_adapter import runner as runner_module
from src.server.monid_adapter.runner import Runner
from src.server.services.monid.channels import channel, parse_card

pytestmark = pytest.mark.asyncio

BEARER = "Bearer test-key"

CARD = parse_card(
    """---
channel: reddit.search
inputs:
  query: {type: string, required: true}
  timeframe: {type: string, enum: [day, week]}
fields: [id, title, score]
---
body
""",
    stem="reddit.search",
    wiring="""
provider: anyapi
endpoint: /reddit.search
max_cost_usd: 0.0008
fixed:
  body: {max_cost_usd: 0.0005}
records: data.posts
next: data.nextCursor
""",
)


def _run(status: str, **extra: Any) -> dict[str, Any]:
    return {
        "runId": "run1",
        "provider": "anyapi",
        "endpoint": "/reddit.search",
        "status": status,
        **extra,
    }


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.now += seconds


def _runner(
    handler: Callable[[httpx.Request], httpx.Response], **kw: Any
) -> tuple[Runner, list]:
    seen: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    clock = FakeClock()
    runner = Runner(
        client=httpx.AsyncClient(transport=httpx.MockTransport(record)),
        base_url="https://monid.test",
        clock=clock,
        sleep=clock.sleep,
        **{"find": {"reddit.search": CARD}.get, **kw},
    )
    return runner, seen


def _polling(
    final: dict[str, Any], polls_running: int = 1
) -> Callable[[httpx.Request], httpx.Response]:
    state = {"polls": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/v1/run":
            return httpx.Response(
                202, json=_run("RUNNING", price={"amount": {"value": 0.0003}})
            )
        if request.method == "GET" and request.url.path == "/v1/runs/run1":
            state["polls"] += 1
            if state["polls"] <= polls_running:
                return httpx.Response(200, json=_run("RUNNING"))
            return httpx.Response(200, json=final)
        raise AssertionError(f"unexpected {request.method} {request.url}")

    return handler


async def test_accepted_run_is_polled_to_records() -> None:
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        cost={"value": 0.00033, "currency": "USD"},
        completedAt="2026-12-17T03:51:00Z",
        resultCount=1,
        output={
            "data": {
                "posts": [
                    {"id": "a", "title": "NVDA", "author": "x", "authorId": "y"},
                    {"id": "b", "title": "Nvidia", "author": "z"},
                ],
                "nextCursor": "c2",
            }
        },
    )
    runner, seen = _runner(_polling(final))

    result = await runner.run(
        "reddit.search", {"query": "NVDA", "timeframe": "week"}, BEARER
    )

    # Exactly the card's fields: a missing one is null, an unlisted one
    # (the author's identity included) never leaves the adapter.
    assert result == {
        "channel": "reddit.search",
        "data": [
            {"id": "a", "title": "NVDA", "score": None},
            {"id": "b", "title": "Nvidia", "score": None},
        ],
        "count": 2,
        "as_of": "2026-12-17T03:51:00Z",
        "source": "anyapi /reddit.search",
        "next": "c2",
        "cost_micro_usd": 330,
    }
    submit = seen[0]
    assert submit.headers["authorization"] == BEARER
    assert "x-monid-tenant" not in submit.headers
    assert json.loads(submit.content) == {
        "provider": "anyapi",
        "endpoint": "/reddit.search",
        "input": {
            "body": {"query": "NVDA", "timeframe": "week", "max_cost_usd": 0.0005}
        },
        "maxCost": 0.0008,
    }
    assert all(r.headers["authorization"] == BEARER for r in seen)


@pytest.mark.parametrize(
    ("reported", "micro"),
    [
        ({"currency": "USD", "value": 8500, "unit": "MICRO_DOLLAR"}, 8500),
        ({"currency": "USD", "value": 1.2, "unit": "CENT"}, 12000),
        ({"currency": "USD", "value": 0.004, "unit": "DOLLAR"}, 4000),
    ],
)
async def test_cost_from_reported_billing(reported: dict, micro: int) -> None:
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        billing={"reportedCost": reported},
        output={"data": {"posts": []}},
    )
    runner, _ = _runner(_polling(final, polls_running=0))

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["cost_micro_usd"] == micro
    assert result["data"] == [] and result["count"] == 0 and result["next"] is None


async def test_provider_failure_inside_a_completed_run_is_free_error() -> None:
    # Monid answers with the provider's status and a body that is already the run.
    run = _run(
        "COMPLETED",
        providerResponse={
            "httpStatus": 502,
            "error": {
                "error": "source_unavailable: not serving",
                "code": "source_unavailable",
            },
        },
        cost={"value": 0, "currency": "USD"},
        output=None,
    )
    runner, seen = _runner(lambda r: httpx.Response(502, json=run))

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert len(seen) == 1
    assert result["error"] == "provider_error"
    assert result["retryable"] is True
    assert result["cost_micro_usd"] == 0
    assert result["data"] is None and result["count"] == 0 and result["next"] is None
    assert "source_unavailable" in result["detail"] and "Retry once" in result["detail"]


async def test_charged_failure_reports_its_cost() -> None:
    final = _run(
        "COMPLETED",
        providerResponse={
            "httpStatus": 422,
            "error": {"message": "interval must be an integer"},
        },
        cost={"value": 0.002, "currency": "USD"},
    )
    runner, _ = _runner(_polling(final))

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "provider_error"
    assert result["retryable"] is False
    assert result["cost_micro_usd"] == 2000
    assert "interval must be an integer" in result["detail"]
    assert "will fail again" in result["detail"]


async def test_a_source_over_the_channels_price_is_not_blamed_on_the_inputs() -> None:
    """The provider's own cap refusing means the source's price moved, which
    can pass; the inputs are fine."""
    final = _run(
        "COMPLETED",
        providerResponse={
            "httpStatus": 400,
            "error": {
                "code": "max_cost_exceeded",
                "message": "no source serves this request within $0.0005",
            },
        },
        cost={"value": 0, "currency": "USD"},
    )
    runner, _ = _runner(_polling(final))

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "provider_error" and result["retryable"] is False
    assert result["cost_micro_usd"] == 0
    assert "listed price right now" in result["detail"]
    assert (
        "Try again later" in result["detail"] and "fail again" not in result["detail"]
    )


async def test_price_above_cap() -> None:
    runner, _ = _runner(
        lambda r: httpx.Response(
            400, json={"errorCode": "MAX_COST_EXCEEDED", "message": "too dear"}
        )
    )

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "price_above_cap"
    assert result["cost_micro_usd"] == 0
    assert "0.0008" in result["detail"]


async def test_empty_wallet_is_unavailable(caplog: pytest.LogCaptureFixture) -> None:
    runner, _ = _runner(
        lambda r: httpx.Response(402, json={"message": "insufficient balance"})
    )

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "provider_unavailable"
    assert "unavailable right now" in result["detail"]
    assert result["cost_micro_usd"] == 0
    assert any(
        r.levelname == "ERROR" and "402" in r.getMessage() for r in caplog.records
    )


async def test_rate_limit_carries_retry_after() -> None:
    runner, _ = _runner(
        lambda r: httpx.Response(429, headers={"Retry-After": "7"}, json={})
    )

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "rate_limited"
    assert result["retryable"] is True and result["retry_after_s"] == 7
    assert "7 s" in result["detail"]


async def test_a_retired_endpoint_points_to_another_channel() -> None:
    runner, _ = _runner(
        lambda r: httpx.Response(
            410, json={"code": 410, "message": "Endpoint retired", "errorCode": "GONE"}
        )
    )

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "channel_retired" and result["cost_micro_usd"] == 0
    assert result["retryable"] is False
    assert "another channel" in result["detail"]


async def test_unknown_channel_never_calls_monid() -> None:
    runner, seen = _runner(lambda r: pytest.fail("Monid was called"))

    result = await runner.run("reddit.nope", {}, BEARER)

    assert result["error"] == "unknown_channel" and result["cost_micro_usd"] == 0
    assert not seen


@pytest.mark.parametrize(
    ("inputs", "needle"),
    [
        ({}, "needs query"),
        ({"query": "x", "sort": "top"}, "takes no input sort"),
        ({"query": "x", "timeframe": "year"}, "must be one of"),
    ],
)
async def test_card_error_never_calls_monid(inputs: dict, needle: str) -> None:
    runner, seen = _runner(lambda r: pytest.fail("Monid was called"))

    result = await runner.run("reddit.search", inputs, BEARER)

    assert result["error"] == "invalid_input" and result["cost_micro_usd"] == 0
    assert result["retryable"] is False
    assert needle in result["detail"]
    assert not seen


async def test_run_past_the_deadline_is_stopped_and_settled() -> None:
    stopped = {"done": False}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v1/run":
            return httpx.Response(202, json=_run("RUNNING"))
        if path == "/v1/runs/run1/stop":
            stopped["done"] = True
            return httpx.Response(200, json=_run("STOPPED"))
        if stopped["done"]:
            return httpx.Response(
                200, json=_run("STOPPED", cost={"value": 0.0001, "currency": "USD"})
            )
        return httpx.Response(200, json=_run("RUNNING"))

    runner, seen = _runner(handler, deadline_s=5.0)

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert stopped["done"]
    assert seen[-1].method == "GET"  # read once more after the stop
    assert result["error"] == "timed_out"
    assert result["cost_micro_usd"] == 100
    assert result["data"] is None
    # Stopped at a known cost: one retry pays once more at most.
    assert result["retryable"] is True
    assert "Retry once" in result["detail"]


async def test_no_bearer_is_unavailable_without_a_call() -> None:
    runner, seen = _runner(lambda r: pytest.fail("Monid was called"))

    result = await runner.run("reddit.search", {"query": "NVDA"}, None)

    assert result["error"] == "provider_unavailable"
    assert not seen


NESTED = parse_card(
    """---
channel: xiaohongshu.notes
inputs:
  keyword: {type: string, required: true}
fields: [id, title, comments]
---
body
""",
    stem="xiaohongshu.notes",
    wiring="""
provider: tikhub
endpoint: /search_notes
max_cost_usd: 0.025
places: {keyword: query}
records: data.items
total: data.total
from: {id: note.id, title: note.title, comments: note.comments}
drop: [comments.user]
""",
)


def _completed(output: Any) -> dict[str, Any]:
    return _run(
        "COMPLETED",
        billing={"reportedCost": {"value": 10000, "unit": "MICRO_DOLLAR"}},
        output=output,
    )


async def test_wrapped_records_are_flattened_and_nested_identity_dropped() -> None:
    final = _completed(
        {
            "data": {
                "total": 412,
                "items": [
                    {
                        "model_type": "note",
                        "note": {
                            "id": "n1",
                            "title": "SU7",
                            "user": {"nickname": "someone"},
                            "comments": [{"text": "nice", "user": {"id": "u"}}],
                        },
                    }
                ],
            }
        }
    )
    runner, seen = _runner(_polling(final), find={"xiaohongshu.notes": NESTED}.get)

    result = await runner.run("xiaohongshu.notes", {"keyword": "小米SU7"}, BEARER)

    assert result["data"] == [
        {"id": "n1", "title": "SU7", "comments": [{"text": "nice"}]}
    ]
    assert result["total"] == 412
    assert result["cost_micro_usd"] == 10000
    assert json.loads(seen[0].content)["input"] == {
        "queryParams": {"keyword": "小米SU7"}
    }


async def test_records_not_where_the_wiring_says_are_a_charged_schema_mismatch(
    caplog: pytest.LogCaptureFixture,
) -> None:
    final = _completed({"data": {"notes": []}})
    runner, _ = _runner(_polling(final), find={"xiaohongshu.notes": NESTED}.get)

    result = await runner.run("xiaohongshu.notes", {"keyword": "x"}, BEARER)

    assert result["error"] == "schema_mismatch"
    assert result["retryable"] is False
    assert result["cost_micro_usd"] == 10000
    assert "was charged" in result["detail"]
    assert any(r.levelname == "ERROR" for r in caplog.records)


def _wired(fields: str, wiring: str) -> Any:
    return parse_card(
        f"---\nchannel: a.b\nfields: {fields}\n---\n",
        stem="a.b",
        wiring=f"provider: p\nendpoint: /e\nmax_cost_usd: 0.01\n{wiring}",
    )


async def test_one_object_is_returned_as_a_list_of_one() -> None:
    card = _wired(
        "[pair, rate]", "records: data\nsingle: true\nfrom: {rate: funding.r8h}"
    )
    runner, _ = _runner(
        _polling(_completed({"data": {"pair": "BTC", "funding": {"r8h": 0.01}}})),
        find={"a.b": card}.get,
    )

    result = await runner.run("a.b", {}, BEARER)

    assert result["data"] == [{"pair": "BTC", "rate": 0.01}] and result["count"] == 1


async def test_one_object_without_single_is_a_schema_mismatch() -> None:
    card = _wired("[pair]", "records: data")
    runner, _ = _runner(
        _polling(_completed({"data": {"pair": "BTC"}})), find={"a.b": card}.get
    )

    assert (await runner.run("a.b", {}, BEARER))["error"] == "schema_mismatch"


async def test_lists_inside_each_item_are_joined_and_root_sources_shared() -> None:
    card = _wired(
        "[title, sent, day]",
        "records: pushes.*.articles\nfrom: {day: /date}",
    )
    output = {
        "date": "2026-12-16",
        "pushes": [
            {"articles": [{"title": "a", "sent": 1}, {"title": "b", "sent": 1}]},
            {"articles": [{"title": "c", "sent": 2}]},
            {"other": True},
        ],
    }
    runner, _ = _runner(_polling(_completed(output)), find={"a.b": card}.get)

    result = await runner.run("a.b", {}, BEARER)

    assert [r["title"] for r in result["data"]] == ["a", "b", "c"]
    assert {r["day"] for r in result["data"]} == {"2026-12-16"}


async def test_submit_that_never_left_is_free_and_retryable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    runner, _ = _runner(handler)

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "provider_unavailable"
    assert result["retryable"] is True
    assert "nothing was charged" in result["detail"]


async def test_submit_sent_but_unanswered_may_have_run_and_is_not_retried() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=request)

    runner, _ = _runner(handler)

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "provider_unavailable"
    assert result["retryable"] is False
    assert "may have run" in result["detail"]
    assert "nothing was charged" not in result["detail"]
    # Unknown, so the relay bills the card's cap.
    assert result["cost_micro_usd"] is None


async def test_run_that_will_not_stop_has_an_unknown_cost() -> None:
    reads_after_stop = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v1/run":
            return httpx.Response(202, json=_run("RUNNING"))
        if path == "/v1/runs/run1/stop":
            reads_after_stop["n"] = 0
            return httpx.Response(200, json=_run("RUNNING"))
        reads_after_stop["n"] += 1
        return httpx.Response(
            200, json=_run("RUNNING", cost={"value": 0.0001, "currency": "USD"})
        )

    runner, _ = _runner(handler, deadline_s=5.0)

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert reads_after_stop["n"] > 1  # read until the stop budget ran out
    assert result["error"] == "timed_out"
    assert result["cost_micro_usd"] is None
    # It may still finish and charge: a second call would pay for a second run.
    assert result["retryable"] is False
    assert "within 5 s" in result["detail"]
    assert "may still finish and be charged" in result["detail"]
    assert "Retry" not in result["detail"]


async def test_stopped_run_is_read_until_it_ends_for_its_final_cost() -> None:
    state = {"stopped": False, "reads": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v1/run":
            return httpx.Response(202, json=_run("RUNNING"))
        if path == "/v1/runs/run1/stop":
            state["stopped"] = True
            return httpx.Response(200, json={})
        if state["stopped"]:
            state["reads"] += 1
            if state["reads"] < 3:
                return httpx.Response(200, json=_run("RUNNING"))
            return httpx.Response(
                200, json=_run("STOPPED", cost={"value": 0.0004, "currency": "USD"})
            )
        return httpx.Response(200, json=_run("RUNNING"))

    runner, _ = _runner(handler, deadline_s=5.0)

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "timed_out"
    assert result["cost_micro_usd"] == 400


async def test_stopped_run_with_no_cost_read_is_not_retried() -> None:
    stopped = {"done": False}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v1/run":
            return httpx.Response(202, json=_run("RUNNING"))
        if path == "/v1/runs/run1/stop":
            stopped["done"] = True
        return httpx.Response(
            200, json=_run("STOPPED" if stopped["done"] else "RUNNING")
        )

    runner, _ = _runner(handler, deadline_s=5.0)

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "timed_out"
    assert result["cost_micro_usd"] is None
    assert result["retryable"] is False
    assert "was stopped" in result["detail"]
    assert "Retry" not in result["detail"]


@pytest.mark.parametrize(
    "billing",
    [
        {},  # Monid reports a cost on every finished run, 0 when free
        {"billing": {"reportedCost": {"value": 3, "unit": "SATOSHI"}}},
    ],
)
async def test_finished_run_with_no_cost_read_has_an_unknown_cost(
    billing: dict,
) -> None:
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        output={"data": {"posts": [{"id": "a", "title": "t", "score": 1}]}},
        **billing,
    )
    runner, _ = _runner(_polling(final))

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["count"] == 1
    assert result["cost_micro_usd"] is None


def _max_cost_exceeded(request: httpx.Request) -> httpx.Response:
    return httpx.Response(
        400, json={"errorCode": "MAX_COST_EXCEEDED", "message": "too dear"}
    )


@pytest.mark.parametrize(
    ("header", "max_cost"),
    [(300, 0.0003), (5000, 0.0008), (None, 0.0008), (0, 0.0008), (-5, 0.0008)],
)
async def test_relay_max_cost_can_only_lower_the_submit_cap(
    header: int | None, max_cost: float
) -> None:
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        cost={"value": 0.0001, "currency": "USD"},
        output={"data": {"posts": []}},
    )
    runner, seen = _runner(_polling(final, polls_running=0))

    await runner.run("reddit.search", {"query": "NVDA"}, BEARER, header)

    assert json.loads(seen[0].content)["maxCost"] == max_cost


async def test_cap_lowered_by_the_relay_that_monid_refuses_is_a_balance_error() -> None:
    runner, _ = _runner(_max_cost_exceeded)

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER, 300)

    assert result["error"] == "cost_exceeds_balance"
    assert result["retryable"] is False
    assert result["cost_micro_usd"] == 0
    assert "nothing was charged" in result["detail"]
    assert "tell the user" in result["detail"]


@pytest.mark.parametrize("header", [None, 800, 5000, 0])
async def test_card_cap_refusal_stays_price_above_cap(header: int | None) -> None:
    runner, _ = _runner(_max_cost_exceeded)

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER, header)

    assert result["error"] == "price_above_cap"
    assert result["cost_micro_usd"] == 0


@pytest.mark.parametrize("body", ["not json", "[]", '{"status": "x"}'])
async def test_2xx_submit_without_a_readable_run_has_an_unknown_cost(
    body: str,
) -> None:
    runner, seen = _runner(lambda r: httpx.Response(202, content=body))

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "provider_unavailable"
    assert result["retryable"] is False
    assert result["cost_micro_usd"] is None
    assert "may have run" in result["detail"]
    assert len(seen) == 1


async def test_a_monid_error_without_a_run_stays_free() -> None:
    # Monid's own error body: errorCode, and code equal to the HTTP status.
    runner, _ = _runner(
        lambda r: httpx.Response(
            500, json={"code": 500, "errorCode": "INTERNAL", "message": "try later"}
        )
    )

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "provider_unavailable"
    assert result["retryable"] is True
    assert result["cost_micro_usd"] == 0


@pytest.mark.parametrize(
    ("status", "body"),
    [
        (502, "<html><body>Bad Gateway</body></html>"),
        (504, "<html><body>Gateway Timeout</body></html>"),
        # A gateway's code whatever the body says.
        (502, '{"message": "upstream"}'),
        (500, "boom"),
        (503, '{"detail": "not monid"}'),
        # A gateway's JSON is no proof that Monid refused before running.
        (503, '{"message": "Service Unavailable"}'),
        (500, '{"code": 503, "errorCode": "X", "message": "status mismatch"}'),
    ],
)
async def test_a_5xx_monid_did_not_write_may_have_run(status: int, body: str) -> None:
    runner, seen = _runner(lambda r: httpx.Response(status, content=body))

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "provider_unavailable"
    assert result["retryable"] is False
    # Unknown, so the relay bills the card's cap.
    assert result["cost_micro_usd"] is None
    assert "may have run" in result["detail"]
    assert len(seen) == 1


async def test_failure_after_the_submit_is_unknown_and_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        cost={"value": 0.0001, "currency": "USD"},
        output={"data": {"posts": []}},
    )
    runner, _ = _runner(_polling(final))

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("projection bug")

    runner.find = {"reddit.search": CARD}.get
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("src.server.monid_adapter.runner._settle", broken)
        result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "provider_unavailable"
    assert result["retryable"] is False
    assert result["cost_micro_usd"] is None
    assert "projection bug" in caplog.text
    assert "Traceback" in caplog.text


async def test_input_errors_before_the_submit_stay_free_and_never_unknown() -> None:
    runner, seen = _runner(lambda r: pytest.fail("Monid was called"))

    result = await runner.run("reddit.search", {"query": None}, BEARER)

    assert result["error"] == "invalid_input" and result["cost_micro_usd"] == 0
    assert "needs query" in result["detail"]
    assert not seen


@pytest.mark.parametrize(
    "cost",
    [
        {"value": -0.0002, "currency": "USD"},
        {"value": 0.0002, "currency": "EUR"},
    ],
)
async def test_cost_that_is_no_real_dollar_charge_is_unknown(
    cost: dict, caplog: pytest.LogCaptureFixture
) -> None:
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        cost=cost,
        output={"data": {"posts": []}},
    )
    runner, _ = _runner(_polling(final, polls_running=0))

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["cost_micro_usd"] is None
    assert "reports cost" in caplog.text


async def test_lowercase_usd_currency_is_read() -> None:
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        cost={"value": 0.0002, "currency": "usd"},
        output={"data": {"posts": []}},
    )
    runner, _ = _runner(_polling(final, polls_running=0))

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["cost_micro_usd"] == 200


@pytest.mark.parametrize(
    "reported",
    [
        # Another currency in the fallback, as in ``cost``.
        {"value": 1, "unit": "CENT", "currency": "EUR"},
        {"value": 1, "unit": "CENT", "currency": 5},
        # An unhashable unit, and values too large to scale.
        {"value": 3, "unit": []},
        {"value": 1e308, "unit": "DOLLAR"},
        {"value": 10**400, "unit": "DOLLAR"},
    ],
)
async def test_unreadable_reported_cost_is_unknown_and_keeps_the_records(
    reported: dict,
) -> None:
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        billing={"reportedCost": reported},
        output={"data": {"posts": [{"id": "a", "title": "t", "score": 1}]}},
    )
    runner, _ = _runner(_polling(final, polls_running=0))

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert "error" not in result
    assert result["count"] == 1
    assert result["cost_micro_usd"] is None


async def test_negative_reported_billing_cost_is_unknown() -> None:
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        billing={"reportedCost": {"value": -5, "unit": "CENT"}},
        output={"data": {"posts": []}},
    )
    runner, _ = _runner(_polling(final, polls_running=0))

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["cost_micro_usd"] is None


@pytest.mark.parametrize("value", [float("inf"), float("-inf"), float("nan")])
async def test_non_finite_cost_is_unknown(value: float) -> None:
    from src.server.monid_adapter.runner import cost_micro_usd

    assert cost_micro_usd({"cost": {"value": value, "currency": "USD"}}) is None
    reported = {"billing": {"reportedCost": {"value": value, "unit": "DOLLAR"}}}
    assert cost_micro_usd(reported) is None


async def test_a_stopping_run_is_read_until_it_ends_for_its_final_cost() -> None:
    # STOPPING is in progress: it ends COMPLETED or STOPPED, and may charge.
    state = {"stopped": False, "reads": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v1/run":
            return httpx.Response(202, json=_run("RUNNING"))
        if path == "/v1/runs/run1/stop":
            state["stopped"] = True
            return httpx.Response(202, json={"runId": "run1", "status": "STOPPING"})
        if state["stopped"]:
            state["reads"] += 1
            if state["reads"] < 3:
                return httpx.Response(200, json=_run("STOPPING"))
            return httpx.Response(
                200, json=_run("STOPPED", cost={"value": 0.0002, "currency": "USD"})
            )
        return httpx.Response(200, json=_run("RUNNING"))

    runner, _ = _runner(handler, deadline_s=5.0)

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert state["reads"] == 3
    assert result["error"] == "timed_out"
    assert result["cost_micro_usd"] == 200
    assert result["retryable"] is True


async def test_a_run_still_stopping_when_the_budget_runs_out_has_an_unknown_cost() -> (
    None
):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/run":
            return httpx.Response(202, json=_run("RUNNING"))
        return httpx.Response(
            200, json=_run("STOPPING", cost={"value": 0.0001, "currency": "USD"})
        )

    runner, _ = _runner(handler, deadline_s=5.0)

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert result["error"] == "timed_out"
    assert result["cost_micro_usd"] is None
    assert result["retryable"] is False
    assert "may still finish and be charged" in result["detail"]


class _Trickle(httpx.AsyncByteStream):
    """A reply body that keeps arriving: each read is quick, the whole is not."""

    async def __aiter__(self):
        for _ in range(200):
            await asyncio.sleep(0.01)
            yield b" "


@pytest.fixture
def short_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runner_module, "REQUEST_TIMEOUT_S", 0.05)
    monkeypatch.setattr(runner_module, "_MIN_REQUEST_S", 0.05)


@pytest.mark.usefixtures("short_requests")
async def test_a_read_that_trickles_is_cut_at_its_wall_clock_limit() -> None:
    stopped = {"done": False}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v1/run":
            return httpx.Response(202, json=_run("RUNNING"))
        if path == "/v1/runs/run1/stop":
            stopped["done"] = True
            return httpx.Response(202, json={})
        if stopped["done"]:
            return httpx.Response(
                200, json=_run("STOPPED", cost={"value": 0.0001, "currency": "USD"})
            )
        return httpx.Response(200, stream=_Trickle())

    runner, _ = _runner(handler, deadline_s=5.0)

    started = time.monotonic()
    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    # Each trickling read is dropped at its limit, so the deadline still
    # stops the run and settles it at its cost.
    assert time.monotonic() - started < 1.5
    assert stopped["done"]
    assert result["error"] == "timed_out"
    assert result["cost_micro_usd"] == 100


@pytest.mark.usefixtures("short_requests")
async def test_a_submit_that_trickles_settles_as_unanswered() -> None:
    runner, _ = _runner(lambda request: httpx.Response(202, stream=_Trickle()))

    started = time.monotonic()
    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert time.monotonic() - started < 1.5
    assert result["error"] == "provider_unavailable"
    assert result["cost_micro_usd"] is None
    assert result["retryable"] is False


async def test_anyapi_not_found_is_no_records() -> None:
    # AnyAPI's answer for an unknown target or the page past a list's last.
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        cost={"value": 0, "currency": "USD"},
        output={"found": False, "data": None, "reason": "not_found"},
    )
    runner, _ = _runner(_polling(final, polls_running=0))

    result = await runner.run("reddit.search", {"query": "NVDA"}, BEARER)

    assert "error" not in result
    assert result["data"] == [] and result["count"] == 0
    assert result["next"] is None
    assert result["cost_micro_usd"] == 0


async def test_googleplay_search_with_no_match_is_no_records() -> None:
    # The shipped wiring against the reply Monid gave for a nonsense query.
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        cost={"value": 0, "currency": "USD"},
        output={
            "organic_results": [],
            "search_parameters": {"hl": "en", "gl": "us", "q": "zzqxv"},
            "litescrape_pagination": {"current": {"endpoint": "/google-play/apps"}},
        },
    )
    runner, _ = _runner(_polling(final, polls_running=0), find=channel)

    result = await runner.run("googleplay.search", {"q": "zzqxv"}, BEARER)

    assert "error" not in result
    assert result["data"] == [] and result["next"] is None
