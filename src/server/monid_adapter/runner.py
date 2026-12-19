"""One channel run against Monid's REST API, from card to settled result.

Every outcome is one dict: on success ``data``, a list of records, each a
dict holding exactly the card's ``fields``; on failure an ``error`` code, a
``detail`` for the model and ``retryable``; ``cost_micro_usd`` on both, which
is what the relay bills. A failure Monid charged for still reports its
charge. ``cost_micro_usd`` is null when what Monid charged is unknown (a
submit whose answer was lost, unreadable or a 5xx Monid did not write, a
failure after the submit, a run that would not stop, a cost that is
negative, not finite or in no unit or currency we read), and the relay then
bills the card's price cap: Monid reports a cost on every run that
finished, 0 when it charged nothing.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

import httpx

from src.server.services.monid.channels import CardError, Channel, channel

logger = logging.getLogger(__name__)

#: The longest one call waits for its run, the submit included. A run still
#: going then is stopped and settled at whatever it cost.
DEADLINE_S = 60.0
#: How long, past the deadline, the stop and the reads after it may take to
#: see the run end with its final cost. A request is never given under a
#: second, so a call ends by about ``DEADLINE_S`` + ``STOP_BUDGET_S`` + 2 s.
#: The relay's limit for the call (``timeout_seconds`` in
#: ``plugins/alternative_data/plugin.json``, 110 s) covers that plus its own checks
#: before the send, the balance read's retries included; its wait for a free
#: slot has its own allowance on top.
STOP_BUDGET_S = 20.0
#: Each request's wall-clock limit, the body included: httpx's own timeout
#: is per read, so a reply that trickles in would outlast it.
REQUEST_TIMEOUT_S = 20.0
_MIN_REQUEST_S = 1.0
_FIRST_POLL_S = 0.7
_MAX_POLL_S = 2.0

#: Monid's in-progress statuses. STOPPING ends COMPLETED or STOPPED, and may
#: still charge.
_PENDING = frozenset({"READY", "RUNNING", "STOPPING"})
_UNIT_MICRO_USD = {"MICRO_DOLLAR": 1, "CENT": 10_000, "DOLLAR": 1_000_000}
_DETAIL_CHARS = 300


@dataclass
class Runner:
    """Runs channels with one shared HTTP client. ``clock`` and ``sleep`` are
    seams for tests."""

    client: httpx.AsyncClient
    base_url: str = "https://api.monid.ai"
    deadline_s: float = DEADLINE_S
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], Awaitable[None]] = field(default=asyncio.sleep)
    find: Callable[[str], Channel | None] = channel

    async def run(
        self,
        channel_id: str,
        inputs: Any,
        bearer: str | None,
        max_cost_micro_usd: int | None = None,
    ) -> dict[str, Any]:
        card = self.find(channel_id)
        if card is None:
            return _failure(
                channel_id,
                "unknown_channel",
                f"No channel {channel_id!r}. Find channel ids by searching the alt-data "
                "skill's channel cards.",
            )
        if not isinstance(inputs, Mapping):
            return _failure(card.id, "invalid_input", "inputs must be an object.")
        try:
            monid_input = card.monid_input(inputs)
        except CardError as e:
            return _failure(card.id, "invalid_input", f"{e}. Check the channel's card.")
        if not bearer:
            logger.error(
                "[monid-adapter] call without a bearer; the relay sends the Monid key"
            )
            return _unavailable(card.id)

        # The relay's figure can only lower the card's cap.
        cap_micro = card.max_cost_micro_usd
        lowered = max_cost_micro_usd is not None and 1 <= max_cost_micro_usd < cap_micro
        if lowered:
            cap_micro = max_cost_micro_usd
        started = self.clock()
        deadline = started + self.deadline_s
        headers = {"Authorization": bearer}
        try:
            # Never retried: a run Monid accepted but whose reply was lost
            # would run, and charge, twice.
            async with asyncio.timeout(REQUEST_TIMEOUT_S):
                response = await self.client.post(
                    f"{self.base_url}/v1/run",
                    json={
                        "provider": card.provider,
                        "endpoint": card.endpoint,
                        "input": monid_input,
                        "maxCost": cap_micro / 1_000_000,
                    },
                    headers=headers,
                    timeout=REQUEST_TIMEOUT_S,
                )
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as e:
            logger.warning("[monid-adapter] %s: submit not sent: %r", card.id, e)
            return _failure(
                card.id,
                "provider_unavailable",
                "Could not reach the data provider; nothing was charged. Retry once.",
                retryable=True,
            )
        except (httpx.HTTPError, TimeoutError) as e:
            # The request may have reached Monid and started a run whose
            # answer was lost: a retry could run, and charge, twice.
            logger.error(
                "[monid-adapter] %s: submit sent but unanswered: %r", card.id, e
            )
            return _failure(
                card.id,
                "provider_unavailable",
                "The data provider did not answer; the call may have run and been "
                "charged. Do not repeat it this turn; tell the user if the data is "
                "needed.",
                None,
            )

        # The submit went out: whatever fails from here may follow a run
        # Monid started, so it settles at the cap, never as free.
        try:
            body = _json(response)
            if not _is_run(body):
                if response.is_success:
                    logger.error(
                        "[monid-adapter] %s: submit answered %d with no readable run",
                        card.id,
                        response.status_code,
                    )
                    return _unknown(card.id)
                return self._refused(card, response, body, lowered_cap=lowered)

            run: dict[str, Any] = body
            timed_out = False
            delay = _FIRST_POLL_S
            while run.get("status") in _PENDING:
                remaining = deadline - self.clock()
                if remaining <= 0:
                    run = await self._stop(run, headers)
                    timed_out = (
                        run.get("status") in _PENDING or run.get("status") == "STOPPED"
                    )
                    break
                await self.sleep(min(delay, remaining))
                delay = min(delay * 1.5, _MAX_POLL_S)
                polled = await self._read(run["runId"], headers, deadline)
                if polled is not None:
                    run = polled

            result = _settle(card, run, timed_out=timed_out, deadline_s=self.deadline_s)
            logger.info(
                "[monid-adapter] %s run=%s status=%s cost_micro_usd=%s %.1fs%s",
                card.id,
                run.get("runId"),
                run.get("status"),
                result["cost_micro_usd"],
                self.clock() - started,
                f" error={result['error']}" if "error" in result else "",
            )
            return result
        except Exception:
            logger.exception(
                "[monid-adapter] %s: failure after the submit was sent", card.id
            )
            return _unknown(card.id)

    async def _read(
        self, run_id: str, headers: Mapping[str, str], deadline: float | None
    ) -> dict[str, Any] | None:
        """The run as Monid reports it now, or None when this read failed (a
        read is safe to repeat, so the caller just reads again)."""
        timeout = REQUEST_TIMEOUT_S
        if deadline is not None:
            timeout = max(
                _MIN_REQUEST_S, min(REQUEST_TIMEOUT_S, deadline - self.clock())
            )
        try:
            async with asyncio.timeout(timeout):
                response = await self.client.get(
                    f"{self.base_url}/v1/runs/{run_id}",
                    headers=headers,
                    timeout=timeout,
                )
        except (httpx.HTTPError, TimeoutError) as e:
            logger.info("[monid-adapter] read of run %s failed: %r", run_id, e)
            return None
        body = _json(response)
        return body if _is_run(body) else None

    async def _stop(
        self, run: dict[str, Any], headers: Mapping[str, str]
    ) -> dict[str, Any]:
        """Stop the run and read it until it ends, for the cost Monid settled
        it at. A run still going once ``STOP_BUDGET_S`` is spent is returned
        as it is, and its cost is unknown: Monid may yet charge it."""
        run_id = run["runId"]
        until = self.clock() + STOP_BUDGET_S
        timeout = max(_MIN_REQUEST_S, min(REQUEST_TIMEOUT_S, until - self.clock()))
        try:
            async with asyncio.timeout(timeout):
                await self.client.post(
                    f"{self.base_url}/v1/runs/{run_id}/stop",
                    headers=headers,
                    timeout=timeout,
                )
        except (httpx.HTTPError, TimeoutError) as e:
            logger.warning("[monid-adapter] stop of run %s failed: %r", run_id, e)
        while True:
            polled = await self._read(run_id, headers, until)
            if polled is not None:
                run = polled
            remaining = until - self.clock()
            if run.get("status") not in _PENDING or remaining <= 0:
                return run
            await self.sleep(min(_MAX_POLL_S, remaining))

    def _refused(
        self,
        card: Channel,
        response: httpx.Response,
        body: Any,
        *,
        lowered_cap: bool = False,
    ) -> dict[str, Any]:
        """A submit answered without a run. Nothing ran or was charged,
        unless the answer is a 5xx Monid did not write (``_monid_error``)."""
        status = response.status_code
        body = body if isinstance(body, dict) else {}
        code = body.get("errorCode")
        message = _text(body.get("message") or body.get("error"))
        if code == "MAX_COST_EXCEEDED" and lowered_cap:
            return _failure(
                card.id,
                "cost_exceeds_balance",
                "This run costs more than the user's remaining credits allow, so it "
                "did not run and nothing was charged. Ask for fewer results, or tell "
                "the user they are low on credits.",
            )
        if code == "MAX_COST_EXCEEDED":
            return _failure(
                card.id,
                "price_above_cap",
                f"The provider priced this run above the channel's cap of "
                f"${card.max_cost_usd:g}, so it did not run and nothing was charged. "
                "Ask for fewer results, or try again later.",
            )
        if status == 402:
            logger.error(
                "[monid-adapter] Monid wallet is out of funds (402): %s", message
            )
            return _unavailable(card.id)
        if status in (401, 403):
            logger.error(
                "[monid-adapter] Monid refused the key (%d): %s", status, message
            )
            return _unavailable(card.id)
        if status == 429:
            after = response.headers.get("retry-after")
            wait = (
                f" after {after} s"
                if after and after.strip().isdigit()
                else " in a minute"
            )
            return _failure(
                card.id,
                "rate_limited",
                f"The data provider is rate limiting; nothing was charged. Retry{wait}.",
                retryable=True,
                retry_after_s=int(after.strip())
                if after and after.strip().isdigit()
                else 60,
            )
        if status in (400, 404, 422):
            return _failure(
                card.id,
                "invalid_input",
                f"The data provider refused the request ({status}"
                f"{', ' + str(code) if code else ''}): {message or 'no reason given'}. "
                "Check the inputs against the channel's card; nothing was charged.",
            )
        if status == 410:
            logger.error(
                "[monid-adapter] %s: Monid retired %s %s",
                card.id,
                card.provider,
                card.endpoint,
            )
            return _failure(
                card.id,
                "channel_retired",
                "The data provider no longer serves this channel; nothing was "
                "charged. Use another channel for this.",
            )
        if status >= 500 and (status in (502, 504) or not _monid_error(body, status)):
            # A gateway's answer, or one Monid did not write: the submit may
            # have reached Monid and started a run behind it.
            logger.error(
                "[monid-adapter] %s: submit answered %d with no run and no Monid error",
                card.id,
                status,
            )
            return _unknown(card.id)
        logger.warning(
            "[monid-adapter] %s: submit answered %d without a run", card.id, status
        )
        return _failure(
            card.id,
            "provider_unavailable",
            f"The data provider failed ({status}); nothing was charged. Retry once "
            "in a little while.",
            retryable=True,
        )


def _settle(
    card: Channel, run: Mapping[str, Any], *, timed_out: bool, deadline_s: float
) -> dict[str, Any]:
    status = run.get("status")
    # A run still going has no final cost yet, whatever it shows.
    cost = None if status in _PENDING else cost_micro_usd(run)
    provider = (
        run.get("providerResponse")
        if isinstance(run.get("providerResponse"), dict)
        else {}
    )
    http_status = provider.get("httpStatus")
    provider_ok = not isinstance(http_status, int) or 200 <= http_status < 300
    charged = (
        "the call may have been charged"
        if cost is None
        else "the call was charged"
        if cost
        else "nothing was charged"
    )
    if status == "COMPLETED" and provider_ok:
        output = run.get("output")
        data = _records(card, output)
        if data is None and _not_found(output):
            # AnyAPI's answer for a target that does not exist and for the
            # page past a list's last: no records, not a changed reply.
            data = []
        if data is None:
            found, value = _find(output, card.records)
            logger.error(
                "[monid-adapter] %s run=%s: records at %r are %s, not a list of "
                "objects; the card's wiring no longer matches the provider",
                card.id,
                run.get("runId"),
                card.records,
                _shape(value) if found else "missing",
            )
            return _failure(
                card.id,
                "schema_mismatch",
                f"The provider's reply did not have the shape this channel expects; "
                f"{charged}. Use another channel for this.",
                cost,
            )
        cursor = _dig(output, card.next) if card.next else None
        total = _dig(output, card.total) if card.total else None
        result = {
            "channel": card.id,
            "data": data,
            "count": len(data),
            "as_of": run.get("completedAt"),
            "source": f"{card.provider} {card.endpoint}",
            "next": cursor if cursor not in ("", None) else None,
            "cost_micro_usd": cost,
        }
        if isinstance(total, (int, float)) and not isinstance(total, bool):
            result["total"] = total
        return result
    # The charge reaches the user in credits on the command's output; a dollar
    # figure here would be the provider's price, not theirs.
    if status in _PENDING:
        # Still going once the stop budget ran out: Monid may finish the run
        # and charge it, so a second call would pay for a second run.
        return _failure(
            card.id,
            "timed_out",
            f"The run did not finish within {deadline_s:g} s and had not stopped when "
            "asked to; it may still finish and be charged. Calling again would pay for "
            "a second run: carry on without this data, and tell the user this source "
            "timed out.",
            cost,
        )
    if timed_out or status in ("STOPPED", "TIMED_OUT"):
        # A known cost settles this run, so one retry pays once more at most.
        retry = (
            "Retry once, or narrow the request."
            if cost is not None
            else "Narrow the request before calling again."
        )
        return _failure(
            card.id,
            "timed_out",
            f"The run did not finish within {deadline_s:g} s and was stopped; {charged}. "
            f"{retry}",
            cost,
            retryable=cost is not None,
        )
    code, message = _provider_error(run, provider)
    reason = ": ".join(s for s in (code, message) if s) or "no reason given"
    if status == "COMPLETED" and code == "max_cost_exceeded":
        # The provider's own price cap (the wiring's fixed body): no source
        # serves the request at the channel's price now, which can pass.
        retryable = False
        detail = (
            f"No source serves this channel at its listed price right now ({reason}); "
            f"{charged}. Try again later, or use another channel."
        )
    elif status == "COMPLETED":
        # The provider answered with an error status.
        retryable = http_status >= 500 or http_status == 429
        retry = (
            "Retry once; if it fails again, try other inputs or another channel."
            if retryable
            else "Check the inputs against the channel's card; the same inputs will fail again."
        )
        detail = f"The provider failed ({http_status}, {reason}); {charged}. {retry}"
    elif status == "BLOCKED":
        retryable = False
        detail = f"The provider blocked this request ({reason}); {charged}. Try other inputs or another channel."
    else:
        retryable = True
        detail = f"The run ended {status} ({reason}); {charged}. Retry once; if it fails again, try another channel."
    return _failure(card.id, "provider_error", detail, cost, retryable=retryable)


def cost_micro_usd(run: Mapping[str, Any]) -> int | None:
    """What Monid charged for the run, in integer micro-dollars, or None when
    the run reports no cost this reads. Most providers report ``cost`` in
    USD; some report ``billing.reportedCost`` with a unit instead."""
    cost = run.get("cost")
    if isinstance(cost, dict) and _is_number(cost.get("value")):
        return _micro(cost["value"], cost.get("currency", "USD"), 1_000_000, run)
    billing = run.get("billing")
    reported = billing.get("reportedCost") if isinstance(billing, dict) else None
    if isinstance(reported, dict) and _is_number(reported.get("value")):
        unit = reported.get("unit", "DOLLAR")
        per_unit = _UNIT_MICRO_USD.get(unit) if isinstance(unit, str) else None
        if per_unit is None:
            logger.error(
                "[monid-adapter] run %s reports cost in unknown unit %r",
                run.get("runId"),
                unit,
            )
            return None
        return _micro(reported["value"], reported.get("currency", "USD"), per_unit, run)
    logger.error("[monid-adapter] run %s reports no cost", run.get("runId"))
    return None


def _micro(
    value: float, currency: Any, per_unit: int, run: Mapping[str, Any]
) -> int | None:
    """``value`` in micro-dollars; None for a value that is no real dollar
    charge (another currency, negative, not finite or too large to scale),
    which must not read as free. None keeps the run's records: the relay
    then bills the hold."""
    if not isinstance(currency, str) or currency.upper() != "USD":
        logger.error(
            "[monid-adapter] run %s reports cost in currency %r",
            run.get("runId"),
            currency,
        )
        return None
    try:
        micro = value * per_unit
        if math.isfinite(micro) and micro >= 0:
            return round(micro)
    except OverflowError:
        pass
    logger.error("[monid-adapter] run %s reports cost %r", run.get("runId"), value)
    return None


def _provider_error(
    run: Mapping[str, Any], provider: Mapping[str, Any]
) -> tuple[str, str]:
    for err in (provider.get("error"), run.get("error")):
        if isinstance(err, dict):
            code = _text(err.get("code"))
            message = _text(err.get("message") or err.get("error"))
            if code and message.startswith(code):
                message = message[len(code) :].lstrip(": ")
            return code, message
        if isinstance(err, str) and err:
            return "", _text(err)
    return "", ""


def _records(card: Channel, output: Any) -> list[dict[str, Any]] | None:
    """The run's records as the card declares them: each holds exactly the
    card's fields, null where the provider sent none. None when the records
    are not where the wiring says, or are not a list of objects."""
    found, items = _find(output, card.records)
    if found and card.single and isinstance(items, dict):
        items = [items]
    if (
        not found
        or not isinstance(items, list)
        or not all(isinstance(i, dict) for i in items)
    ):
        return None

    def value(item: dict[str, Any], name: str) -> Any:
        source = card.sources.get(name, name)
        # A source from the top of the reply, shared by every record (the
        # date of a table whose rows are the records).
        return (
            _dig(output, source[1:]) if source.startswith("/") else _dig(item, source)
        )

    records = [{f: value(item, f) for f in card.fields} for item in items]
    return _without(records, card.drop_fields)


def _find(value: Any, path: str) -> tuple[bool, Any]:
    """``_dig`` that tells a missing path from a null at its end. A ``*``
    step takes the rest of the path in each item of a list and joins the
    lists found (pushes of several articles each, as one list of
    articles)."""
    parts = [p for p in path.split(".") if p]
    for i, part in enumerate(parts):
        if part == "*":
            if not isinstance(value, list):
                return False, None
            rest = ".".join(parts[i + 1 :])
            joined: list[Any] = []
            for item in value:
                found, inner = _find(item, rest)
                if not found:
                    continue
                joined.extend(inner if isinstance(inner, list) else [inner])
            return True, joined
        if isinstance(value, dict) and part in value:
            value = value[part]
        elif isinstance(value, list) and part.isdigit() and int(part) < len(value):
            value = value[int(part)]
        else:
            return False, None
    return True, value


def _shape(value: Any) -> str:
    if isinstance(value, dict):
        return f"an object with keys {sorted(value)[:12]}"
    if isinstance(value, list):
        kinds = sorted({type(i).__name__ for i in value})
        return f"a list of {', '.join(kinds) or 'nothing'}"
    return type(value).__name__


def _dig(value: Any, path: str) -> Any:
    for part in filter(None, path.split(".")):
        if isinstance(value, dict):
            value = value.get(part)
        elif isinstance(value, list) and part.isdigit() and int(part) < len(value):
            value = value[int(part)]
        else:
            return None
    return value


def _without(data: Any, fields: frozenset[str]) -> Any:
    """``data``'s records with each dotted path in ``fields`` taken out."""
    if not fields:
        return data
    paths = [tuple(f.split(".")) for f in fields]
    records = data if isinstance(data, list) else [data]
    for record in records:
        for path in paths:
            _drop(record, path)
    return data


def _drop(value: Any, path: tuple[str, ...]) -> None:
    if isinstance(value, list):
        for item in value:
            _drop(item, path)
    elif isinstance(value, dict) and path:
        if len(path) == 1:
            value.pop(path[0], None)
        else:
            _drop(value.get(path[0]), path[1:])


def _failure(
    channel_id: str,
    error: str,
    detail: str,
    cost: int | None = 0,
    *,
    retryable: bool = False,
    retry_after_s: int | None = None,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "channel": channel_id,
        "error": error,
        "detail": detail,
        "retryable": retryable,
        "data": None,
        "count": 0,
        "next": None,
        "cost_micro_usd": cost,
    }
    if retry_after_s is not None:
        result["retry_after_s"] = retry_after_s
    return result


def _unavailable(channel_id: str) -> dict[str, Any]:
    return _failure(
        channel_id,
        "provider_unavailable",
        "The data provider is unavailable right now; nothing was charged. Do not retry this turn.",
    )


def _unknown(channel_id: str) -> dict[str, Any]:
    """The submit was sent but its outcome is not known: the cost is unknown
    too, so the relay bills the card's cap."""
    return _failure(
        channel_id,
        "provider_unavailable",
        "The data provider's answer could not be read; the call may have run and "
        "been charged. Do not repeat it this turn; tell the user if the data is "
        "needed.",
        None,
    )


def _json(response: httpx.Response) -> Any:
    try:
        return response.json()
    except ValueError:
        return None


def _monid_error(body: Any, status: int) -> bool:
    """Whether a reply is Monid's own JSON error, which always carries an
    ``errorCode`` and the HTTP status as ``code``. Monid answers a run it
    started with that run, so its error without one means nothing ran. A
    gateway's ``{"message": ...}`` proves no such thing."""
    return (
        isinstance(body, dict)
        and isinstance(body.get("errorCode"), str)
        and body.get("code") == status
    )


def _not_found(output: Any) -> bool:
    return (
        isinstance(output, dict)
        and output.get("found") is False
        and output.get("reason") == "not_found"
    )


def _is_run(body: Any) -> bool:
    return (
        isinstance(body, dict)
        and isinstance(body.get("runId"), str)
        and isinstance(body.get("status"), str)
    )


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _text(value: Any) -> str:
    return str(value)[:_DETAIL_CHARS] if value not in (None, "") else ""
