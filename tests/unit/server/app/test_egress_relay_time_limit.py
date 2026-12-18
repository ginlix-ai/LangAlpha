"""A built-in's own time limit (``timeout_seconds``) at the relay.

A tools/call to it runs under that limit in place of the fixed wall clock,
counted from the same start, and is answered at it as the fixed clock answers:
504 ``wall_clock`` before the vendor answered, a stream cut after. The upstream
read waits as long, so a vendor silent until it answers is not cut first.
Without a limit, a stream the idle read or the vendor ends is cut the same way.
"""

from __future__ import annotations

import asyncio
import time
from unittest.mock import patch

import httpx
import pytest

from tests.unit.server.app import test_egress_relay as relay_tests
from tests.unit.server.app.test_egress_relay import (
    _call_route,
    _SlowStream,
    _error,
    _jwt,
    _post,
    _rpc,
    _vendor_sse,
)
from tests.unit.server.app.test_egress_relay_builtin import (
    WAREHOUSE_TOKEN,
    _platform_grant,
    _server,
    _serving,
    _Stack,
)

env = relay_tests.env
client = relay_tests.client


def _answering_after(seconds: float):
    """A vendor that sends nothing at all until ``seconds`` have passed."""

    async def _make() -> httpx.Response:
        await asyncio.sleep(seconds)
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            json={"jsonrpc": "2.0", "id": 7, "result": {"ok": True}},
        )

    return _make


@pytest.fixture
def warehouse(env, monkeypatch):
    monkeypatch.setenv("WAREHOUSE_TOKEN", WAREHOUSE_TOKEN)

    def _declare(**overrides):
        server = _server(**overrides)
        env.grant = _platform_grant(server)
        return _Stack(_serving(server))

    return _declare


@pytest.mark.asyncio
async def test_a_slow_vendor_is_answered_at_the_servers_limit(env, client, warehouse):
    env.set_vendor(_answering_after(5.0))

    with warehouse(timeout_seconds=1.0):
        started = time.monotonic()
        response = await _post(client, token=_jwt())
        took = time.monotonic() - started

    assert response.status_code == 504
    assert _error(response) == "wall_clock"
    assert took < 3.0  # the server's 1 s, not the fixed 55 s


@pytest.mark.asyncio
async def test_a_call_past_the_fixed_clock_inside_the_limit_succeeds(
    env, client, warehouse
):
    env.set_vendor(_answering_after(0.5))

    with (
        warehouse(timeout_seconds=2.0),
        patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.2),
    ):
        response = await _post(client, token=_jwt())

    assert response.status_code == 200
    assert response.json()["result"] == {"ok": True}


@pytest.mark.asyncio
async def test_the_stream_runs_to_the_limit_not_the_fixed_clock(env, client, warehouse):
    stream = _SlowStream(b"data: first\n\n", stall_s=0.5)
    env.set_vendor(_vendor_sse(stream))

    with (
        warehouse(timeout_seconds=2.0),
        patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.2),
    ):
        response = await _post(client, token=_jwt())

    assert response.content == b"data: first\n\ndata: too-late\n\n"


@pytest.mark.asyncio
async def test_a_stream_past_the_limit_is_cut_there(env, client, warehouse):
    stream = _SlowStream(b"data: first\n\n", stall_s=5.0)
    env.set_vendor(_vendor_sse(stream))

    with warehouse(timeout_seconds=1.0):
        response = await _post(client, token=_jwt())

    assert response.status_code == 200
    assert response.content == b"data: first\n\n"
    assert stream.closed is True


@pytest.mark.asyncio
async def test_a_handshake_keeps_the_fixed_clock(env, client, warehouse):
    env.set_vendor(_answering_after(0.5))

    with (
        warehouse(timeout_seconds=2.0),
        patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.2),
    ):
        response = await _post(client, token=_jwt(), body=_rpc("tools/list"))

    assert response.status_code == 504
    assert _error(response) == "wall_clock"


@pytest.mark.asyncio
async def test_the_upstream_read_waits_out_the_limit(env, client, warehouse):
    with warehouse(timeout_seconds=180):
        assert (await _post(client, token=_jwt())).status_code == 200
    limited = env.vendor.last.extensions["timeout"]

    with warehouse():
        assert (await _post(client, token=_jwt())).status_code == 200
    fixed = env.vendor.last.extensions["timeout"]

    # Without one the client's own timeouts apply, as for every other grant;
    # with one only the read moves.
    assert fixed == env.vendor.client.timeout.as_dict()
    assert limited == {**fixed, "read": 180}


class _EndsWith(httpx.AsyncByteStream):
    """One chunk, then the read fails as httpx fails it."""

    def __init__(self, error: httpx.HTTPError):
        self.error = error
        self.closed = False

    async def __aiter__(self):
        yield b"data: first\n\n"
        raise self.error

    async def aclose(self) -> None:
        self.closed = True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [httpx.ReadTimeout("idle"), httpx.RemoteProtocolError("peer closed connection")],
)
async def test_a_stream_the_vendor_ends_badly_stops_like_a_cut(env, error, caplog):
    # A vendor silent past the idle read, or one that drops mid-reply, after
    # the status went out: the body stops, the vendor is closed, and the
    # error is not raised into the server as a fault of its own.
    stream = _EndsWith(error)
    env.set_vendor(_vendor_sse(stream))

    response = await _call_route({"authorization": f"Bearer {_jwt()}"})
    body = b"".join([chunk async for chunk in response.body_iterator])

    assert body == b"data: first\n\n"
    assert stream.closed is True
    assert type(error).__name__ in caplog.text


def test_the_computer_keeps_the_relays_fixed_clock():
    # The computer cannot import the relay, so it carries the fixed clock as a
    # copy: its budget for a limited server is that limit plus the margin its
    # fixed budget keeps over this, and the two must not drift.
    from harness.core.sandbox.mcp_client_runtime import _RELAY_WALL_CLOCK_S
    from src.server.services.egress.relay import WALL_CLOCK_S

    assert _RELAY_WALL_CLOCK_S == WALL_CLOCK_S


@pytest.mark.parametrize(("limit", "longest"), [(None, 55.0), (30, 55.0), (180, 180)])
def test_a_paid_hold_counts_as_live_for_the_longest_limit(limit, longest):
    # How long a held paid call may still be settled by its reply, which the
    # sources read waits on: a server allowed past the fixed clock is still
    # answering after it.
    from src.server.services.egress.relay import longest_wall_clock

    server = _server(timeout_seconds=limit) if limit else _server()
    with _Stack(_serving(server)):
        assert longest_wall_clock() == longest


def _admitting_after(seconds: float):
    """``admit`` as a slow meter read makes it: it returns no hold."""

    async def _admit(prepared, incoming, meter):
        await asyncio.sleep(seconds)
        return None

    return patch("src.server.app.egress_relay.admit", _admit)


@pytest.mark.asyncio
async def test_the_meter_reads_stay_under_the_fixed_clock(env, client, warehouse):
    # A balance read that hangs must not hold the slot for the server's limit.
    with (
        warehouse(timeout_seconds=5.0),
        patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.2),
        _admitting_after(2.0),
    ):
        started = time.monotonic()
        response = await _post(client, token=_jwt())
        took = time.monotonic() - started

    assert response.status_code == 504
    assert _error(response) == "wall_clock"
    assert took < 1.5
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_a_limit_already_spent_fires_before_the_vendor_is_dialled(
    env, client, warehouse
):
    # The clock would move back to a moment already past: the call ends there,
    # before anything is sent, and the hold is freed as never sent.
    with warehouse(timeout_seconds=1.0), _admitting_after(1.2):
        response = await _post(client, token=_jwt())

    assert response.status_code == 504
    assert _error(response) == "wall_clock"
    assert env.vendor.sends == 0


class _SlotSpy:
    def __init__(self):
        self.moved: list[float] = []

    async def outlast(self, extra_s: float) -> None:
        self.moved.append(extra_s)


@pytest.mark.asyncio
@pytest.mark.parametrize(("limit", "moved"), [(180, [125.0]), (None, [])])
async def test_a_long_call_moves_its_slot_on_by_what_its_limit_adds(
    env, client, warehouse, limit, moved
):
    from contextlib import asynccontextmanager

    spy = _SlotSpy()

    @asynccontextmanager
    async def _slot(grant_id, **_kwargs):
        yield spy

    with (
        warehouse(**({"timeout_seconds": limit} if limit else {})),
        patch("src.server.app.egress_relay.acquire_slot", _slot),
    ):
        assert (await _post(client, token=_jwt())).status_code == 200

    assert spy.moved == moved


def _queued_for(seconds: float):
    """A grant slot that is had only after ``seconds`` in the queue."""
    from contextlib import asynccontextmanager

    from src.server.services.egress.limits import HeldSlot

    budgets: list[float] = []

    @asynccontextmanager
    async def _slot(grant_id, *, budget_s=0.0):
        budgets.append(budget_s)
        await asyncio.sleep(seconds)
        yield HeldSlot()

    return patch("src.server.app.egress_relay.acquire_slot", _slot), budgets


@pytest.mark.asyncio
async def test_a_call_that_queued_still_has_its_whole_limit(env, client, warehouse):
    """The wait for a slot came out of the call's own clock, so a call that
    queued was cut off after it was sent, and charged at its hold: here a
    90 s limit, 15 s queued, and the vendor answering 78 s into its
    exchange, at a 45th of the scale."""
    scale = 1 / 45
    env.set_vendor(_answering_after(78 * scale))
    queue, budgets = _queued_for(15 * scale)

    with warehouse(timeout_seconds=90 * scale), queue:
        response = await _post(client, token=_jwt())

    assert response.status_code == 200
    assert response.json()["result"] == {"ok": True}
    # The wait was offered the queueing allowance, not the call's clock.
    (budget,) = budgets
    assert 19 < budget <= 20


@pytest.mark.asyncio
async def test_a_plain_call_that_queued_still_has_the_whole_fixed_clock(env, client, warehouse):
    env.set_vendor(_answering_after(0.6))
    queue, _ = _queued_for(0.5)

    with (
        warehouse(),
        queue,
        patch("src.server.app.egress_relay.WALL_CLOCK_S", 1.0),
    ):
        response = await _post(client, token=_jwt())

    assert response.status_code == 200


@pytest.mark.asyncio
async def test_a_wait_longer_than_the_clock_is_not_cut_by_it(env, client, warehouse):
    # The queueing allowance is the wait's own bound; the clock starts over
    # after it rather than ending it as a timeout.
    queue, _ = _queued_for(0.5)

    with (
        warehouse(),
        queue,
        patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.2),
    ):
        response = await _post(client, token=_jwt())

    assert response.status_code == 200


@pytest.mark.asyncio
async def test_a_slot_had_past_the_allowance_does_not_lengthen_the_clock(
    env, client, warehouse
):
    # A gate's last try may come back after its cutoff: the route credits at
    # most the allowance, so the call ends by start + allowance + clock.
    env.set_vendor(_answering_after(0.8))
    queue, _ = _queued_for(0.5)

    with (
        warehouse(),
        queue,
        patch("src.server.app.egress_relay.SLOT_WAIT_S", 0.1),
        patch("src.server.app.egress_relay.WALL_CLOCK_S", 1.0),
    ):
        response = await _post(client, token=_jwt())

    assert response.status_code == 504
    assert _error(response) == "wall_clock"


def test_the_idle_read_never_cuts_before_the_fixed_clock():
    # A vendor that sends nothing until it answers is answered by the wall
    # clock (504 ``wall_clock``), which started first, never by the read as
    # unreachable; a limited server's read is its limit (above).
    from src.server.services.egress import relay

    relay._client = None
    try:
        assert relay.get_relay_client().timeout.read >= relay.WALL_CLOCK_S
    finally:
        relay._client = None
