"""The cache keys a pack keeps per thread, and the one pack that takes a
handed-off command's outbox: both asked of the running packs alone."""

from __future__ import annotations

import pytest

import src.packs as packs
from harness.core.sandbox.jobs.protocol import Outbox
from src.packs import Pack, PackError, ServerPart
from src.server.services.commands import outbox as command_outbox


def _keys(prefix: str):
    return lambda thread_id: (f"{prefix}:{thread_id}",)


def test_thread_cache_keys_are_the_running_packs_in_pack_order(deploy):
    deploy(
        "tides",
        "bare",
        "orders",
        on_disk=[
            Pack(name="tides", server=ServerPart(thread_cache_keys=_keys("tide"))),
            Pack(name="bare"),
            Pack(name="orders", server=ServerPart(thread_cache_keys=_keys("order"))),
            Pack(name="away", server=ServerPart(thread_cache_keys=_keys("away"))),
        ],
    )
    assert packs.thread_cache_keys("t-1") == ("tide:t-1", "order:t-1")


def test_with_no_pack_a_thread_has_no_pack_cache_keys(without_finance):
    assert packs.thread_cache_keys("t-1") == ()


def test_finance_keeps_the_threads_market_watch_list(deploy):
    deploy("finance")
    assert packs.thread_cache_keys("t-1") == ("market_watch:t-1",)


class _Taker:
    def __init__(self, name: str, seen: list) -> None:
        self.name, self.seen = name, seen

    async def stage(self, outbox, workspace_id):
        self.seen.append((self.name, outbox, workspace_id))
        return f"staged by {self.name}"


@pytest.mark.asyncio
async def test_the_running_taker_stages_a_jobs_outbox(deploy):
    seen: list = []
    deploy(
        "charts",
        on_disk=[
            Pack(name="charts", server=ServerPart(command_outbox=lambda: _Taker("charts", seen))),
            Pack(name="away", server=ServerPart(command_outbox=lambda: _Taker("away", seen))),
        ],
    )
    box = Outbox(("{}",))
    assert await command_outbox.stage(box, "ws-1") == "staged by charts"
    assert seen == [("charts", box, "ws-1")]


@pytest.mark.asyncio
async def test_with_no_pack_nothing_is_staged(without_finance):
    assert await command_outbox.stage(Outbox(("{}",)), "ws-1") is None


def test_two_running_packs_taking_the_outbox_are_refused(deploy):
    made = [
        Pack(name="one", server=ServerPart(command_outbox=lambda: _Taker("one", []))),
        Pack(name="two", server=ServerPart(command_outbox=lambda: _Taker("two", []))),
    ]
    with pytest.raises(PackError, match="'one' and 'two' both take a command's outbox"):
        deploy("one", "two", on_disk=made)


@pytest.mark.asyncio
async def test_finance_stages_nothing_for_a_job_that_published_nothing(deploy):
    deploy("finance")
    assert await command_outbox.stage(Outbox(), "ws-1") is None
    staged = await command_outbox.stage(Outbox(('{"id": "x"}',)), "ws-1")
    assert staged.report.startswith("Chart layer 'x' NOT published")
    assert staged.entries is None and await staged.prepare() is None
