"""The cache keys a pack keeps per thread, asked of the running packs alone."""

from __future__ import annotations

import src.packs as packs
from src.packs import Pack, ServerPart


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
