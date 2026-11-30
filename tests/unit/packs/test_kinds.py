"""The kinds a pack declares: the wakeups and automation triggers its
services fire, read in pack order, never declared twice, never a base kind."""

from __future__ import annotations

import pytest

import src.packs as packs
from src.packs import Pack, PackError, ServerPart, load_packs
from src.server.services.automations import lifecycle
from src.tools.wakeups import schedule


def _reload() -> None:
    load_packs.cache_clear()
    schedule.kinds.cache_clear()
    lifecycle.trigger_types.cache_clear()


@pytest.fixture
def made_up(monkeypatch):
    """Load the given packs as if they were on disk and ``config.yaml``
    listed them in that order; the configured packs after."""

    def _load(*made: Pack) -> None:
        monkeypatch.setattr(packs, "available_packs", lambda: {p.name: p for p in made})
        monkeypatch.setattr(packs, "get_packs", lambda: tuple(p.name for p in made))
        _reload()

    yield _load
    monkeypatch.undo()
    _reload()


def _pack(name: str, *, wakeups: tuple[str, ...] = (), triggers: tuple[str, ...] = ()) -> Pack:
    return Pack(name=name, server=ServerPart(wakeup_kinds=wakeups, automation_triggers=triggers))


def test_finance_declares_the_kinds_its_services_fire():
    server = packs.available_packs()["finance"].server
    assert server.wakeup_kinds == ("price", "order")
    assert server.automation_triggers == ("price",)


def test_the_kinds_are_read_in_pack_order(made_up):
    made_up(
        _pack("tides", wakeups=("price",), triggers=("price",)),
        Pack(name="bare"),
        _pack("orders", wakeups=("order",)),
    )
    assert packs.wakeup_kinds() == ("price", "order")
    assert packs.automation_triggers() == ("price",)
    assert schedule.kinds() == ("at", "cron", "price", "order")
    assert lifecycle.trigger_types() == ("cron", "once", "price")


@pytest.mark.parametrize(
    ("first", "second", "what"),
    [
        ({"wakeups": ("price",)}, {"wakeups": ("price",)}, "wakeup kind 'price'"),
        ({"triggers": ("price",)}, {"triggers": ("price",)}, "automation trigger type 'price'"),
    ],
)
def test_two_packs_declaring_one_kind_are_refused(made_up, first, second, what):
    with pytest.raises(PackError, match=f"'one' and 'two' both declare the {what}"):
        made_up(_pack("one", **first), _pack("two", **second))
        load_packs()


@pytest.mark.parametrize(
    ("declared", "message"),
    [(("cron",), "is a base kind"), (("tide",), "has no wording for")],
)
def test_a_wakeup_kind_the_tool_cannot_offer_is_refused(made_up, declared, message):
    made_up(_pack("p", wakeups=declared))
    with pytest.raises(PackError, match=message):
        schedule.kinds()


@pytest.mark.parametrize(
    ("declared", "message"),
    [(("once",), "is a base type"), (("tide",), "no schedule field for")],
)
def test_a_trigger_type_automations_cannot_store_is_refused(made_up, declared, message):
    made_up(_pack("p", triggers=declared))
    with pytest.raises(PackError, match=message):
        lifecycle.trigger_types()


def test_no_pack_offers_only_the_base_kinds(made_up):
    made_up()
    assert schedule.kinds() == ("at", "cron")
    assert lifecycle.trigger_types() == ("cron", "once")
