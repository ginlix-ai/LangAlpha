"""The kinds a pack declares: the wakeups and automation triggers its
services fire, read in pack order, never declared by two packs on disk,
never a base kind."""

from __future__ import annotations

import pytest

import src.packs as packs
from src.packs import Pack, PackError, ServerPart
from src.server.services.automations import lifecycle
from src.tools.wakeups import schedule


@pytest.fixture
def made_up(deploy):
    """Put the given packs on disk, the first ``running`` of them listed in
    ``config.yaml`` in that order (all of them by default)."""

    def _load(*made: Pack, running: int | None = None) -> None:
        listed = made if running is None else made[:running]
        deploy(*(p.name for p in listed), on_disk=made)

    return _load


def _pack(name: str, *, wakeups: tuple[str, ...] = (), triggers: tuple[str, ...] = ()) -> Pack:
    return Pack(name=name, server=ServerPart(wakeup_kinds=wakeups, automation_triggers=triggers))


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


def test_a_pack_that_does_not_run_offers_none_of_its_kinds(made_up):
    made_up(_pack("here"), _pack("away", wakeups=("price",), triggers=("price",)), running=1)
    assert schedule.kinds() == ("at", "cron")
    assert lifecycle.trigger_types() == ("cron", "once")
    assert packs.declared("wakeup_kinds").absent == (("away", ("price",)),)


@pytest.mark.parametrize(
    ("first", "second", "what"),
    [
        ({"wakeups": ("price",)}, {"wakeups": ("price",)}, "wakeup kind 'price'"),
        ({"triggers": ("price",)}, {"triggers": ("price",)}, "automation trigger type 'price'"),
    ],
)
@pytest.mark.parametrize("running", [2, 1, 0])
def test_two_packs_on_disk_declaring_one_kind_are_refused(made_up, first, second, what, running):
    # Whether either runs: turning one on must not decide who owns the kind.
    with pytest.raises(PackError, match=f"'one' and 'two' both declare the {what}"):
        made_up(_pack("one", **first), _pack("two", **second), running=running)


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
    [
        (("once",), "is a base type"),
        (("tide",), "no schedule field for"),
        (("Tide",), "which is not an identifier in lower case"),
        # ``automations.trigger_type`` is VARCHAR(20).
        (("t" * 21,), "which is longer than the 20 characters its column holds"),
    ],
)
def test_a_trigger_type_automations_cannot_store_is_refused(made_up, declared, message):
    made_up(_pack("p", triggers=declared))
    with pytest.raises(PackError, match=message):
        lifecycle.trigger_types()


def test_no_pack_offers_only_the_base_kinds(made_up):
    made_up()
    assert schedule.kinds() == ("at", "cron")
    assert lifecycle.trigger_types() == ("cron", "once")
