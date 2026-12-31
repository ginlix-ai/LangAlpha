"""What a pack keeps waiting on something the server takes away, and what it
adds to a turn's profile: asked of the running packs alone, in pack order."""

from __future__ import annotations

from types import MappingProxyType, SimpleNamespace

import pytest

from src.packs import Pack, PackError, ServerPart
from src.server.services import pending_work
from src.server.services.trading_permission import TradingPermission
from src.server.services.trading_rule import TRADING_SETTINGS_URL, TradingRule
from src.server.services.turn_profile import pack_turn_profile, with_pack_profile

CONN = object()


async def _every_hook() -> list[object]:
    """Each hook once, the boolean's answer last."""
    await pending_work.thread_deleted("t-1", conn=CONN)
    await pending_work.turns_cut("t-1", 3, conn=CONN)
    await pending_work.connection_changed("u-1", "moomoo", conn=CONN)
    await pending_work.approval_turned_on("u-1", ["live"], server="moomoo", conn=CONN)
    await pending_work.call_cut_off("u-1", "m-1", "c-1")
    return [await pending_work.awaits_app_answer("t-1")]


def _recording(name: str, log: list, *, awaits: bool = False):
    class Work:
        async def thread_deleted(self, thread_id, *, conn):
            log.append((name, "thread_deleted"))

        async def turns_cut(self, thread_id, from_turn, *, conn):
            log.append((name, "turns_cut"))

        async def connection_changed(self, user_id, server, *, conn):
            log.append((name, "connection_changed"))

        async def approval_turned_on(self, user_id, modes, *, server, conn):
            log.append((name, "approval_turned_on"))

        async def call_cut_off(self, user_id, message_id, tool_call_id):
            log.append((name, "call_cut_off"))

        async def awaits_app_answer(self, thread_id):
            log.append((name, "awaits_app_answer"))
            return awaits

    return Work


@pytest.mark.asyncio
async def test_with_no_pack_every_hook_is_a_no_op_and_nothing_awaits(deploy, monkeypatch):
    deploy()
    reached: list = []
    _record_finance(monkeypatch, reached)
    assert await _every_hook() == [False]
    assert reached == []


def _record_finance(monkeypatch, calls: list) -> None:
    """The order-attempt functions, replaced where they are defined."""

    def recorder(name, result=None):
        async def _call(*args, **kwargs):
            calls.append((name, args, kwargs))
            return result

        return _call

    for name, result in (
        ("refuse_attempts_on_thread_delete", []),
        ("refuse_attempts_on_fork", []),
        ("refuse_attempts_on_connection_change", []),
        ("refuse_unasked_attempts", []),
        ("thread_awaits_order", True),
    ):
        monkeypatch.setattr(
            f"src.packs.finance.database.order_attempts.{name}", recorder(name, result)
        )
    monkeypatch.setattr(
        "src.packs.finance.database.order_reconciliation.refuse_cut_off_proposal",
        recorder("refuse_cut_off_proposal"),
    )
    for name, result in (("refuse_proposed_plans", []), ("thread_awaits_plan", True)):
        monkeypatch.setattr(
            f"src.packs.finance.database.trading_plans.{name}", recorder(name, result)
        )


@pytest.mark.asyncio
async def test_with_finance_each_hook_reaches_the_same_order_function(deploy, monkeypatch):
    deploy("finance")
    calls: list = []
    _record_finance(monkeypatch, calls)
    assert await _every_hook() == [True]
    # A plan still waiting ends by the same three; its own tests say how.
    plans = [c for c in calls if c[0] == "refuse_proposed_plans"]
    assert [(c[1][1], c[1][2]) for c in plans] == [
        (("t-1",), "thread_deleted"),
        (("t-1", 3), "turn_replaced"),
        (("u-1", "m-1", "c-1"), "never_decided"),
    ]
    calls = [c for c in calls if c not in plans]
    assert calls == [
        ("refuse_attempts_on_thread_delete", ("t-1",), {"conn": CONN}),
        ("refuse_attempts_on_fork", ("t-1", 3), {"conn": CONN}),
        ("refuse_attempts_on_connection_change", ("u-1", "moomoo"), {"conn": CONN}),
        ("refuse_unasked_attempts", ("u-1", ["live"]), {"server": "moomoo", "conn": CONN}),
        ("refuse_cut_off_proposal", ("u-1", "m-1", "c-1"), {}),
        ("thread_awaits_order", ("t-1",), {}),
    ]


@pytest.mark.asyncio
async def test_two_packs_are_told_in_pack_order_and_only_when_they_run(deploy):
    log: list = []
    second = Pack(name="second", server=ServerPart(pending_work=_recording("second", log)))
    first = Pack(name="first", server=ServerPart(pending_work=_recording("first", log)))
    away = Pack(name="away", server=ServerPart(pending_work=_recording("away", log, awaits=True)))
    deploy("second", "first", on_disk=(first, second, away))
    assert await _every_hook() == [False]
    assert log == [
        (pack, hook)
        for hook in (
            "thread_deleted",
            "turns_cut",
            "connection_changed",
            "approval_turned_on",
            "call_cut_off",
            "awaits_app_answer",
        )
        for pack in ("second", "first")
    ]


@pytest.mark.asyncio
async def test_one_pack_saying_the_thread_awaits_the_app_is_enough(deploy):
    log: list = []
    no = Pack(name="no", server=ServerPart(pending_work=_recording("no", log)))
    yes = Pack(name="yes", server=ServerPart(pending_work=_recording("yes", log, awaits=True)))
    deploy("no", "yes", on_disk=(no, yes))
    assert await pending_work.awaits_app_answer("t-1") is True


# ---------------------------------------------------------------------------
# The turn profile
# ---------------------------------------------------------------------------


@pytest.fixture
def rule(monkeypatch):
    """Finance's rule for any resolve, whatever its binding plans say."""
    from src.server.services import trading_rule

    current = {"rule": None}
    monkeypatch.setattr(trading_rule, "trading_rule", lambda resolved: current["rule"])
    return current


def test_with_finance_the_rule_keys_come_in_the_order_the_block_reads(deploy, rule):
    deploy("finance")
    rule["rule"] = TradingRule(TradingPermission.AUTONOMOUS, ("moomoo",))
    added = pack_turn_profile(SimpleNamespace())
    profile = with_pack_profile({"name": "Demo"}, added)
    assert list(profile.items()) == [
        ("name", "Demo"),
        ("trading_permission", "autonomous"),
        ("trading_settings_url", TRADING_SETTINGS_URL),
        ("trading_asks_on", ["moomoo"]),
    ]
    # The view's mapping outlives the turn; the turn's profile is its own.
    profile["trading_asks_on"].append("x")
    assert added["trading_asks_on"] == ["moomoo"]


def test_with_finance_and_no_rule_the_profile_is_the_one_read(deploy, rule):
    deploy("finance")
    read = {"name": "Demo"}
    assert with_pack_profile(read, pack_turn_profile(SimpleNamespace())) is read


def test_without_finance_no_trading_key_is_added(deploy, rule):
    deploy()
    rule["rule"] = TradingRule(TradingPermission.AUTONOMOUS, ("moomoo",))
    read = {"name": "Demo"}
    assert pack_turn_profile(SimpleNamespace()) == {}
    assert with_pack_profile(read, pack_turn_profile(SimpleNamespace())) is read
    assert with_pack_profile(None, pack_turn_profile(SimpleNamespace())) is None


def _adds(name: str, keys: dict) -> Pack:
    return Pack(name=name, server=ServerPart(turn_profile=lambda resolved: keys))


def test_packs_add_their_keys_in_pack_order(deploy):
    deploy("b", "a", on_disk=(_adds("a", {"a_key": 1}), _adds("b", {"b_key": 2})))
    assert list(pack_turn_profile(None).items()) == [("b_key", 2), ("a_key", 1)]
    assert isinstance(pack_turn_profile(None), MappingProxyType)


def test_a_key_two_packs_add_is_refused(deploy):
    deploy("one", "two", on_disk=(_adds("one", {"k": 1}), _adds("two", {"k": 2})))
    with pytest.raises(PackError, match="'one' and 'two' both add the profile key 'k'"):
        pack_turn_profile(None)


def test_a_pack_that_does_not_run_adds_nothing(deploy):
    deploy("one", on_disk=(_adds("one", {"k": 1}), _adds("two", {"k": 2})))
    assert dict(pack_turn_profile(None)) == {"k": 1}
