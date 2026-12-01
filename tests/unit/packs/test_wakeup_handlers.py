"""A pack's wakeup kinds come with handlers: the registry reads them from
every pack on disk, refuses a pack whose handlers and kinds disagree, and
sweeps and hints only for the kinds a running pack fires."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from src.packs import Pack, PackError, ServerPart
from src.server.database.wakeups import fire as fire_db
from src.server.database.wakeups.contract import WAKEUP_OWED_SQL, owed_sql
from src.server.services.wakeups import changes, listing, message
from src.tools.wakeups import describe, kinds
from src.tools.wakeups.kinds import WakeupKind
from tests.unit.server.services.wakeups.rows import base_row

NOW = datetime(2026, 10, 21, 14, 0, tzinfo=timezone.utc)


@pytest.fixture
def made_up(deploy):
    """Put the given packs on disk, the first ``running`` of them listed in
    ``config.yaml`` in that order (all of them by default)."""

    def _load(*made: Pack, running: int | None = None) -> None:
        listed = made if running is None else made[:running]
        deploy(*(p.name for p in listed), on_disk=made)

    return _load


async def _sweep_tide():
    return {"tides": 1}


async def _hint(thread_id: str) -> None:
    pass


def _pack(name: str, handlers: dict | None, *wakeups: str) -> Pack:
    return Pack(
        name=name,
        server=ServerPart(
            wakeup_kinds=wakeups,
            wakeup_handlers=None if handlers is None else (lambda: handlers),
        ),
    )


def test_a_packs_handlers_reach_the_registry(made_up):
    tide = WakeupKind(sweep=_sweep_tide, changed=_hint, expired_state="lapsed")
    made_up(_pack("sea", {"tide": tide}, "tide"))
    assert kinds.handler("tide") is tide
    assert kinds.sweeps() == (("tide", _sweep_tide),)
    assert kinds.changed_hooks() == (_hint,)
    assert kinds.handler("at") is None and kinds.handler("comet") is None


def test_finance_gives_a_handler_for_each_of_its_kinds(deploy):
    deploy("finance")
    assert kinds.pack_kinds() == ("price", "order")
    assert kinds.handler("price").expired_state == "lapsed"
    assert kinds.handler("order").expired_state == "expired"
    assert [kind for kind, _ in kinds.sweeps()] == ["price", "order"]
    assert len(kinds.changed_hooks()) == 1


@pytest.mark.parametrize(
    ("pack", "message"),
    [
        (_pack("sea", {"ebb": WakeupKind()}, "tide"), "gives wakeup handlers for \\['ebb'\\]"),
        (_pack("sea", {}, "tide"), "gives wakeup handlers for \\[\\]"),
        (_pack("sea", None, "tide"), "and no wakeup handlers for them"),
        (_pack("sea", {"tide-2": WakeupKind()}, "tide-2"), "which is not an identifier"),
        (_pack("sea", {"Tide": WakeupKind()}, "Tide"), "which is not an identifier in lower case"),
        # ``wakeups.kind`` is VARCHAR(10): the first insert would fail.
        (
            _pack("sea", {"spring_tide": WakeupKind()}, "spring_tide"),
            "'spring_tide', which is longer than the 10 characters its column holds",
        ),
        (_pack("sea", {"at": WakeupKind()}, "at"), "which is a base kind"),
    ],
    ids=["other-names", "none-given", "no-factory", "not-an-identifier", "upper-case", "too-long", "base-kind"],
)
@pytest.mark.parametrize("running", [1, 0])
def test_a_pack_whose_handlers_do_not_match_its_kinds_is_refused(made_up, pack, message, running):
    made_up(pack, running=running)
    with pytest.raises(PackError, match=message):
        kinds.registry()


def test_pack_kinds_go_by_pack_name_not_by_the_order_packs_run_in(made_up):
    made_up(
        _pack("zeta", {"tide": WakeupKind(), "ebb": WakeupKind()}, "tide", "ebb"),
        _pack("alpha", {"comet": WakeupKind()}, "comet"),
    )
    assert kinds.pack_kinds() == ("comet", "tide", "ebb")


def test_no_pack_gives_the_base_kinds_only(made_up):
    made_up()
    assert kinds.offered() == kinds.BASE_KINDS
    assert kinds.pack_kinds() == ()
    assert kinds.sweeps() == () and kinds.changed_hooks() == () and kinds.legacies() == ()


def test_a_pack_on_disk_that_does_not_run_still_gives_handlers_but_no_sweep_or_hint(made_up):
    tide = WakeupKind(sweep=_sweep_tide, changed=_hint)
    made_up(_pack("here", {}), _pack("sea", {"tide": tide}, "tide"), running=1)
    assert kinds.handler("tide") is tide
    assert kinds.pack_kinds() == ("tide",)
    assert kinds.sweeps() == () and kinds.changed_hooks() == ()
    assert not kinds.runs("tide") and not kinds.hinted(["tide"])


@pytest.mark.asyncio
async def test_kinds_sharing_a_hook_hint_a_thread_once(made_up):
    hook = AsyncMock()
    made_up(_pack("sea", {"tide": WakeupKind(changed=hook), "ebb": WakeupKind(changed=hook)}, "tide", "ebb"))
    await changes.wakeups_changed("t1")
    hook.assert_awaited_once_with("t1")


@pytest.mark.asyncio
async def test_with_no_pack_kinds_nothing_is_closed(monkeypatch):
    def no_db(*_, **__):
        raise AssertionError("no statement should run")

    monkeypatch.setattr(fire_db, "get_db_connection", no_db)
    assert await fire_db.expire_due_wakeups(()) == 0


def test_without_a_handler_a_row_lists_with_the_base_fields_or_not_at_all(made_up, caplog):
    made_up()
    price = base_row(kind="price", symbol="NVDA", price_kind="below", price_value=1.0, expires_at=NOW)
    out = listing._listed(price, NOW, None)
    assert (out.kind, out.state, out.price, out.order) == ("price", "expired", None, None)
    assert listing._listed(base_row(kind="tide"), NOW, None) is None
    assert "unknown kind" in caplog.text


# --- notices and lines --------------------------------------------------------


@dataclass(frozen=True)
class _Swell:
    height: float
    timezone: str | None = "Pacific/Auckland"

    def to_json(self) -> dict:
        return {"height": self.height}


def _tide_line(wake, prefetched, user_tz) -> str:
    return f"The tide reached {wake.detail.height}m with {prefetched}."


async def _read_gauge(row, notice, user_id, *, timeout):
    return "the gauge read"


def test_a_notice_has_a_key_per_pack_kind_in_pack_kinds_order(made_up):
    tide = WakeupKind(notice=lambda row, notice: _Swell(2.5), wake_line=_tide_line)
    made_up(
        _pack("zeta", {"tide": tide, "ebb": WakeupKind()}, "tide", "ebb"),
        _pack("alpha", {"comet": WakeupKind()}, "comet"),
    )
    sent = message.notice_payload(base_row(kind="tide"), "fire", 1).to_json()
    assert list(sent)[-4:] == ["cron", "comet", "tide", "ebb"]
    assert (sent["comet"], sent["tide"], sent["ebb"]) == (None, {"height": 2.5}, None)
    # A row with no zone of its own reads on the kind's.
    assert sent["timezone"] == "Pacific/Auckland"


def test_finance_s_notice_keys_are_price_then_order(deploy):
    deploy("finance")
    sent = message.notice_payload(base_row(kind="at", schedule=[NOW]), "fire", 1).to_json()
    assert list(sent)[-3:] == ["cron", "price", "order"]


@pytest.mark.asyncio
async def test_a_kind_reads_what_its_line_needs_before_it(made_up):
    tide = WakeupKind(
        notice=lambda row, notice: _Swell(2.5), prefetch=_read_gauge, wake_line=_tide_line
    )
    made_up(_pack("sea", {"tide": tide}, "tide"))
    row = base_row(kind="tide", label="Harbour", last_fired_at=NOW)
    line, _ = await message.render_notice(row, "fire", 1, user_tz="UTC")
    assert line == "Harbour: The tide reached 2.5m with the gauge read."


@pytest.mark.asyncio
async def test_a_notice_of_a_kind_whose_pack_does_not_run_runs_none_of_its_code(made_up):
    async def _no_read(*_, **__):
        raise AssertionError("no pack code should run")

    def _no_code(*_):
        raise AssertionError("no pack code should run")

    tide = WakeupKind(notice=_no_code, prefetch=_no_read, wake_line=_no_code, zone=_no_code)
    made_up(_pack("here", {}), _pack("sea", {"tide": tide}, "tide"), running=1)
    row = base_row(kind="tide", label="Harbour", last_fired_at=NOW)
    line, sent = await message.render_notice(row, "fire", 1, user_tz="UTC")
    assert line == "Harbour: Your tide wakeup fired at 14:00 UTC."
    assert sent["tide"] is None


def test_a_lapse_reminder_is_owed_only_for_a_kind_that_runs(made_up):
    made_up(_pack("here", {"ebb": WakeupKind()}, "ebb"), _pack("sea", {"tide": WakeupKind()}, "tide"), running=1)
    owed = owed_sql()
    assert "AND wk.expires_at > NOW()\n                AND wk.kind NOT IN ('tide')\n" in owed
    # Only the reminder: a fire of the kind is still delivered.
    assert owed == WAKEUP_OWED_SQL.replace(
        "AND wk.expires_at > NOW()", "AND wk.expires_at > NOW()\n                AND wk.kind NOT IN ('tide')"
    )
    made_up(_pack("here", {"ebb": WakeupKind()}, "ebb"), _pack("sea", {"tide": WakeupKind()}, "tide"))
    assert owed_sql() == WAKEUP_OWED_SQL


@pytest.mark.usefixtures("without_finance")
def test_without_finance_its_lapse_reminders_are_not_owed():
    assert "AND wk.kind NOT IN ('price', 'order')" in owed_sql()


def test_a_kind_with_no_handler_is_worded_plainly_and_never_raises(made_up):
    made_up()
    row = base_row(
        kind="price", symbol="NVDA", price_kind="below", price_value=1.0,
        status="fired", last_fired_seq=1, last_fired_at=NOW, fired_price=0.9,
    )  # fmt: skip
    wake = message.notice_payload(row, "fire", 1)
    assert wake.detail is None and wake.to_json()["kind"] == "price"
    assert message.wake_line(wake) == "Your price wakeup fired at 14:00 UTC."
    assert describe.set_line(row, NOW, "UTC") == "- w_3f2a: a price wakeup."
    assert describe.pending_line(row, NOW, "UTC") == "- w_3f2a: a price wakeup."
    assert describe.short_desc(row) == "a price wakeup"
    assert describe.cancel_label(row, "UTC", NOW) == (
        "a price wakeup, set at Tue 2026-10-20 13:57 UTC, which had fired at 14:00 UTC"
        " before it reached you"
    )


_PRICE = dict(
    kind="price", symbol="NVDA", market="stock", price_kind="below", price_value=200.0,
    expires_at=datetime(2026, 10, 21, 20, 0, tzinfo=timezone.utc),
)  # fmt: skip


def _worded(row: dict) -> tuple:
    return (
        describe.pending_line(row, NOW, "UTC"),
        describe.short_desc(row),
        describe.cancel_label(row, "UTC", NOW),
    )


def test_finance_words_its_rows_whether_or_not_it_runs(deploy):
    order = base_row(kind="order", timezone="America/New_York", vendor_order_id="7712045")
    price = base_row(**_PRICE)
    deploy("finance")
    running = (_worded(price), _worded(order))
    deploy()
    assert not kinds.runs("price")
    assert (_worded(price), _worded(order)) == running
    assert running[0][0] == "- w_3f2a: NVDA below $200.00; lapses Wed 2026-10-21 16:00 EDT (Wed 20:00 for the user)."
    assert running[0][2] == "NVDA below $200.00, set at Tue 2026-10-20 09:57 EDT"
    assert running[1][1] == "order 7712045"


def test_a_reading_reaches_the_kind_s_line(deploy):
    from src.server.services.wakeups.price_reading import PriceReading

    deploy("finance")
    row = base_row(**{**_PRICE, "price_kind": "pct_up", "price_value": 3.0, "pct_from": "previous_close"})
    line = describe.set_line(row, NOW, "UTC", reading=PriceReading(204.1, 206.0))
    assert "last $204.10, trigger $206.00, 0.93% away" in line


# --- setting one ----------------------------------------------------------------


@pytest.fixture
def wakeup_db(monkeypatch):
    from src.tools.wakeups import tool
    from tests.unit.tools.wakeups.conftest import FakeWakeups

    fake = FakeWakeups()
    monkeypatch.setattr(tool.arm_db, "arm_wakeups", fake.arm)
    monkeypatch.setattr(tool.read_db, "list_pending", fake.list_pending)
    monkeypatch.setattr(tool, "_flag_on", AsyncMock(return_value=True))
    return fake


async def _set_text(*triggers: dict) -> str:
    from src.tools.wakeups import tool

    text, _artifact, _error = await tool._execute(
        {"triggers": list(triggers)}, {"messages": []}, {"thread_id": "t1", "user_id": "u1"}
    )
    return text


_PRICE_ENTRY = {"price": {"symbol": "NVDA", "below": 1.0}}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "price",
    [WakeupKind(), WakeupKind(check=lambda value, **entry: value)],
    ids=["no-check", "no-resolve"],
)
async def test_a_kind_that_cannot_be_set_is_refused_by_name(made_up, wakeup_db, price):
    made_up(_pack("sea", {"price": price}, "price"))
    text = await _set_text(_PRICE_ENTRY)
    assert text.splitlines()[:2] == [
        "Not set:",
        "- price: this server can't set this kind of wakeup; set a timer instead.",
    ]
    assert wakeup_db.rows == []


@pytest.mark.asyncio
async def test_with_no_pack_the_tool_sets_timers_and_refuses_a_price_as_the_schema_does(
    made_up, wakeup_db
):
    made_up()
    text = await _set_text(
        {"at": (datetime.now(timezone.utc) + timedelta(hours=2)).isoformat()},
        {"cron": "0 9 * * *", "timezone": "UTC"},
    )
    assert text.startswith("Set w_3f2a, w_4c11. ")
    assert [r["kind"] for r in wakeup_db.rows] == ["at", "cron"]
    assert (await _set_text(_PRICE_ENTRY)).splitlines()[:2] == [
        "Not set:",
        "- price: not a field; a trigger takes label, at, cron, until, timezone.",
    ]
