"""A pack's wakeup kinds come with handlers: the registry reads them from
every pack on disk, refuses a pack whose handlers and kinds disagree, and
sweeps and hints only for the kinds a running pack fires."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from src.packs import Pack, PackError, ServerPart
from src.server.database.wakeups import fire as fire_db
from src.server.services.wakeups import changes, listing
from src.tools.wakeups import kinds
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
        (_pack("sea", {"at": WakeupKind()}, "at"), "which is a base kind"),
    ],
    ids=["other-names", "none-given", "no-factory", "not-an-identifier", "base-kind"],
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
