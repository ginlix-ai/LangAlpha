"""``schedule_wakeup`` offers the kinds this server fires, and only those.

The base kinds (at, cron) are the wakeup service's own; price and order come
with the finance pack, whose services fire them. On a server without it the
tool shows neither, refuses an entry naming one, and still lists and cancels
the rows of them a server with it left behind.

To change the base schema on purpose, regenerate ``schema_snapshot_base.json``
from the expressions in ``test_the_base_tool_as_the_model_sees_it_is_the_snapshot``
with no pack loaded, and review the diff like a prompt edit.
"""

from __future__ import annotations

import inspect
import json
from pathlib import Path

import pytest
from langchain_core.utils.function_calling import convert_to_openai_tool
from pydantic import ValidationError

import src.packs as packs
from src.packs import load_packs
from src.tools.wakeups import schedule, wording
from src.tools.wakeups.models import args_model
from src.tools.wakeups.schedule import BASE_KINDS, Refused, check_trigger
from src.tools.wakeups.tool import build_schedule_wakeup_tool
from tests.unit.tools.wakeups import approved
from tests.unit.tools.wakeups.conftest import NOW
from tests.unit.tools.wakeups.test_set_path import NVDA_BREAKDOWN, NVDA_PULLBACK, text_of

SNAPSHOT = json.loads((Path(__file__).parent / "schema_snapshot_base.json").read_text())
BASE = approved.BASE_KINDS_ONLY


def _reload() -> None:
    load_packs.cache_clear()
    schedule.kinds.cache_clear()


@pytest.fixture
def packs_listed(monkeypatch):
    """Read the kinds as if ``config.yaml`` listed the given packs."""

    def _list(*names: str) -> None:
        monkeypatch.setattr(packs, "get_packs", lambda: names)
        _reload()

    yield _list
    monkeypatch.undo()
    _reload()


@pytest.fixture
def base_only(packs_listed):
    packs_listed()
    assert schedule.kinds() == BASE_KINDS


def test_finance_adds_price_and_order_after_the_base_kinds(packs_listed):
    packs_listed("finance")
    assert schedule.kinds() == ("at", "cron", "price", "order")


def test_the_full_kind_set_composes_the_constants():
    # Everything the snapshot and the approved strings pin is the wording
    # composed for every kind.
    assert wording.schedule_wakeup_doc(wording.ALL_KINDS) == wording.SCHEDULE_WAKEUP_DOC
    assert wording.trigger_model_doc(wording.ALL_KINDS) == wording.TRIGGER_MODEL_DOC


def test_the_base_wording_is_the_approved_strings():
    doc = wording.schedule_wakeup_doc(BASE_KINDS)
    assert doc.split("\n")[0] == BASE["description_first"]
    assert doc.split("\n")[-1] == BASE["description_last"]
    assert wording.trigger_model_doc(BASE_KINDS) == BASE["trigger_model_doc"]
    assert wording.refused_one_of(BASE_KINDS) == BASE["refused_one_of"]
    assert wording.trigger_not_object(BASE_KINDS) == BASE["trigger_not_object"]
    fields = wording.trigger_fields(BASE_KINDS)
    assert wording.unknown_field_other(fields) == BASE["unknown_field_other"]


def test_the_base_tool_as_the_model_sees_it_is_the_snapshot(base_only):
    assert args_model(BASE_KINDS).model_json_schema() == SNAPSHOT["ScheduleWakeupArgs"]
    tool = build_schedule_wakeup_tool()
    assert tool.description == inspect.cleandoc(wording.schedule_wakeup_doc(BASE_KINDS))
    seen = convert_to_openai_tool(tool)
    assert seen == SNAPSHOT["as_the_model_sees_it"]
    text = json.dumps(seen)
    for absent in ("PriceTarget", "OrderTarget", '"price"', '"order"'):
        assert absent not in text


@pytest.mark.parametrize(
    "entry", [{"price": {"symbol": "NVDA", "below": 198}}, {"order": "7712045"}]
)
def test_a_kind_this_server_does_not_fire_cannot_be_set(base_only, entry):
    with pytest.raises(ValidationError):
        args_model(BASE_KINDS).model_validate({"triggers": [entry]})
    with pytest.raises(Refused) as refused:
        check_trigger(entry, NOW, "UTC")
    (kind,) = entry
    assert refused.value.lines == [BASE["unknown_field_other"].format(key=kind)]


def test_a_base_entry_naming_no_kind_lists_the_base_kinds(base_only):
    with pytest.raises(Refused) as refused:
        check_trigger({"label": "x"}, NOW, "UTC")
    assert refused.value.lines == [BASE["refused_one_of"]]
    with pytest.raises(Refused) as refused:
        check_trigger("at 9", NOW, "UTC")
    assert refused.value.lines == [BASE["trigger_not_object"]]


@pytest.mark.asyncio
async def test_a_price_wakeup_is_refused_through_the_tool(db, base_only):
    text = await text_of({"triggers": [NVDA_BREAKDOWN]})
    assert text.splitlines()[:2] == [
        approved.TOOL_RESULTS["refused_header"],
        BASE["unknown_field_other"].format(key="price"),
    ]
    assert db.rows == []


@pytest.mark.asyncio
async def test_rows_of_a_kind_no_longer_fired_still_list_and_cancel(db, packs_listed):
    packs_listed("finance")
    await text_of({"triggers": [NVDA_PULLBACK, NVDA_BREAKDOWN]})
    packs_listed()

    listing = (await text_of({})).splitlines()
    assert listing[2] == (
        "- w_4c11 (NVDA breakdown): NVDA below $198.00; lapses Wed 2026-10-21 16:00 EDT"
        " (Thu 04:00 for the user)."
    )
    cancelled = await text_of({"cancel": "w_4c11"})
    assert cancelled.startswith("Cancelled: w_4c11 (NVDA breakdown: NVDA below $198.00).")
    assert [r["status"] for r in db.rows] == ["armed", "cancelled"]
