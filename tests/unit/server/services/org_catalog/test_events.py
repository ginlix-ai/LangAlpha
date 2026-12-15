"""A change's history: each act is a row of the item's history, written in
the change's transaction, and the same act in the activity log once the
change commits, its detail kept flat (scalars and lists of ids)."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from src.server.services.activity import Action
from src.server.services.org_catalog import audience, edit
from tests.unit.server.services.org_catalog._support import FakeTx, holding, item


@pytest.fixture
def activity(monkeypatch):
    log = MagicMock()
    monkeypatch.setattr(edit.activity, "record", log)
    return log


@pytest.mark.asyncio
async def test_an_act_is_stored_by_its_short_name_and_logged_after_the_commit(activity):
    tx = FakeTx(item(item_id="item-1"))

    async with edit.held(holding(tx)(), "u-1") as change:
        change.record(Action.CATALOG_UNPUBLISHED, version=2, from_console=True)
        assert tx.named("event") == [] and not activity.called

    assert tx.named("event") == [("unpublished", "u-1", 2, {"from_console": True})]
    activity.assert_called_once_with(
        "u-1", Action.CATALOG_UNPUBLISHED, resource=("catalog_item", "item-1"),
        detail={"from_console": True, "skill": "dcf", "version": 2},
    )


@pytest.mark.asyncio
async def test_a_change_that_fails_records_nothing(activity):
    tx = FakeTx(item(item_id="item-1"))

    with pytest.raises(RuntimeError):
        async with edit.held(holding(tx)(), "u-1") as change:
            change.record(Action.CATALOG_UNPUBLISHED, version=2)
            raise RuntimeError("refused")

    assert tx.named("event") == [] and not activity.called


@pytest.mark.asyncio
async def test_an_audience_change_logs_each_side_flat_with_teams_by_id(activity):
    tx = FakeTx(item(item_id="item-1", audience_team_ids=["t1"], audience_team_names={"t1": "Alpha"}))

    async with edit.held(holding(tx)(), "adm-1") as change:
        await audience.change(change, True, ["t1", "t2"], {"t1": "Alpha", "t2": "Beta"})

    (event,) = tx.named("event")
    assert event[3] == {
        "before": {"org": False, "teams": [{"id": "t1", "name": "Alpha"}]},
        "after": {"org": True, "teams": [{"id": "t1", "name": "Alpha"}, {"id": "t2", "name": "Beta"}]},
    }
    assert activity.call_args.kwargs["detail"] == {
        "before_org": False, "before_teams": ["t1"], "after_org": True, "after_teams": ["t1", "t2"],
        "skill": "dcf",
    }
