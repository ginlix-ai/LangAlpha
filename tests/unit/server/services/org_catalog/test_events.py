"""A change's history: each act is a row of the item's history, written in
the change's transaction, and the same act in the activity log once the
change commits, its detail kept flat (scalars and lists of ids)."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from src.server.dependencies.principal import _CLI_CALL, CliCall, Principal
from src.server.services import cli_calls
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


# --- where a change came from ----------------------------------------------------

COMPUTER = "c0ffee00-0000-4000-8000-000000000001"
THREAD = "b2200000-0000-4000-8000-000000000001"
APPROVAL = "f6600000-0000-4000-8000-000000000001"


def _scope(principal: Principal, *, thread_id: str | None = THREAD, approved: str | None = None):
    state: dict = {_CLI_CALL: CliCall(principal, "call-0123456789", thread_id)}
    if approved:
        state[cli_calls._APPROVED] = approved
    return {"state": state}


def serving(scope) -> None:
    """Serve one request in the test's own context, which ends with it."""
    edit.activity.bind_request(scope)


async def _unpublish(tx: FakeTx) -> None:
    async with edit.held(holding(tx)(), "u-1") as change:
        change.record(Action.CATALOG_UNPUBLISHED, version=2)


@pytest.mark.asyncio
async def test_a_computers_change_says_so_in_the_history_and_leaves_the_rest_to_the_log(activity):
    """Which computer, thread and approval ride on every activity row of the
    request (``activity.request_origin``), so the change passes none itself."""
    tx = FakeTx(item(item_id="item-1"))
    serving(_scope(Principal("u-1", "computer", computer_id=COMPUTER), approved=APPROVAL))

    await _unpublish(tx)

    assert tx.named("event") == [("unpublished", "u-1", 2, {"via": "computer"})]
    assert activity.call_args.kwargs["detail"] == {"skill": "dcf", "version": 2}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scope",
    [
        None,
        {"state": {}},
        _scope(Principal("u-1", "session")),
        # A computer's request made for someone else says nothing of this change.
        _scope(Principal("u-2", "computer", computer_id=COMPUTER)),
    ],
    ids=["no-request", "no-call", "session", "another-user"],
)
async def test_any_other_change_says_nothing_of_a_computer(activity, scope):
    tx = FakeTx(item(item_id="item-1"))
    serving(scope)

    await _unpublish(tx)

    assert tx.named("event") == [("unpublished", "u-1", 2, {})]
    assert activity.call_args.kwargs["detail"] == {"skill": "dcf", "version": 2}


@pytest.mark.asyncio
async def test_every_act_of_a_computers_change_says_so(activity):
    tx = FakeTx(item(item_id="item-1"))
    serving(_scope(Principal("u-1", "computer", computer_id=COMPUTER)))

    async with edit.held(holding(tx)(), "u-1") as change:
        change.record(Action.CATALOG_UNPUBLISHED, version=2)
        change.record(Action.CATALOG_UNPUBLISHED, version=3)

    assert [e[3] for e in tx.named("event")] == [{"via": "computer"}] * 2


def test_origin_is_empty_for_no_scope_a_call_that_is_no_computers_and_another_user():
    computer = _scope(Principal("u-1", "computer", computer_id=COMPUTER), approved=APPROVAL)
    assert cli_calls.origin(None, "u-1") == {}
    assert cli_calls.origin({}, "u-1") == {}
    assert cli_calls.origin(_scope(Principal("u-1", "pat")), "u-1") == {}
    assert cli_calls.origin(computer, "u-2") == {}
    assert cli_calls.origin(computer, "u-1") == {
        "computer_id": COMPUTER, "from_thread": THREAD, "approval_id": APPROVAL,
    }
