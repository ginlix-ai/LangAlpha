"""What ``catalog_change`` asks before a computer's token changes the
organization's catalog: the dialog's ask is built from the ``Change`` its
plan answers, the request is what its path, query and body say, only a
computer is asked, the rights are read again after the OK, and a refusal of
the plan comes before any ask. The gate's flow is pinned in
``test_cli_approval_gate``."""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from pydantic import BaseModel
from starlette.datastructures import QueryParams

from src.server.dependencies.cli_approval import catalog, core
from src.server.models.org_catalog import AudienceSide, PublishChange, VersionChange
from src.server.services.org_catalog.changes import Change
from src.server.services.org_catalog.errors import CatalogRefusal
from tests.unit.server.dependencies.test_cli_approval_gate import (
    PAT,
    SESSION,
    TOKEN,
    _request,
)

ITEM = "99999999-2222-4333-8444-555555555555"
FIRST = SimpleNamespace(name="viewer read by the route", org_id="org-1")
AGAIN = SimpleNamespace(name="viewer read after the OK", org_id="org-1")


class Body(BaseModel):
    note: str = ""
    draft: bool = False


def _http(principal=TOKEN, *, path=None, query: str = ""):
    """``_request`` with the path and query a route's request carries."""
    request = _request(principal)
    request.path_params = path if path is not None else {"item_id": ITEM}
    request.query_params = QueryParams(query)
    return request


SHOWN = PublishChange(
    new=False, draft=False, note="n", replaces_draft=None,
    audience=AudienceSide(org=False, teams=["Quant"]), diff=[],
)


async def _show():
    return SHOWN


def _change(**overrides) -> Change:
    return Change(**{
        "item_id": ITEM, "name": "dcf", "doing": "publishing dcf", "describe": _show,
        "expected": {"live_version": 1, "draft_version": None},
        "pinned": {"content": "sha256:x"},
        **overrides,
    })


@pytest.fixture
def built(monkeypatch) -> list[core.Ask]:
    """Each Ask the gate is handed, built twice as the real hold builds it
    (before and after the OK), with the hold itself left out."""
    asks: list[core.Ask] = []

    async def gate(request, principal, build):
        if principal.computer_id is None:
            return
        from src.server.dependencies.principal import computer_call

        call = computer_call(request.scope)
        asks.append(await build(call))
        await build(call)

    monkeypatch.setattr(core, "gate", gate)
    monkeypatch.setattr(catalog.rights, "viewer_for", _reread)
    return asks


async def _reread(user_id, *, recheck=False):
    assert recheck
    return AGAIN


async def _plan(viewer):
    return _change()


@pytest.mark.asyncio
@pytest.mark.parametrize("principal", [SESSION, PAT])
async def test_a_caller_that_is_not_a_computer_is_not_asked_and_runs_no_plan(built, principal):
    plans = []

    async def plan(viewer):
        plans.append(viewer)
        return _change()

    result = await catalog.catalog_change(_http(principal), principal, "publish", plan, viewer=FIRST)

    assert result is None and plans == [] and built == []


@pytest.mark.asyncio
async def test_a_computer_is_asked_to_approve_the_change_as_the_plan_reads_it(built):
    result = await catalog.catalog_change(
        _http(query="draft=true&note=hi"), TOKEN, "publish", _plan, viewer=FIRST, body=Body(note="n"),
    )

    assert result.change == _change()
    (ask,) = built
    assert ask.action == "catalog_change"
    assert ask.target == {"id": ITEM, "name": "dcf"}
    assert await ask.details() == {"kind": "publish", **SHOWN.model_dump(mode="json")}
    assert ask.waiting == "approve publishing dcf"
    assert ask.declined == "publishing dcf"
    assert ask.intent["kind"] == "publish"
    assert ask.intent["path"] == {"item_id": ITEM}
    assert ask.intent["query"] == {"draft": "true", "note": "hi"}
    assert ask.intent["body"] == {"note": "n"}
    assert ask.intent["acts_on"] == {
        "org": "org-1",
        "item": ITEM,
        "expected": {"live_version": 1, "draft_version": None},
        "pinned": {"content": "sha256:x"},
    }


@pytest.mark.asyncio
async def test_the_plan_runs_first_as_the_route_read_the_rights_and_again_as_they_stand_after_the_ok(built):
    seen = []

    async def plan(viewer):
        seen.append(viewer)
        return _change()

    result = await catalog.catalog_change(_http(), TOKEN, "live", plan, viewer=FIRST)

    assert seen == [FIRST, AGAIN]
    assert result.viewer is AGAIN


@pytest.mark.asyncio
async def test_a_repeated_query_parameter_keeps_every_value(built):
    await catalog.catalog_change(_http(query="t=1&t=2"), TOKEN, "live", _plan, viewer=FIRST)

    assert built[0].intent["query"] == {"t": ["1", "2"]}


@pytest.mark.asyncio
async def test_a_skill_the_catalog_does_not_hold_yet_has_no_item_to_act_on(built):
    async def plan(viewer):
        return _change(item_id=None, expected={"last_version": 0}, pinned={})

    await catalog.catalog_change(_http(path={}), TOKEN, "publish", plan, viewer=FIRST)

    (ask,) = built
    assert ask.target == {"id": None, "name": "dcf"}
    assert ask.intent["acts_on"] == {
        "org": "org-1", "item": None, "expected": {"last_version": 0}, "pinned": {},
    }


@pytest.mark.asyncio
async def test_a_new_skill_asked_for_in_one_organization_is_a_different_ask_in_another(built):
    """A new skill has no item to bind, so the organization is what keeps an
    OK given in one from publishing in the next one the user joins."""
    async def plan(viewer):
        return _change(item_id=None, expected={"last_version": 0}, pinned={"content": "sha256:x"})

    for org in ("org-1", "org-2"):
        viewer = SimpleNamespace(name="viewer", org_id=org)
        await catalog.catalog_change(_http(path={}), TOKEN, "publish", plan, viewer=viewer)

    assert built[0].digest != built[1].digest


@pytest.mark.asyncio
async def test_what_the_item_holds_or_the_change_pins_is_a_different_ask(built):
    variants = [
        _change(),
        _change(expected={"live_version": 2, "draft_version": None}),
        # An audience widened while the request waits asks again.
        _change(expected={"live_version": 1, "draft_version": None, "audience_org": True}),
        _change(pinned={"content": "sha256:y"}),
        # The same key under each cannot stand in for the other.
        _change(expected={"live_version": 1, "draft_version": None, "content": "sha256:x"}, pinned={}),
    ]
    for change in variants:
        async def plan(viewer, change=change):
            return change

        await catalog.catalog_change(_http(), TOKEN, "publish", plan, viewer=FIRST)

    assert len({ask.digest for ask in built}) == len(variants)


@pytest.mark.asyncio
async def test_what_the_dialog_shows_never_enters_the_digest(built):
    async def other():
        return VersionChange(kind="unpublish", version=3)

    for change in (_change(), _change(describe=other)):
        async def plan(viewer, change=change):
            return change

        await catalog.catalog_change(_http(), TOKEN, "publish", plan, viewer=FIRST)

    assert built[0].digest == built[1].digest


@pytest.mark.asyncio
async def test_the_route_writes_what_the_last_run_of_the_plan_answered(built):
    answers = [_change(expected={"live_version": 1}), _change(expected={"live_version": 2})]

    async def plan(viewer):
        return answers.pop(0)

    result = await catalog.catalog_change(_http(), TOKEN, "live", plan, viewer=FIRST)

    assert result.change.expected == {"live_version": 2}


@pytest.mark.asyncio
async def test_building_the_ask_reads_nothing_the_dialog_shows(built):
    """The description is a download and a diff for a version: the checks
    before and after the OK read the item's state alone."""
    described = []

    async def describe():
        described.append(1)
        return SHOWN

    async def plan(viewer):
        return _change(describe=describe)

    await catalog.catalog_change(_http(), TOKEN, "publish", plan, viewer=FIRST)

    assert described == []
    await built[0].details()
    assert described == [1]


@pytest.mark.asyncio
async def test_a_refusal_of_the_plan_comes_before_any_ask(monkeypatch):
    from src.server.services import cli_approvals as store

    asked = []

    async def ask(*args, **kwargs):
        asked.append(args)

    monkeypatch.setattr(store, "ask", ask)

    async def plan(viewer):
        raise CatalogRefusal(409, "not_live", "dcf has nothing live.")

    with pytest.raises(CatalogRefusal) as refused:
        await catalog.catalog_change(_http(), TOKEN, "unpublish", plan, viewer=FIRST)

    assert refused.value.kind == "not_live"
    assert asked == []
