"""Whether others may call a person's bots: the organization's rule from the
auth service's account (contract 7) and the owner's own switch
(``services/bots/calling.py``)."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from src.config.models import PolicyLayer
from src.server.services import account
from src.server.services import policy as P
from src.server.services.account_contract import MalformedAccount, parse_account
from src.server.services.bots import calling
from tests.unit.server.policy_standing import standing_under

OWNER = "u-owner"
ORG = {"org": {"id": "org-1", "name": "Acme"}, "features": {"teams": True}}


@pytest.mark.parametrize(
    "sent, allows",
    [
        ({"bots": {"others_may_call": False}}, False),
        ({"bots": {"others_may_call": True}}, True),
        ({"bots": {}}, True),
        ({}, True),
    ],
    ids=["false", "true", "empty", "absent"],
)
def test_the_organizations_rule_is_read_from_its_policy_block(sent, allows):
    parsed = parse_account({**ORG, "policy": sent})
    assert parsed.policy.bots.others_may_call is allows
    assert P.merge(None, parsed.policy).allows(P.BOTS_OTHERS_MAY_CALL) is allows


@pytest.mark.parametrize("value", ["false", 0, None])
def test_a_rule_this_build_cannot_enforce_makes_the_account_unknown(value):
    with pytest.raises(MalformedAccount):
        parse_account({**ORG, "policy": {"bots": {"others_may_call": value}}})
    with pytest.raises(MalformedAccount):
        parse_account({**ORG, "policy": {"bots": {"others_may_call": True, "more": True}}})


def test_the_deployments_layer_narrows_it_as_any_rule():
    denied = PolicyLayer.model_validate({"bots": {"others_may_call": False}})
    merged = P.merge(denied, None)
    assert not merged.allows(P.BOTS_OTHERS_MAY_CALL)
    assert merged.set_by(P.BOTS_OTHERS_MAY_CALL) == "deployment"
    # Not in the body, as it only matters with bots in shared workspaces; a
    # client reads it off ``set_by`` while it restricts.
    body = merged.for_client()
    assert "bots" not in body and body["set_by"][P.BOTS_OTHERS_MAY_CALL] == "deployment"
    assert P.BOTS_OTHERS_MAY_CALL not in P.merge(None, None).for_client()["set_by"]


def _switch(value):
    prefs = {"other_preference": {} if value is None else {calling.OWN_SWITCH: value}}
    return patch.object(calling, "get_user_preferences", AsyncMock(return_value=prefs))


def _policy(others_may_call: bool) -> P.Policy:
    return P.merge(None, PolicyLayer.model_validate({"bots": {"others_may_call": others_may_call}}))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "org, own, allowed",
    [
        (False, True, False),
        (True, None, False),
        (True, False, False),
        (True, "yes", False),
        (True, True, True),
    ],
    ids=["org-false-wins", "owner-unset-is-off", "owner-off", "owner-not-a-bool", "both-on"],
)
async def test_others_may_call_while_the_org_allows_and_the_owner_opts_in(org, own, allowed):
    with _switch(own), standing_under(_policy(org)):
        assert await calling.others_may_call(OWNER) is allowed


@pytest.mark.asyncio
async def test_a_refusal_can_name_the_rule_that_blocks():
    with standing_under(_policy(False)):
        assert await calling.denied_by(OWNER) == "organization"
    with standing_under(P.merge(PolicyLayer.model_validate({"bots": {"others_may_call": False}}), None)):
        assert await calling.denied_by(OWNER) == "deployment"
    for policy in (_policy(True), None):
        with standing_under(policy):
            assert await calling.denied_by(OWNER) is None


@pytest.mark.asyncio
async def test_an_owner_who_never_turned_it_on_is_not_asked_of_the_auth_service():
    with _switch(None), standing_under(_policy(True)) as read:
        assert not await calling.others_may_call(OWNER)
    read.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_unknown_account_lets_nobody_else_call_or_retries_a_job():
    with _switch(True), standing_under(None):
        assert not await calling.others_may_call(OWNER)
        with pytest.raises(account.AccountUnknown):
            await calling.others_may_call(OWNER, unknown_raises=True)


@pytest.mark.asyncio
async def test_a_switch_that_cannot_be_read_lets_nobody_else_call():
    failing = AsyncMock(side_effect=RuntimeError("db down"))
    with patch.object(calling, "get_user_preferences", failing), standing_under(_policy(True)):
        assert not await calling.others_may_call(OWNER)


@pytest.mark.asyncio
async def test_a_switch_that_cannot_be_read_retries_a_job_rather_than_drop_its_call():
    """A delivery asks with ``unknown_raises``: an outage of the preferences
    read retries the call, never drops it as one its owner turned off."""
    failing = AsyncMock(side_effect=RuntimeError("db down"))
    with patch.object(calling, "get_user_preferences", failing), standing_under(_policy(True)):
        with pytest.raises(RuntimeError):
            await calling.own_switch_on(OWNER, unknown_raises=True)
        with pytest.raises(RuntimeError):
            await calling.others_may_call(OWNER, unknown_raises=True)


@pytest.mark.asyncio
async def test_owners_allowing_asks_each_owner_once():
    asked = AsyncMock(side_effect=lambda owner: owner == "u-yes")
    with patch.object(calling, "others_may_call", asked):
        assert await calling.owners_allowing(["u-yes", "u-no", "u-yes"]) == {"u-yes"}
    assert sorted(c.args[0] for c in asked.await_args_list) == ["u-no", "u-yes"]


@pytest.mark.asyncio
async def test_the_workspaces_bots_say_which_the_viewer_may_call():
    """Their own always; another's while its owner lets others call it.
    Only the other owners are asked."""
    from types import SimpleNamespace

    from src.server.services.bots import seats

    found = [
        {"bot_id": "b-mine", "owner_id": "u-me", "mine": True},
        {"bot_id": "b-open", "owner_id": "u-open", "mine": False},
        {"bot_id": "b-shut", "owner_id": "u-shut", "mine": False},
    ]
    shared = SimpleNamespace(workspace_id="w-1", row=SimpleNamespace(member_bots=True))
    asked = AsyncMock(return_value=frozenset({"u-open"}))
    rule = AsyncMock(return_value="organization")
    with (
        patch.object(seats, "_reached_shared", AsyncMock(return_value=shared)),
        patch.object(seats, "seated_bots", AsyncMock(return_value=found)),
        patch.object(seats.calling, "owners_allowing", asked),
        patch.object(seats.calling, "denied_by", rule),
    ):
        allowed, bots = await seats.workspace_bots("u-me", "w-1")
    assert allowed
    assert {b["bot_id"]: b["callable"] for b in bots} == {
        "b-mine": True, "b-open": True, "b-shut": False,
    }
    assert sorted(asked.await_args.args[0]) == ["u-open", "u-shut"]
    # Why, on the closed one alone, read once off the viewer's account.
    assert {b["bot_id"]: b["denied_by"] for b in bots} == {
        "b-mine": None, "b-open": None, "b-shut": "organization",
    }
    rule.assert_awaited_once_with("u-me")
