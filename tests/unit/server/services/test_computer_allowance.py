"""What a user's computers add up to, as reported to the platform."""

from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from harness.config.core import E2BConfig, ResourceTier
from src.server.database.shared_workspaces import HOLDER_PREFIX
from src.server.services import computer_allowance as allowance

LIMITS = {"vcpu": 4, "memory_gib": 8, "disk_gib": 50, "can_grow": True}
SETTINGS = E2BConfig()


def row(computer_id, tier, status, kind="e2b"):
    return {"computer_id": computer_id, "resource_tier": tier, "status": status, "kind": kind}


ROWS = [
    row("a", "performance", "running"),       # 2 vCPU, 4 GiB, 10 GiB
    row("b", "c1-m3-d15", "stopped"),
    row("c", "standard", "running", "ssh"),   # Its owner's machine counts nowhere.
]


@pytest.fixture
def platform():
    """The platform's answer, and the calls it got."""
    validate = AsyncMock(return_value={"quota": {"allowed": True, "allowance": LIMITS}})
    with (
        patch.object(allowance.platform_client, "platform_gating_active", return_value=True),
        patch.object(allowance.platform_client, "call_validate", validate),
        patch.object(allowance, "owner_flags", AsyncMock(return_value={"computer_sizes": True})) as gate,
        patch.object(allowance, "get_computers_for_user", AsyncMock(return_value=ROWS)),
    ):
        validate.gate = gate
        yield validate


def asked(validate):
    return validate.await_args.kwargs["computer_totals"]


async def admit(size, computer=None):
    return await allowance.admit("u", lambda _row: SETTINGS, size, computer=computer)


OWN = ResourceTier(cpu=4, memory=6, disk=30)
OWNED = {"kind": "e2b", "user_id": "u"}


@pytest.mark.asyncio
@pytest.mark.parametrize("size, computer, totals", [
    # A new one counts beside every other, the stopped one too.
    (OWN, None, {"starting": True, "vcpu": 7, "memory_gib": 13, "disk_gib": 55}),
    # One that changes gives up what it has for what it takes, running or not.
    # Growing one that runs takes credits, as a start does.
    (OWN, ROWS[0], {"starting": True, "vcpu": 5, "memory_gib": 9, "disk_gib": 45}),
    (OWN, ROWS[1], {"starting": False, "vcpu": 6, "memory_gib": 10, "disk_gib": 40}),
    # What gets smaller or stays is not judged.
    (ResourceTier(cpu=1, memory=4, disk=20), ROWS[0], {"starting": False, "disk_gib": 35}),
])
async def test_the_totals_a_change_comes_to(platform, size, computer, totals):
    assert await admit(size, computer) is True
    assert asked(platform) == totals


@pytest.mark.asyncio
@pytest.mark.parametrize("sizes_their_own", [True, False])
async def test_a_start_reports_no_total_whoever_starts_it(platform, sizes_their_own):
    """So nothing someone has is refused for its size or for what else runs."""
    platform.gate.return_value = {"computer_sizes": sizes_their_own}
    await allowance.admit_start(OWNED)
    assert asked(platform) == {"starting": True}


@pytest.mark.asyncio
@pytest.mark.parametrize("computer", [
    {"kind": "ssh", "user_id": "u"}, {"kind": "e2b", "user_id": f"{HOLDER_PREFIX}1"},
])
async def test_a_start_that_costs_its_owner_nothing_asks_nothing(platform, computer):
    await allowance.admit_start(computer)
    platform.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_start_is_refused_only_where_the_platform_says_so(platform):
    platform.return_value = {"quota": {
        "allowed": False, "limit_type": "computer_credit_limit", "message": "No credits.",
        "allowance": LIMITS,
    }}
    with pytest.raises(HTTPException) as refused:
        await allowance.admit_start(OWNED)
    assert (refused.value.status_code, refused.value.detail["type"]) == (429, "computer_credit_limit")
    platform.return_value = None
    await allowance.admit_start(OWNED)


@pytest.mark.asyncio
async def test_a_refusal_carries_the_platforms_words(platform):
    platform.return_value = {"quota": {
        "allowed": False, "limit_type": "computer_size_limit", "message": "Too much.",
        "allowance": LIMITS,
    }}
    with pytest.raises(HTTPException) as refused:
        await admit(OWN)
    assert refused.value.status_code == 429
    assert refused.value.detail == {
        "message": "Too much.", "type": "computer_size_limit", "remaining": 0}
    assert await allowance.outgrown("u", OWN) is True


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [None, {"quota": None}, {"quota": {"allowed": True}}])
async def test_no_verdict_leaves_it_to_the_older_checks(platform, answer):
    platform.return_value = answer
    assert await admit(OWN) is False
    assert await allowance.outgrown("u", OWN) is None
    assert await allowance.limits("u") is None


@pytest.mark.asyncio
async def test_a_move_reads_each_size_by_the_provider_it_is_on(platform):
    """A size's name can stand for other numbers where the computer goes."""
    small = E2BConfig(resource_tiers={
        **SETTINGS.resource_tiers, "performance": ResourceTier(cpu=1, memory=2, disk=5)})
    await allowance.assert_size_allowed(
        "u", lambda c: SETTINGS if c["kind"] == "daytona_v2" else small, "performance",
        computer=ROWS[0], kind="daytona_v2",
    )
    # Beside b's 1 vCPU, 3 and 15 GiB, read by the smaller numbers' provider.
    assert asked(platform) == {"starting": True, "vcpu": 3, "memory_gib": 7, "disk_gib": 25}


@pytest.mark.asyncio
async def test_a_user_without_the_feature_is_never_asked_about(platform):
    platform.gate.return_value = {"computer_sizes": False}
    assert await allowance.applies("u") is False
    assert await admit(OWN) is False
    assert await allowance.limits("u") is None
    platform.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("read", [{"return_value": None}, {"side_effect": RuntimeError("down")}])
async def test_who_it_applies_to_is_unknown_while_that_cannot_be_read(platform, read):
    platform.gate.configure_mock(**read)
    assert await allowance.applies("u") is None
    assert await admit(OWN) is False
    platform.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_caller_holding_a_connection_brings_the_answer(platform):
    assert await allowance.admit("u", lambda _: SETTINGS, OWN, held_to_totals=True) is True
    assert await allowance.admit("u", lambda _: SETTINGS, OWN, held_to_totals=False) is False
    platform.gate.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_size_no_plan_opens_by_name_needs_an_answer(platform):
    """Without the totals' verdict a move falls back to the named sizes, and
    one larger than all of them is not theirs to allow."""
    platform.return_value = None
    named = AsyncMock()
    with patch("src.server.dependencies.usage_limits.assert_spec_allowed", named):
        def move(tier):
            return allowance.assert_size_allowed(
                "u", lambda _: SETTINGS, tier, computer=ROWS[0])

        await move("c4-m6-d10")
        assert named.await_args.args == ("u", "xlarge")
        assert named.await_args.kwargs["current_tier"] == "performance"
        named.reset_mock()
        # By its CPU, and by its disk alone.
        for larger in ("c8-m8-d10", "c1-m2-d200"):
            with pytest.raises(HTTPException) as refused:
                await move(larger)
            assert refused.value.status_code == 503
        named.assert_not_awaited()
        with patch.object(allowance.platform_client, "platform_gating_active", return_value=False):
            allowance.refuse_outsized(SETTINGS, ResourceTier(cpu=8, memory=8, disk=30))
