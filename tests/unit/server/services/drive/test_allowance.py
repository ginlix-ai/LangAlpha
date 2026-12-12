"""The Drive allowance a person gets: the account service's number when it
gives one, the deployment's config otherwise, and the database's own cap
whenever the database holds the bytes. Verified live first against a stubbed
validate answer; the numbers here are made up."""

from __future__ import annotations

from unittest.mock import AsyncMock

import httpx
import pytest

from src.config.models import DriveConfig
from src.server.services import membership
from src.server.services.drive import service as drive
from tests.unit.server.services.drive.conftest import personal, team
from tests.unit.server.services.test_account_contract import _Auth, _Cache, _deployment

pytestmark = pytest.mark.asyncio

MIB = 1024 * 1024
OWN = personal("u")
TEAM = team()


def _answer(**extra):
    return {"valid": True, "access_tier": 2, "plan_display_name": "Any", **extra}


async def _given(*answers, door=False) -> list[int | None]:
    """What ``drive_allowance`` reads after each answer, asked fresh."""
    cache, seen = _Cache(), []
    with _deployment(cache, _Auth(*answers), door=door):
        for _ in answers:
            await membership.read_membership("u", refresh=True)
            seen.append(await membership.drive_allowance("u"))
    return seen


@pytest.mark.parametrize("door", [False, True])
async def test_the_number_rides_the_membership(door):
    assert await _given(
        _answer(drive_max_bytes=7 * MIB),
        _answer(drive_max_bytes=-1),
        _answer(),
        door=door,
    ) == [7 * MIB, -1, None]


@pytest.mark.parametrize("sent", ["7", 7.5, True, -2, None, {"bytes": 1}])
async def test_a_number_that_does_not_read_as_one_is_no_answer(sent):
    assert await _given(_answer(drive_max_bytes=sent)) == [None]


async def test_the_last_answer_stands_in_while_the_account_service_is_down():
    cache = _Cache()
    with _deployment(cache, _Auth(_answer(drive_max_bytes=3 * MIB), httpx.ConnectError("down")), door=False):
        assert await membership.drive_allowance("u") == 3 * MIB
        await membership.read_membership("u", refresh=True)
        assert await membership.drive_allowance("u") == 3 * MIB


async def test_without_an_account_service_nothing_is_asked(monkeypatch):
    monkeypatch.setattr("src.server.services.platform_client.HOST_MODE", "oss")
    assert await membership.drive_allowance("u") is None


def _deployment_with(monkeypatch, given, *, store=True, **cfg):
    monkeypatch.setattr(drive, "_config", lambda: DriveConfig(**cfg))
    monkeypatch.setattr(drive, "is_storage_enabled", lambda: store)
    monkeypatch.setattr(drive, "multipart_enabled", lambda: store)

    async def drive_allowance(user_id):
        return given

    monkeypatch.setattr(drive.membership, "drive_allowance", drive_allowance)


@pytest.mark.parametrize(
    ("given", "store", "cap"),
    [
        (None, True, 64 * MIB),  # no number: the config
        (8 * MIB, True, 8 * MIB),  # the account service's number
        (-1, True, None),  # no cap on bytes
        (-1, False, 32 * MIB),  # the database holds the bytes: its cap wins
        (8 * MIB, False, 32 * MIB),
    ],
)
async def test_whose_number_caps_the_space(monkeypatch, given, store, cap):
    _deployment_with(
        monkeypatch, given, store=store, max_space_bytes=64 * MIB, max_space_bytes_in_database=32 * MIB
    )
    assert await drive.allowance("u") == cap


async def test_no_cap_on_bytes_leaves_files_to_the_store_and_the_trash_to_its_days(monkeypatch):
    _deployment_with(monkeypatch, -1, max_space_bytes=64 * MIB)
    limits = await drive.limits(OWN)
    assert (limits.max_space_bytes, limits.max_trash_bytes) == (None, None)
    assert limits.max_file_bytes == 5 * 1024**4  # the store's own object limit


async def test_the_trash_bound_follows_the_persons_number(monkeypatch):
    _deployment_with(monkeypatch, 8 * MIB, max_space_bytes=64 * MIB, trash_max_ratio=0.5)
    assert (await drive.limits(OWN)).max_trash_bytes == 4 * MIB


def _organization(monkeypatch, live: dict[str, int], *, store=True, **cfg):
    """An organization whose spaces keep ``live`` bytes by space id; asking
    the account service about anyone fails the test, since a shared space
    has no person whose allowance it takes."""
    _deployment_with(monkeypatch, None, store=store, **cfg)

    async def asked(user_id):
        raise AssertionError(f"asked about {user_id}")

    async def org_bytes(org_id):
        assert org_id == "o1"
        return dict(live)

    monkeypatch.setattr(drive.membership, "drive_allowance", asked)
    monkeypatch.setattr(drive.space_rows, "org_bytes", org_bytes)


async def test_a_shared_space_has_what_the_organizations_other_spaces_leave(monkeypatch):
    _organization(
        monkeypatch,
        {TEAM.space_id: 10 * MIB, "org-space": 30 * MIB, "other-team": 20 * MIB},
        max_organization_bytes=100 * MIB,
        trash_max_ratio=0.5,
    )
    limits = await drive.limits(TEAM)
    assert limits.max_space_bytes == 50 * MIB  # 100 less the others' 50
    assert limits.max_trash_bytes == 50 * MIB  # half the allowance
    assert limits.max_file_bytes == 100 * MIB


async def test_each_shared_space_has_a_trash_bound_of_its_own(monkeypatch):
    """A bound shared across spaces would let one space's deletes purge
    another's trash, so nothing the others keep lowers it, however full."""
    _organization(
        monkeypatch, {"org-space": 90 * MIB}, max_organization_bytes=100 * MIB, trash_max_ratio=0.5
    )
    limits = await drive.limits(TEAM)
    assert (limits.max_space_bytes, limits.max_trash_bytes) == (10 * MIB, 50 * MIB)


async def test_a_full_organization_leaves_no_room_and_never_less(monkeypatch):
    _organization(monkeypatch, {"org-space": 90 * MIB}, max_organization_bytes=64 * MIB)
    assert (await drive.limits(TEAM)).max_space_bytes == 0


def _counts(live: int):
    async def usage(space_id):
        return live, 0, 1

    return usage


async def test_a_shared_spaces_usage_counts_the_whole_organization(monkeypatch):
    _organization(
        monkeypatch, {TEAM.space_id: 10 * MIB, "org-space": 30 * MIB}, max_organization_bytes=100 * MIB
    )
    monkeypatch.setattr(drive.reads, "usage", _counts(12 * MIB))  # saved since the limits were read
    seen = await drive.usage(TEAM)
    assert (seen.bytes, seen.max_bytes, seen.pool_bytes) == (12 * MIB, 100 * MIB, 42 * MIB)


async def test_without_object_storage_each_shared_space_keeps_the_databases_cap(monkeypatch):
    _organization(monkeypatch, {"org-space": 90 * MIB}, store=False, max_space_bytes_in_database=32 * MIB)
    monkeypatch.setattr(drive.reads, "usage", _counts(MIB))
    limits = await drive.limits(TEAM)
    seen = await drive.usage(TEAM, limits)
    assert limits.max_space_bytes == 32 * MIB
    assert (seen.max_bytes, seen.pool_bytes) == (32 * MIB, None)


async def test_a_personal_space_has_no_pool(monkeypatch):
    _deployment_with(monkeypatch, 8 * MIB)
    monkeypatch.setattr(drive.reads, "usage", _counts(MIB))
    seen = await drive.usage(OWN)
    assert (seen.max_bytes, seen.pool_bytes) == (8 * MIB, None)


async def test_a_shared_spaces_bytes_are_its_own():
    assert TEAM.bytes_owner == f"drive-space-{TEAM.space_id}"
    assert OWN.bytes_owner == "u"


async def test_a_listing_reads_the_organizations_bytes_once(monkeypatch):
    """Every shared space of the listing counts against the same total, so
    it is read once for them all, and every space's counts and cursor in
    one read besides."""
    beta = team("t2", "Beta", space_id="33333333-3333-4333-8333-333333333333")
    _organization(
        monkeypatch, {TEAM.space_id: 10 * MIB, beta.space_id: 20 * MIB},
        max_organization_bytes=100 * MIB, max_space_bytes=64 * MIB,
    )
    read = []
    org_bytes = drive.space_rows.org_bytes

    async def counted(org_id):
        read.append(org_id)
        return await org_bytes(org_id)

    async def spaces(user_id, listing="files"):
        return [OWN, TEAM, beta]

    asked = []

    async def usages_and_cursors(space_ids):
        asked.append(space_ids)
        return {
            OWN.space_id: (MIB, 2, 3, 7),
            TEAM.space_id: (10 * MIB, 0, 1, 8),
            beta.space_id: (20 * MIB, 0, 1, 9),
        }

    async def one_at_a_time(space_id):
        raise AssertionError("read one space at a time")

    monkeypatch.setattr(drive.space_rows, "org_bytes", counted)
    monkeypatch.setattr(drive.membership, "drive_allowance", _given_none)
    monkeypatch.setattr(drive, "spaces", spaces)
    monkeypatch.setattr(drive, "require", AsyncMock())
    monkeypatch.setattr(drive.reads, "usages_and_cursors", usages_and_cursors)
    monkeypatch.setattr(drive.reads, "usage", one_at_a_time)
    monkeypatch.setattr(drive.reads, "cursor", one_at_a_time)
    listed = await drive.listed("u")
    assert [(s, u.bytes, u.max_bytes, u.pool_bytes, c) for s, u, c in listed] == [
        (OWN, MIB, 64 * MIB, None, 7),
        (TEAM, 10 * MIB, 100 * MIB, 30 * MIB, 8),
        (beta, 20 * MIB, 100 * MIB, 30 * MIB, 9),
    ]
    assert (listed[0][1].trash_bytes, listed[0][1].entries) == (2, 3)
    assert read == ["o1"]
    assert asked == [[OWN.space_id, TEAM.space_id, beta.space_id]]


async def test_a_listing_answers_what_a_space_read_alone_answers(monkeypatch):
    """``listed`` reads every space at once; each answer is the one
    ``usage`` and ``cursor`` give for that space alone."""
    _organization(monkeypatch, {TEAM.space_id: 10 * MIB, "org-space": 30 * MIB},
                  max_organization_bytes=100 * MIB, max_space_bytes=64 * MIB)
    monkeypatch.setattr(drive.membership, "drive_allowance", _given_none)
    rows = {OWN.space_id: (MIB, 2, 3, 7), TEAM.space_id: (10 * MIB, 4, 5, 8)}

    async def spaces(user_id, listing="files"):
        return [OWN, TEAM]

    async def usages_and_cursors(space_ids):
        return rows

    async def usage(space_id):
        return rows[space_id][:3]

    async def cursor(space_id):
        return rows[space_id][3]

    monkeypatch.setattr(drive, "spaces", spaces)
    monkeypatch.setattr(drive, "require", AsyncMock())
    monkeypatch.setattr(drive.reads, "usages_and_cursors", usages_and_cursors)
    monkeypatch.setattr(drive.reads, "usage", usage)
    monkeypatch.setattr(drive.reads, "cursor", cursor)
    alone = [(s, await drive.usage(s), await drive.cursor(s)) for s in (OWN, TEAM)]
    assert await drive.listed("u") == alone


async def _given_none(user_id):
    return None
