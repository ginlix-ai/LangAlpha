"""Who may do what in the organization catalog.

An org admin acts on any item; a maintainer on the items they maintain; a
team admin deploys only to the teams they admin; a plain member sees what
is live and nothing else. Every rule here is read-only, so each is checked
on a viewer built the way a request builds one.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.server.services.org_catalog import rights
from src.server.services.org_catalog.errors import CatalogRefusal
from tests.unit.server.services.org_catalog._support import item, viewer

ORG_ADMIN = viewer(admin=True, teams=(("t1", "member"), ("t2", "member")))
TEAM_ADMIN = viewer(teams=(("t1", "admin"), ("t2", "member")))
MEMBER = viewer(teams=(("t2", "member"),))
OUTSIDER = viewer()


def _audience(org: bool = False, teams: tuple[str, ...] = ()) -> tuple[bool, frozenset[str]]:
    return (org, frozenset(teams))


def _kind(who, before, after) -> str | None:
    """The refusal's kind for moving the audience, None when allowed."""
    try:
        rights.require_audience_change(who, before, after)
    except CatalogRefusal as refused:
        return refused.kind
    return None


def _refusal(who, before, after) -> CatalogRefusal:
    with pytest.raises(CatalogRefusal) as refused:
        rights.require_audience_change(who, before, after)
    return refused.value


# --- maintaining ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("who", "maintainer", "expected"),
    [
        (ORG_ADMIN, False, True),
        (ORG_ADMIN, True, True),
        (TEAM_ADMIN, False, False),
        (TEAM_ADMIN, True, True),
        (MEMBER, False, False),
        (MEMBER, True, True),
    ],
    ids=["org-admin", "org-admin-maintainer", "team-admin", "team-admin-maintainer", "member", "maintainer"],
)
def test_an_org_admin_or_a_maintainer_may_maintain_and_see_drafts_and_nobody_else(who, maintainer, expected):
    assert rights.may_maintain(who, item(maintainer=maintainer)) is expected


def test_require_maintain_refuses_a_plain_member_with_403_not_maintainer():
    with pytest.raises(CatalogRefusal) as refused:
        rights.require_maintain(MEMBER, item())
    assert (refused.value.status, refused.value.kind) == (403, "not_maintainer")
    rights.require_maintain(MEMBER, item(maintainer=True))


# --- seeing ----------------------------------------------------------------------
# Who an item reaches is SQL, shared with what the agent is delivered: see
# tests/integration/test_174_org_catalog_migration.py.


def test_a_live_item_is_seen_by_every_member():
    live = item(live_version=1)
    assert rights.may_see(MEMBER, live)
    assert rights.may_see(OUTSIDER, live)


def test_a_waiting_item_is_seen_by_its_maintainers_and_by_deployers_only():
    waiting = item(last_version=1)
    assert not rights.may_see(MEMBER, waiting)
    assert rights.may_see(MEMBER, {**waiting, "maintainer": True})
    assert rights.may_see(TEAM_ADMIN, waiting)
    assert rights.may_see(ORG_ADMIN, waiting)


# --- waiting -------------------------------------------------------------------


def test_an_item_with_versions_and_no_audience_is_waiting():
    assert rights.waiting(item(last_version=1))
    assert not rights.waiting(item(last_version=0))


def test_an_item_with_an_audience_waits_only_for_an_open_request():
    covered = item(last_version=1, audience_org=True)
    assert not rights.waiting(covered)
    assert rights.waiting({**covered, "open_request": True})
    assert not rights.waiting(item(last_version=1, audience_team_ids=["t1"]))


# --- the audience --------------------------------------------------------------


def test_a_plain_member_may_not_deploy():
    refused = _refusal(MEMBER, _audience(), _audience(teams=("t2",)))
    assert (refused.status, refused.kind) == (403, "not_deployer")
    assert _kind(OUTSIDER, _audience(), _audience(org=True)) == "not_deployer"


def test_an_org_admin_may_set_the_org_and_any_of_their_teams():
    assert _kind(ORG_ADMIN, _audience(), _audience(org=True)) is None
    assert _kind(ORG_ADMIN, _audience(), _audience(teams=("t1", "t2"))) is None
    assert _kind(ORG_ADMIN, _audience(org=True, teams=("t1",)), _audience()) is None


def test_an_org_admin_may_add_only_teams_their_account_lists():
    refused = _refusal(ORG_ADMIN, _audience(), _audience(teams=("t1", "t9", "t8")))
    assert (refused.status, refused.kind) == (400, "unknown_team")
    assert refused.extra["team_ids"] == ["t8", "t9"]


def test_an_org_admin_may_remove_a_team_their_account_does_not_list():
    assert _kind(ORG_ADMIN, _audience(teams=("t9",)), _audience()) is None


def test_a_team_admin_may_add_and_remove_a_team_they_admin():
    assert _kind(TEAM_ADMIN, _audience(), _audience(teams=("t1",))) is None
    assert _kind(TEAM_ADMIN, _audience(teams=("t1",)), _audience()) is None


def test_a_team_admin_may_not_add_a_team_they_only_belong_to():
    refused = _refusal(TEAM_ADMIN, _audience(), _audience(teams=("t2",)))
    assert refused.status == 403
    assert (refused.kind, refused.extra["team_ids"]) == ("not_team_admin", ["t2"])


def test_a_team_admin_may_not_remove_a_team_they_do_not_admin():
    refused = _refusal(TEAM_ADMIN, _audience(teams=("t1", "t2")), _audience(teams=("t1",)))
    assert (refused.kind, refused.extra["team_ids"]) == ("not_team_admin", ["t2"])


def test_a_team_admin_leaves_the_teams_they_do_not_admin_as_they_were():
    before = _audience(teams=("t2", "t7"))
    assert _kind(TEAM_ADMIN, before, _audience(teams=("t2", "t7", "t1"))) is None


def test_a_team_admin_may_not_change_the_whole_organization():
    for after in (_audience(org=True), _audience(org=False, teams=())):
        before = _audience(org=not after[0])
        refused = _refusal(TEAM_ADMIN, before, after)
        assert (refused.status, refused.kind) == (403, "not_org_admin")


def test_a_team_admin_who_leaves_the_org_alone_is_not_refused_for_it():
    assert _kind(TEAM_ADMIN, _audience(org=True), _audience(org=True, teams=("t1",))) is None


# --- dismissing ------------------------------------------------------------------


def _request(*teams: str, org: bool = False) -> dict:
    return {"org": org, "team_ids": list(teams)}


def test_an_org_admin_dismisses_any_request():
    assert rights.may_dismiss(ORG_ADMIN, _request("t9"))
    assert rights.may_dismiss(ORG_ADMIN, _request(org=True))
    assert rights.may_dismiss(ORG_ADMIN, _request("t1", org=True))


def test_a_team_admin_dismisses_only_a_request_naming_a_team_they_admin():
    assert rights.may_dismiss(TEAM_ADMIN, _request("t2", "t1"))
    assert not rights.may_dismiss(TEAM_ADMIN, _request("t2"))
    assert not rights.may_dismiss(TEAM_ADMIN, _request(org=True)), "a request for the whole org is an org admin's"


def test_a_request_for_the_whole_org_is_an_org_admins_whatever_teams_it_names():
    assert not rights.may_dismiss(TEAM_ADMIN, _request("t1", org=True))


def test_a_plain_member_dismisses_nothing():
    assert not rights.may_dismiss(MEMBER, _request("t2"))


# --- reading a version ------------------------------------------------------------


@pytest.mark.parametrize(
    ("who", "maintainer", "went_live", "expected"),
    [
        (MEMBER, False, True, True),
        (MEMBER, False, False, False),
        (TEAM_ADMIN, False, False, False),
        (MEMBER, True, False, True),
        (ORG_ADMIN, False, False, True),
    ],
    ids=["member-live", "member-never-live", "deployer-never-live", "maintainer", "org-admin"],
)
def test_a_version_never_live_is_read_only_by_those_who_maintain_the_item(who, maintainer, went_live, expected):
    version = {"version": 2, "went_live_at": "2026-12-01" if went_live else None}
    assert rights.may_read_version(who, item(maintainer=maintainer), version) is expected


# --- roles -----------------------------------------------------------------------


def _roles_of(monkeypatch, who, maintains=False):
    monkeypatch.setattr(rights, "viewer_for", AsyncMock(return_value=who))
    held = AsyncMock(return_value=maintains)
    monkeypatch.setattr(rights.db, "maintains_any", held)
    return held


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("who", "maintains", "expected"),
    [
        (ORG_ADMIN, False, {"org_admin"}),
        (TEAM_ADMIN, False, {"team_admin"}),
        (MEMBER, True, {"catalog_maintainer"}),
        (MEMBER, False, set()),
        (viewer(admin=True, teams=(("t1", "admin"),)), True,
         {"org_admin", "team_admin", "catalog_maintainer"}),
    ],
    ids=["org-admin", "team-admin", "maintainer", "member", "all-three"],
)
async def test_roles_are_the_ones_the_user_holds_over_the_catalog(monkeypatch, who, maintains, expected):
    held = _roles_of(monkeypatch, who, maintains)

    result = await rights.roles("u-1")

    assert result == frozenset(expected) and isinstance(result, frozenset)
    held.assert_awaited_once_with("u-1", who.org_id)


@pytest.mark.asyncio
async def test_a_user_outside_the_catalog_holds_no_role(monkeypatch):
    monkeypatch.setattr(rights, "viewer_for", AsyncMock(side_effect=CatalogRefusal(404, "not_found", "Not found")))
    held = AsyncMock()
    monkeypatch.setattr(rights.db, "maintains_any", held)

    assert await rights.roles("u-1") == frozenset()
    held.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [RuntimeError("auth down"), CatalogRefusal(503, "unavailable", "Try again")],
    ids=["error", "refusal-not-404"],
)
async def test_an_account_that_cannot_be_read_raises_for_the_source_to_judge(monkeypatch, failure):
    """The audience source's caller logs it by type and takes it as unknown."""
    monkeypatch.setattr(rights, "viewer_for", AsyncMock(side_effect=failure))

    with pytest.raises(type(failure)):
        await rights.roles("u-1")


@pytest.mark.asyncio
async def test_a_failed_maintainer_lookup_raises(monkeypatch):
    monkeypatch.setattr(rights, "viewer_for", AsyncMock(return_value=ORG_ADMIN))
    monkeypatch.setattr(rights.db, "maintains_any", AsyncMock(side_effect=RuntimeError("db down")))

    with pytest.raises(RuntimeError):
        await rights.roles("u-1")


@pytest.mark.asyncio
@pytest.mark.parametrize(("row", "expected"), [((True,), True), ((False,), False), (None, False)])
async def test_maintaining_any_item_is_one_exists_read(monkeypatch, row, expected):
    cur = MagicMock()
    cur.execute = AsyncMock()
    cur.fetchone = AsyncMock(return_value=row)
    conn = MagicMock()
    conn.cursor.return_value.__aenter__ = AsyncMock(return_value=cur)
    conn.cursor.return_value.__aexit__ = AsyncMock(return_value=False)

    @asynccontextmanager
    async def connection():
        yield conn

    monkeypatch.setattr(rights.db, "get_db_connection", connection)

    assert await rights.db.maintains_any("u-1", "org-1") is expected
    sql, params = cur.execute.await_args.args
    assert "SELECT EXISTS" in sql and params == ("u-1", "org-1")
