"""Who may do what in the organization catalog.

An org admin acts on any item; a maintainer on the items they maintain; a
team admin deploys only to the teams they admin; a plain member sees what
is live and nothing else. Every rule here is read-only, so each is checked
on a viewer built the way a request builds one.
"""

from __future__ import annotations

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
