"""The organization catalog's routes: who reaches them, and the console.

An active member of an organization with ``org_library`` on is in the
catalog; anyone else is answered 404 as for a route that does not exist. The
platform console lists and removes the organization's skills through the two
``/api/v1/org-library/service`` routes, which take a service caller and keep
the shape the console parses (the platform's ``org_library.parse_page``). The
rows are the database's business; here the database layer is stood in for.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.server.app import org_catalog as route
from src.server.services.account import Standing
from src.server.services.account_contract import Account, Org
from src.server.services.org_catalog import views
from src.server.services.org_catalog.errors import CatalogRefusal, not_found
from src.server.utils.api import get_current_user_id

USER = "member-1"
ORG = "org-a"
TOKEN = "service-secret"
ITEM = "99999999-2222-4333-8444-555555555555"
SERVICE = {"X-Service-Token": TOKEN}
_AT = datetime(2026, 11, 1, tzinfo=timezone.utc)


def _live_row(**overrides) -> dict:
    """A row of ``database.org_catalog.live_page``."""
    row = {
        "item_id": ITEM,
        "kind": "skill",
        "name": "dcf",
        "updated_at": _AT,
        "description": "Discounted cash flow",
        "audience_org": False,
        "audience_teams": True,
        "publisher_id": USER,
        "publisher_name": "Mia",
        "published_at": _AT,
    }
    row.update(overrides)
    return row


def _item_row(**overrides) -> dict:
    """A row of ``database.org_catalog.list_items``."""
    row = {
        "item_id": ITEM, "org_id": ORG, "kind": "skill", "name": "dcf", "description": "d",
        "live_version": 1, "draft_version": None, "last_version": 1,
        "audience_org": True, "audience_team_ids": [], "audience_team_names": {},
        "live_note": None, "live_published_at": _AT, "updated_at": _AT, "open_request": False,
        "maintainer": False, "reaches_me": True, "shadows_own": False,
    }
    row.update(overrides)
    return row


@pytest.fixture
def state(monkeypatch):
    """The caller's account and the catalog flag, set to the allowed case."""
    s = SimpleNamespace(account=Account(org=Org(ORG, "Acme")), flag=True)

    async def read_standing(user_id, **_):
        if s.account is None:
            return Standing(None, None)
        return Standing(s.account, s.account)

    async def feature(user_id, key, account):
        assert key == "org_library"
        return s.flag

    monkeypatch.setattr("src.server.services.membership.teams_door_open", lambda: True)
    monkeypatch.setattr("src.server.services.account.read_standing", read_standing)
    monkeypatch.setattr("src.server.services.account.deployment_policy", lambda: None)
    monkeypatch.setattr("src.server.services.features.feature_enabled_for_account", feature)
    return s


@pytest.fixture
def db(monkeypatch):
    calls = SimpleNamespace(
        live_page=AsyncMock(return_value=([_live_row()], None)),
        list_items=AsyncMock(return_value=[_item_row()]),
        take_down=AsyncMock(),
    )
    monkeypatch.setattr(views.db, "live_page", calls.live_page)
    monkeypatch.setattr(views.db, "list_items", calls.list_items)
    monkeypatch.setattr(route.versions, "take_down", calls.take_down)
    return calls


@pytest.fixture
def client(monkeypatch):
    """A session of ``USER``: the routes read their caller through the
    principal, which reads a session where this stands in, and keeps its own
    gate (a suspended account) after it."""

    async def session_user(request, credentials):
        return USER

    monkeypatch.setattr("src.server.dependencies.principal.get_user_id_any_state", session_user)
    app = FastAPI()
    app.include_router(route.router)
    app.include_router(route.console_router)
    with patch("src.server.utils.api._SERVICE_TOKEN", TOKEN):
        yield TestClient(app)


# --- who reaches the catalog -------------------------------------------------------


# A suspended account is refused 403 by the principal's own gate, which
# answers before the catalog is asked.
@pytest.mark.parametrize(
    ("account", "flag", "status"),
    [
        (Account(org=Org(ORG, "Acme")), True, 200),
        (Account(), True, 404),
        (Account(org=Org(ORG, "Acme", suspended=True)), True, 403),
        (Account(org=Org(ORG, "Acme")), False, 404),
        (None, True, 503),
    ],
    ids=["member", "personal", "suspended", "not-granted", "unreadable"],
)
def test_the_catalog_is_on_for_an_active_member_granted_it(client, state, db, account, flag, status):
    state.account, state.flag = account, flag

    response = client.get("/api/v1/org-catalog/items")

    assert response.status_code == status
    if status == 200:
        assert [i["name"] for i in response.json()["items"]] == ["dcf"]
        db.list_items.assert_awaited_once()
        assert db.list_items.await_args.args == (ORG,)
        assert db.list_items.await_args.kwargs["user_id"] == USER
    else:
        db.list_items.assert_not_awaited()


def test_a_non_member_asking_for_one_item_is_answered_404_too(client, state, db):
    state.account = Account()
    assert client.get(f"/api/v1/org-catalog/items/{ITEM}").status_code == 404


def test_a_waiting_item_is_hidden_from_a_plain_member_in_the_listing(client, state, db):
    db.list_items.return_value = [_item_row(live_version=None, audience_org=False)]

    assert client.get("/api/v1/org-catalog/items").json()["items"] == []


# --- the console ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "headers",
    [{}, {"Authorization": "Bearer a-session"}, {"X-Service-Token": TOKEN, "X-User-Id": "u1"}],
    ids=["nobody", "a-user", "service-for-a-user"],
)
def test_only_a_service_caller_reaches_the_console_routes(client, db, headers):
    listed = client.get(f"/api/v1/org-library/service?org_id={ORG}", headers=headers)
    removed = client.delete(
        f"/api/v1/org-library/service/{ITEM}?org_id={ORG}&actor_id=a", headers=headers
    )

    assert (listed.status_code, removed.status_code) == (401, 401)
    db.live_page.assert_not_awaited()
    db.take_down.assert_not_awaited()


def test_a_console_item_is_what_the_platform_console_parses(client, db):
    """The console refuses a page whose item lacks any of these, so the shape
    is a contract; it was the library's and the catalog keeps it."""
    page = client.get(f"/api/v1/org-library/service?org_id={ORG}", headers=SERVICE).json()

    assert set(page) == {"items", "next_cursor"}
    (item,) = page["items"]
    assert str(uuid.UUID(item["item_id"])) == item["item_id"]
    assert isinstance(item["kind"], str) and 0 < len(item["kind"]) <= 32
    assert item["listed"] is True
    for key in ("title", "publisher_id"):
        assert isinstance(item[key], str)
    for key in ("summary", "publisher_name", "skill_name", "audience"):
        assert item[key] is None or isinstance(item[key], str)
    for key in ("published_at", "updated_at"):
        datetime.fromisoformat(item[key])
    assert (item["kind"], item["title"], item["skill_name"]) == ("skill", "dcf", "dcf")
    assert (item["publisher_id"], item["publisher_name"]) == (USER, "Mia")
    assert item["summary"] == "Discounted cash flow"
    assert item["audience"] == "teams"
    db.live_page.assert_awaited_once()
    assert db.live_page.await_args.args == (ORG,)


def test_a_thread_or_file_filter_answers_an_empty_page_without_reading(client, db):
    for kind in ("thread", "file"):
        retired = client.get(f"/api/v1/org-library/service?org_id={ORG}&kind={kind}", headers=SERVICE)
        assert retired.status_code == 200
        assert retired.json() == {"items": [], "next_cursor": None}
    db.live_page.assert_not_awaited()


def test_a_skill_filter_lists_like_no_filter(client, db):
    response = client.get(f"/api/v1/org-library/service?org_id={ORG}&kind=skill", headers=SERVICE)
    assert response.status_code == 200 and len(response.json()["items"]) == 1


def test_a_bad_cursor_is_400(client, db):
    db.live_page.side_effect = ValueError("cursor")
    response = client.get(f"/api/v1/org-library/service?org_id={ORG}&cursor=x", headers=SERVICE)
    assert response.status_code == 400


def test_the_console_listing_passes_the_cursor_and_limit_through(client, db):
    db.live_page.return_value = ([_live_row()], "next-1")

    page = client.get(
        f"/api/v1/org-library/service?org_id={ORG}&cursor=c-1&limit=7", headers=SERVICE
    ).json()

    assert page["next_cursor"] == "next-1"
    assert db.live_page.await_args.kwargs == {"cursor": "c-1", "limit": 7}


def test_the_console_takes_an_item_down_as_the_actor_it_names(client, db):
    done = client.delete(
        f"/api/v1/org-library/service/{ITEM}?org_id={ORG}&actor_id=admin-1", headers=SERVICE
    )

    assert done.status_code == 204
    db.take_down.assert_awaited_once_with(ORG, ITEM, "admin-1")


def test_the_console_takedown_of_another_organizations_item_is_404(client, db):
    db.take_down.side_effect = not_found()

    gone = client.delete(
        f"/api/v1/org-library/service/{ITEM}?org_id=org-b&actor_id=admin-1", headers=SERVICE
    )

    assert (gone.status_code, gone.json()) == (404, {"detail": "Not found"})
    assert db.take_down.await_args.args == ("org-b", ITEM, "admin-1")


# --- refusals ------------------------------------------------------------------------


def test_a_refusal_answers_its_kind_message_and_details(client, state, monkeypatch):
    refused = CatalogRefusal(409, "changed", "A newer version was published.", last_version=3)
    monkeypatch.setattr(route.versions, "make_live", AsyncMock(side_effect=refused))

    response = client.post(f"/api/v1/org-catalog/items/{ITEM}/live", json={"version": 2})

    assert response.status_code == 409
    assert response.json()["detail"] == {
        "type": "changed", "message": "A newer version was published.", "last_version": 3,
    }


def test_the_version_verbs_carry_what_the_page_showed(client, state, monkeypatch):
    make_live, unpublish, discard = AsyncMock(), AsyncMock(), AsyncMock()
    monkeypatch.setattr(route.versions, "make_live", make_live)
    monkeypatch.setattr(route.versions, "unpublish", unpublish)
    monkeypatch.setattr(route.versions, "discard_draft", discard)
    # The answer after the write is not what this checks.
    monkeypatch.setattr(route.views, "detail", AsyncMock(side_effect=not_found()))
    base = f"/api/v1/org-catalog/items/{ITEM}"

    client.post(f"{base}/live", json={"version": 4, "expected": {"live_version": 2, "draft_version": 4}})
    client.post(f"{base}/unpublish?version=2")
    client.delete(f"{base}/draft?version=4")

    assert make_live.await_args.kwargs == {"expected": {"live_version": 2, "draft_version": 4}}
    assert unpublish.await_args.kwargs == {"expected": {"live_version": 2}}
    assert discard.await_args.kwargs == {"expected": {"draft_version": 4}}

    # A client that sends none expects nothing.
    client.post(f"{base}/unpublish")
    client.delete(f"{base}/draft")
    assert unpublish.await_args.kwargs == discard.await_args.kwargs == {"expected": None}


def test_an_audience_save_carries_the_audience_it_started_from(client, state, monkeypatch):
    refused = CatalogRefusal(409, "audience_changed", "This skill changed since you looked.")
    set_audience = AsyncMock(side_effect=refused)
    monkeypatch.setattr(route.audience, "set_audience", set_audience)

    response = client.put(
        f"/api/v1/org-catalog/items/{ITEM}/audience",
        json={"org": True, "team_ids": [], "expected": {"org": False, "team_ids": ["t2", "t1"]}},
    )

    assert response.status_code == 409
    assert response.json()["detail"]["type"] == "audience_changed"
    assert set_audience.await_args.args[1:] == (ITEM, True, [])
    assert set_audience.await_args.kwargs == {
        "expected": {"audience_org": False, "audience_team_ids": ["t2", "t1"]}
    }


def test_an_audience_save_without_expected_expects_nothing(client, state, monkeypatch):
    set_audience = AsyncMock()
    monkeypatch.setattr(route.audience, "set_audience", set_audience)
    monkeypatch.setattr(route.views, "detail", AsyncMock(side_effect=not_found()))

    client.put(f"/api/v1/org-catalog/items/{ITEM}/audience", json={"org": True})

    assert set_audience.await_args.kwargs == {"expected": None}


def test_a_maintainer_who_removed_themselves_out_of_sight_is_answered_204(client, state, monkeypatch):
    remove = AsyncMock()
    monkeypatch.setattr(route.maintainers, "remove", remove)
    monkeypatch.setattr(route.views, "detail", AsyncMock(side_effect=not_found()))

    response = client.delete(f"/api/v1/org-catalog/items/{ITEM}/maintainers/{USER}")

    assert response.status_code == 204
    remove.assert_awaited_once()


def test_a_blank_note_on_an_archive_is_refused_before_anything_is_read(client, state, monkeypatch):
    read = AsyncMock()
    monkeypatch.setattr(route.publish, "from_archive", read)

    response = client.post(
        "/api/v1/org-catalog/publish-archive",
        data={"note": "   "},
        files={"archive": ("dcf.zip", b"PK", "application/zip")},
    )

    assert response.status_code == 422
    read.assert_not_awaited()


# --- a computer reads the catalog and changes none of it ----------------------------


@pytest.fixture
def computer_client(state, db):
    from src.server.dependencies.principal import Principal, get_principal

    app = FastAPI()
    app.include_router(route.router)

    async def computer() -> Principal:
        return Principal(USER, "computer", scopes=("agent:read", "workspace:write"), computer_id="c-1")

    app.dependency_overrides[get_principal] = computer
    app.dependency_overrides[get_current_user_id] = lambda: USER
    return TestClient(app)


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("POST", "/api/v1/org-catalog/publish", {"skill_name": "dcf", "note": "n"}),
        ("POST", f"/api/v1/org-catalog/items/{ITEM}/live", {"version": 1}),
        ("POST", f"/api/v1/org-catalog/items/{ITEM}/unpublish", None),
        ("PUT", f"/api/v1/org-catalog/items/{ITEM}/audience", {"org": True, "team_ids": []}),
        ("POST", f"/api/v1/org-catalog/items/{ITEM}/maintainers", {"email": "a@example.com"}),
        ("POST", f"/api/v1/org-catalog/items/{ITEM}/requests", {"org": True, "team_ids": [], "note": "n"}),
        ("DELETE", f"/api/v1/org-catalog/items/{ITEM}/draft", None),
        ("DELETE", f"/api/v1/org-catalog/items/{ITEM}/maintainers/u-2", None),
        ("DELETE", f"/api/v1/org-catalog/requests/{ITEM}", None),
    ],
    ids=["publish", "live", "unpublish", "audience", "maintainer", "request", "draft",
         "remove-maintainer", "dismiss"],
)
def test_a_computer_token_changes_nothing(computer_client, method, path, body):
    resp = computer_client.request(method, path, json=body)
    assert resp.status_code == 403
    assert resp.json()["detail"]["type"] == "forbidden_for_token"


def test_a_computer_token_publishes_no_archive(computer_client, monkeypatch):
    """A well-formed upload, so only the token can refuse it, and before
    the archive is read."""
    from_archive, publish = AsyncMock(), AsyncMock()
    monkeypatch.setattr(route.publish, "from_archive", from_archive)
    monkeypatch.setattr(route.publish, "publish", publish)

    resp = computer_client.post(
        "/api/v1/org-catalog/publish-archive",
        data={"note": "Adds a table"},
        files={"archive": ("dcf.zip", b"PK", "application/zip")},
    )

    assert resp.status_code == 403
    assert resp.json()["detail"]["type"] == "forbidden_for_token"
    from_archive.assert_not_awaited()
    publish.assert_not_awaited()


def test_a_computer_token_still_reads_the_catalog(computer_client):
    assert computer_client.get("/api/v1/org-catalog/items").status_code == 200
