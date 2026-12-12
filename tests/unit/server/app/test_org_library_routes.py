"""The organization library's routes: who reaches them and who may publish.

The library is on for an active member of an organization granted
``org_library``; for anyone else every route answers as an off route (404),
and while the account cannot be read, 503. It holds skills: publishing one
follows the ``org_library.publish`` rule the auth service sends per account,
and a thread or file, which the knowledge base publishes now, is ``gone``
(410). A member's own skill is never replaced by an install. The console's
routes take a service caller and act only on the organization they name.

The rows are the database's business (``tests/integration/test_org_library_db.py``);
here the module is stood in for.
"""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.config.models import OrgLibraryPolicy, PolicyLayer
from src.server.app import org_library as route
from src.server.services import org_library as library
from src.server.services.account_contract import Account, Org
from src.server.services.account import Standing
from src.server.utils.api import get_current_user_id

USER = "member-1"
ORG = "org-a"
TOKEN = "service-secret"
THREAD = "11111111-2222-4333-8444-555555555555"
GONE = {"type": "gone", "message": "Threads and files are now published to the knowledge base."}
ITEM = "99999999-2222-4333-8444-555555555555"
_AT = datetime(2026, 11, 1, tzinfo=timezone.utc)


def _row(**overrides) -> dict:
    row = {
        "item_id": ITEM,
        "org_id": ORG,
        "kind": "skill",
        "title": "DCF",
        "summary": "",
        "publisher_id": USER,
        "publisher_name": "Mia",
        "published_at": _AT,
        "updated_at": _AT,
        "skill_name": "dcf",
        "content_hash": "sha256:1",
        "archive_key": None,
        "installed_hash": None,
    }
    row.update(overrides)
    return row


@pytest.fixture
def state(monkeypatch):
    """The caller's account, the library flag and the publish rule, each set
    to the allowed case unless a test changes it."""
    s = SimpleNamespace(
        account=Account(org=Org(ORG, "Acme")),
        flag=True,
        publish=True,
    )

    async def read_standing(user_id, **_):
        if s.account is None:
            return Standing(None, None)
        org = PolicyLayer(org_library=OrgLibraryPolicy(publish=s.publish))
        account = replace(s.account, policy=org)
        return Standing(account, account)

    async def feature(user_id, key, account):
        assert key == "org_library"
        return s.flag

    monkeypatch.setattr("src.server.services.membership.teams_door_open", lambda: True)
    monkeypatch.setattr("src.server.services.account.read_standing", read_standing)
    monkeypatch.setattr("src.server.services.account.deployment_policy", lambda: None)
    monkeypatch.setattr("src.server.services.features.feature_enabled_for_account", feature)
    monkeypatch.setattr(library.activity, "record", MagicMock())
    return s


@pytest.fixture
def db(monkeypatch):
    mock = MagicMock()
    mock.PAGE_SIZE = 50
    mock.list_items = AsyncMock(return_value=([_row()], None))
    mock.get_item = AsyncMock(return_value=_row())
    mock.find_skill_item = AsyncMock(return_value=None)
    mock.remove = AsyncMock(return_value=_row())
    mock.own_skill_origin = AsyncMock(return_value=(False, None))
    monkeypatch.setattr(route, "library_db", mock)
    monkeypatch.setattr(library, "library_db", mock)
    return mock


@pytest.fixture
def client():
    app = FastAPI()
    app.include_router(route.router)
    app.dependency_overrides[get_current_user_id] = lambda: USER
    with patch("src.server.utils.api._SERVICE_TOKEN", TOKEN):
        yield TestClient(app)


# --- who reaches it ------------------------------------------------------------


@pytest.mark.parametrize(
    ("account", "flag", "status"),
    [
        (Account(org=Org(ORG, "Acme")), True, 200),
        (Account(), True, 404),
        (Account(org=Org(ORG, "Acme", suspended=True)), True, 404),
        (Account(org=Org(ORG, "Acme")), False, 404),
        (None, True, 503),
    ],
    ids=["member", "personal", "suspended", "not-granted", "unreadable"],
)
def test_the_library_is_on_for_an_active_member_granted_it(client, state, db, account, flag, status):
    state.account, state.flag = account, flag
    response = client.get("/api/v1/org-library")
    assert response.status_code == status
    if status == 200:
        body = response.json()
        assert body["can_publish"] is True
        assert [i["skill_name"] for i in body["items"]] == ["dcf"]
        db.list_items.assert_awaited_once()
        assert db.list_items.await_args.args == (ORG,)
    else:
        db.list_items.assert_not_awaited()


@pytest.mark.parametrize("kind", ["thread", "file"])
def test_a_retired_kind_is_refused(client, state, db, kind):
    assert client.get(f"/api/v1/org-library?kind={kind}").status_code == 422
    db.list_items.assert_not_awaited()


def test_a_bad_cursor_is_400(client, state, db):
    db.list_items.side_effect = ValueError("cursor")
    assert client.get("/api/v1/org-library?cursor=zzz").status_code == 400


# --- publishing ------------------------------------------------------------------


@pytest.fixture
def publishes(monkeypatch):
    mock = AsyncMock(return_value=_row())
    monkeypatch.setattr(library, "publish_skill", mock)
    return mock


def test_a_member_publishes_their_skill(client, state, db, publishes):
    response = client.post("/api/v1/org-library", json={"kind": "skill", "skill_name": "dcf"})
    assert response.status_code == 200
    assert response.json()["skill_name"] == "dcf"
    assert publishes.await_args.args == (ORG, USER, "dcf", None, None)


def test_publishing_is_refused_where_the_rule_says_no(client, state, db, publishes):
    state.publish = False
    response = client.post("/api/v1/org-library", json={"kind": "skill", "skill_name": "dcf"})
    assert response.status_code == 403
    assert response.json()["detail"]["set_by"] == "organization"
    # The rule gates the knowledge base too; this refusal names the skill.
    assert response.json()["detail"]["message"].startswith(
        "Publishing a skill to the organization is not allowed"
    )
    publishes.assert_not_awaited()
    assert client.get("/api/v1/org-library").json()["can_publish"] is False


@pytest.mark.parametrize("allowed", [True, False])
@pytest.mark.parametrize(
    "body",
    [{"kind": "thread", "target_id": THREAD}, {"kind": "file", "target_id": THREAD}],
    ids=["thread", "file"],
)
def test_a_thread_or_file_is_gone_whatever_the_rule_says(client, state, db, publishes, body, allowed):
    state.publish = allowed
    response = client.post("/api/v1/org-library", json=body)
    assert response.status_code == 410
    assert response.json()["detail"] == GONE
    publishes.assert_not_awaited()


@pytest.mark.parametrize("query", [f"thread_id={THREAD}", f"artifact_id={THREAD}"])
def test_looking_up_a_thread_or_file_is_refused_for_want_of_a_skill_name(client, state, db, query):
    assert client.get(f"/api/v1/org-library/published?{query}").status_code == 422
    db.find_skill_item.assert_not_awaited()


def test_the_lookup_finds_the_callers_skill(client, state, db):
    assert client.get("/api/v1/org-library/published?skill_name=dcf").json() == {
        "item": None, "can_publish": True,
    }
    db.find_skill_item.return_value = _row()
    found = client.get("/api/v1/org-library/published?skill_name=dcf").json()
    assert found["item"]["item_id"] == ITEM
    assert db.find_skill_item.await_args.args == (ORG, USER, "dcf")
    assert client.get("/api/v1/org-library/published").status_code == 422


@pytest.mark.parametrize("body", [{"kind": "skill"}, {"kind": "memo", "skill_name": "dcf"}])
def test_a_request_names_a_skill(client, state, db, body):
    assert client.post("/api/v1/org-library", json=body).status_code == 422


# --- removing and installing ---------------------------------------------------------


def test_a_member_removes_only_their_own_item(client, state, db):
    db.remove.return_value = None
    assert client.delete(f"/api/v1/org-library/{ITEM}").status_code == 404
    assert db.remove.await_args.kwargs == {"publisher_id": USER, "org_id": ORG}


def test_installing_never_replaces_a_skill_of_the_members_own(client, state, db):
    db.get_item.return_value = _row(content_hash="sha256:2")
    db.own_skill_origin.return_value = (True, None)
    response = client.post(f"/api/v1/org-library/{ITEM}/install")
    assert response.status_code == 409
    assert response.json()["detail"] == {
        "type": "name_taken",
        "message": "You already have a skill named dcf.",
        "name": "dcf",
    }


def test_an_item_of_another_organization_is_not_installed(client, state, db):
    db.get_item.return_value = _row(org_id="org-b")
    assert client.post(f"/api/v1/org-library/{ITEM}/install").status_code == 404


# --- the console -------------------------------------------------------------------


@pytest.mark.parametrize(
    "headers",
    [{}, {"Authorization": "Bearer a-session"}, {"X-Service-Token": TOKEN, "X-User-Id": "u1"}],
    ids=["nobody", "a-user", "service-for-a-user"],
)
def test_only_a_service_caller_reaches_the_console_routes(headers, db):
    app = FastAPI()
    app.include_router(route.router)
    with patch("src.server.utils.api._SERVICE_TOKEN", TOKEN):
        client = TestClient(app)
        assert client.get(f"/api/v1/org-library/service?org_id={ORG}", headers=headers).status_code == 401
        assert (
            client.delete(f"/api/v1/org-library/service/{ITEM}?org_id={ORG}&actor_id=a", headers=headers).status_code
            == 401
        )
    db.list_items.assert_not_awaited()
    db.remove.assert_not_awaited()


def test_a_console_item_is_what_the_platform_console_parses(state, db):
    """The console (the auth service's ``org_library.parse_page``) refuses a
    page whose item lacks any of these, so the shape is a contract."""
    app = FastAPI()
    app.include_router(route.router)
    with patch("src.server.utils.api._SERVICE_TOKEN", TOKEN):
        page = TestClient(app).get(
            f"/api/v1/org-library/service?org_id={ORG}", headers={"X-Service-Token": TOKEN}
        ).json()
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


def test_the_console_removes_within_the_organization_it_names_as_its_actor(state, db):
    app = FastAPI()
    app.include_router(route.router)
    service = {"X-Service-Token": TOKEN}
    with patch("src.server.utils.api._SERVICE_TOKEN", TOKEN):
        client = TestClient(app)
        listed = client.get(f"/api/v1/org-library/service?org_id={ORG}", headers=service)
        assert listed.status_code == 200
        assert listed.json()["items"][0]["publisher_id"] == USER
        assert db.list_items.await_args.kwargs["viewer"] is None
        db.list_items.reset_mock()
        retired = client.get(f"/api/v1/org-library/service?org_id={ORG}&kind=thread", headers=service)
        assert retired.status_code == 200
        assert retired.json() == {"items": [], "next_cursor": None}
        db.list_items.assert_not_awaited()

        db.remove.return_value = None
        gone = client.delete(f"/api/v1/org-library/service/{ITEM}?org_id=org-b&actor_id=admin-1", headers=service)
        assert gone.status_code == 404
        assert db.remove.await_args.kwargs == {"publisher_id": None, "org_id": "org-b"}

        # A thread item left from before the knowledge base is removed too.
        db.remove.return_value = _row(kind="thread")
        done = client.delete(f"/api/v1/org-library/service/{ITEM}?org_id={ORG}&actor_id=admin-1", headers=service)
        assert done.status_code == 204
    actor, action = library.activity.record.call_args.args
    assert (actor, action) == ("admin-1", library.Action.LIBRARY_REMOVED)
    assert library.activity.record.call_args.kwargs["detail"]["publisher_id"] == USER
