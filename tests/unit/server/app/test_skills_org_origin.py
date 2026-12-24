"""The skills listing carries the organization's skills.

``GET /api/v1/skills`` lists each catalog skill that reaches the caller with
``origin: "org"`` and the version they get. The organization's skill takes
its name from the caller's own skill of that name: the management view keeps
the own row, marked ``shadowed_by_org``, and the slash menu (enabled only)
offers the name once.
"""

import pytest

from src.server.database.account_disables import AccountDisables

from src.server.services.org_catalog.delivery import CatalogDelivery
from src.server.services.user_skills import listing as listing_mod


def _own(name: str = "dcf") -> dict:
    return {
        "name": name,
        "description": "my own dcf",
        "command": None,
        "enabled": True,
        "confirmed": True,
        "plugin_id": None,
        "plugin_name": None,
        "plugin_enabled": None,
        "workspace_id": None,
    }


def _org(name: str = "dcf") -> dict:
    return {
        "name": name,
        "description": "the organization's dcf",
        "archive_bytes": 120,
        "catalog_item_id": "item-1",
        "catalog_version": 4,
        "catalog_draft": False,
    }


@pytest.fixture
def listing(monkeypatch):
    state = {"own": [_own()], "catalog": [_org()]}

    async def rows(user_id, workspace_id=None):
        return state["own"]

    async def none(user_id):
        return frozenset()

    async def empty(user_id):
        return {}

    async def catalog(user_id):
        return CatalogDelivery(tuple(state["catalog"]))

    async def bundle_state(user_id):
        return listing_mod.BundleState(
            owners={}, disables=AccountDisables(servers=frozenset(), bundles=frozenset())
        )

    async def offered(user_id, disables=None):
        return []

    monkeypatch.setattr(listing_mod, "offered_platform_skills", offered)
    monkeypatch.setattr(listing_mod, "get_disabled_builtin_skills", none)
    monkeypatch.setattr(listing_mod, "get_skill_command_overrides", empty)
    monkeypatch.setattr(listing_mod, "bundle_state", bundle_state)
    monkeypatch.setattr(listing_mod, "list_user_skills", rows)
    monkeypatch.setattr(listing_mod, "list_enabled_user_skills", rows)
    monkeypatch.setattr(listing_mod, "catalog_delivery", catalog)
    return state


@pytest.mark.asyncio
async def test_the_management_view_lists_the_org_skill_and_marks_the_own_one_shadowed(
    skills_client, listing
):
    response = await skills_client.get("/api/v1/skills?include_disabled=true")

    assert response.status_code == 200
    rows = response.json()["skills"]
    org = next(s for s in rows if s.get("origin") == "org")
    assert (org["name"], org["catalog_version"], org["catalog_item_id"]) == ("dcf", 4, "item-1")
    assert org["description"] == "the organization's dcf"
    own = next(s for s in rows if s.get("origin") != "org")
    assert (own["name"], own["shadowed_by_org"]) == ("dcf", True)


@pytest.mark.asyncio
async def test_the_enabled_only_listing_offers_the_name_once_and_omits_the_shadowed_own_row(
    skills_client, listing
):
    response = await skills_client.get("/api/v1/skills")

    rows = response.json()["skills"]
    assert [(s["name"], s.get("origin")) for s in rows] == [("dcf", "org")]


@pytest.mark.asyncio
async def test_an_own_skill_with_no_org_namesake_is_not_marked_shadowed(skills_client, listing):
    listing["own"] = [_own("notes")]

    rows = (await skills_client.get("/api/v1/skills?include_disabled=true")).json()["skills"]

    notes = next(s for s in rows if s["name"] == "notes")
    assert not notes.get("shadowed_by_org")


@pytest.mark.asyncio
async def test_an_own_alias_the_org_skill_holds_is_listed_under_the_own_skills_name(
    skills_client, listing
):
    listing["own"] = [_own(), {**_own("notes"), "command": "dcf"}]

    rows = (await skills_client.get("/api/v1/skills")).json()["skills"]

    assert sorted((s["name"], s["command"]) for s in rows) == [("dcf", "dcf"), ("notes", "notes")]


@pytest.fixture
def alias_edit(monkeypatch, listing):
    """An alias edit of the own row ``listing`` holds, answered as that row
    leaves it."""
    from src.server.services.user_skills import command_edits

    async def set_command(user_id, name, command, workspace_id=None):
        row = next(r for r in listing["own"] if r["name"] == name)
        row.update(command=command, workspace_id=workspace_id)
        return row

    async def free(user_id, command):
        return None

    async def catalog(user_id):
        return CatalogDelivery(tuple(listing["catalog"]))

    from src.server.app import skills as skills_app

    monkeypatch.setattr(command_edits, "set_user_skill_command", set_command)
    monkeypatch.setattr(command_edits, "ensure_free_of_platform", free)
    monkeypatch.setattr(skills_app, "catalog_delivery", catalog)
    return command_edits


@pytest.mark.asyncio
async def test_an_alias_edit_of_a_shadowed_own_row_answers_as_the_listing_shows_it(
    skills_client, alias_edit
):
    patched = await skills_client.patch("/api/v1/skills/dcf", json={"command": "my-dcf"})
    listed = (await skills_client.get("/api/v1/skills?include_disabled=true")).json()["skills"]

    assert patched.status_code == 200
    own = next(s for s in listed if s.get("origin") != "org")
    assert patched.json()["shadowed_by_org"] is True
    assert patched.json()["shadowed_by_org"] == own["shadowed_by_org"]


@pytest.mark.asyncio
async def test_an_alias_edit_of_a_workspace_row_the_org_skill_shadows_is_marked(
    alias_edit, listing
):
    info = await alias_edit.apply_workspace_command_edit(
        "u-1", "ws-1", "dcf", "my-dcf", CatalogDelivery(tuple(listing["catalog"]))
    )

    assert (info.origin, info.command, info.shadowed_by_org) == ("workspace", "my-dcf", True)


@pytest.mark.asyncio
async def test_an_alias_edit_of_a_row_no_org_skill_takes_is_not_marked(alias_edit, listing):
    listing["own"] = [_own("notes")]

    info = await alias_edit.apply_user_command_edit(
        "u-1", "notes", "my-notes", CatalogDelivery(tuple(listing["catalog"]))
    )

    assert (info.command, info.shadowed_by_org) == ("my-notes", False)


@pytest.mark.asyncio
async def test_switching_a_shadowed_own_row_answers_as_the_listing_shows_it(
    skills_client, listing, monkeypatch
):
    from src.server.app import skills as skills_app

    async def set_enabled(user_id, name, enabled, workspace_id=None):
        row = next(r for r in listing["own"] if r["name"] == name)
        row["enabled"] = enabled
        return row

    async def catalog(user_id):
        return CatalogDelivery(tuple(listing["catalog"]))

    monkeypatch.setattr(skills_app, "set_user_skill_enabled", set_enabled)
    monkeypatch.setattr(skills_app, "catalog_delivery", catalog)

    patched = await skills_client.patch("/api/v1/skills/dcf", json={"enabled": False})

    assert patched.status_code == 200
    assert (patched.json()["enabled"], patched.json()["shadowed_by_org"]) == (False, True)


@pytest.mark.asyncio
async def test_a_failed_catalog_read_changes_nothing(skills_client, listing, monkeypatch):
    """The answer's catalog names are read ahead of the write, so a read that
    fails answers before anything commits rather than after."""
    from unittest.mock import AsyncMock

    from src.server.app import skills as skills_app

    set_enabled = AsyncMock()
    monkeypatch.setattr(skills_app, "set_user_skill_enabled", set_enabled)
    monkeypatch.setattr(
        skills_app, "catalog_delivery", AsyncMock(side_effect=RuntimeError("database gone"))
    )

    patched = await skills_client.patch("/api/v1/skills/dcf", json={"enabled": False})

    assert patched.status_code == 500
    set_enabled.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["/api/v1/skills/dcf", "/api/v1/workspaces/ws-1/skills/dcf"])
async def test_a_command_and_switch_together_read_the_catalog_once_ahead_of_both(
    alias_edit, listing, monkeypatch, path
):
    from unittest.mock import AsyncMock

    from httpx import ASGITransport, AsyncClient

    from src.server.app import skills as skills_app
    from tests.conftest import create_test_app

    app = create_test_app(skills_app.router, skills_app.workspace_router)
    client = AsyncClient(transport=ASGITransport(app=app), base_url="http://test")

    reads = AsyncMock(return_value=CatalogDelivery(tuple(listing["catalog"])))
    monkeypatch.setattr(skills_app, "catalog_delivery", reads)
    monkeypatch.setattr(skills_app, "_require_owned_workspace", AsyncMock())
    monkeypatch.setattr(skills_app, "set_workspace_skill_disable", AsyncMock())
    monkeypatch.setattr(skills_app, "_schedule_disable_reconcile", lambda *a: None)

    async def set_enabled(user_id, name, enabled, workspace_id=None):
        row = next(r for r in listing["own"] if r["name"] == name)
        row["enabled"] = enabled
        return row

    monkeypatch.setattr(skills_app, "set_user_skill_enabled", set_enabled)

    async with client:
        answered = await client.patch(path, json={"command": "my-dcf", "enabled": False})

    assert answered.status_code == 200
    assert reads.await_count == 1

    # The same read failing writes neither the command nor the switch.
    write = AsyncMock()
    monkeypatch.setattr(alias_edit, "set_user_skill_command", write)
    monkeypatch.setattr(skills_app, "set_user_skill_enabled", write)
    monkeypatch.setattr(skills_app, "catalog_delivery", AsyncMock(side_effect=RuntimeError("gone")))

    client = AsyncClient(transport=ASGITransport(app=app), base_url="http://test")
    async with client:
        failed = await client.patch(path, json={"command": "other", "enabled": True})

    assert failed.status_code == 500
    write.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["/api/v1/skills/charts", "/api/v1/workspaces/ws-1/skills/charts"])
async def test_switching_a_platform_skill_drops_a_rename_an_org_skill_holds(
    listing, monkeypatch, path
):
    """A platform skill renamed to a name an organization's skill later takes
    answers to its default command, in the switch's answer as in the listing."""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from httpx import ASGITransport, AsyncClient

    from src.server.app import skills as skills_app
    from tests.conftest import create_test_app

    charts = SimpleNamespace(
        name="charts", description="Charts", command="charts", listed_tool_names=lambda: []
    )
    listing["own"] = []
    monkeypatch.setattr(
        skills_app, "catalog_delivery", AsyncMock(return_value=CatalogDelivery((_org("dcf"),)))
    )
    monkeypatch.setattr(skills_app, "set_user_skill_enabled", AsyncMock(return_value=None))
    monkeypatch.setattr(skills_app, "builtin_skill", lambda name: charts)
    monkeypatch.setattr(skills_app, "set_builtin_skill_disabled", AsyncMock(return_value={"charts"}))
    monkeypatch.setattr(skills_app, "get_disabled_builtin_skills", AsyncMock(return_value=set()))
    monkeypatch.setattr(
        skills_app, "get_skill_command_overrides", AsyncMock(return_value={"charts": "dcf"})
    )
    monkeypatch.setattr(skills_app, "_require_owned_workspace", AsyncMock())
    monkeypatch.setattr(skills_app, "get_user_skill", AsyncMock(return_value=None))
    monkeypatch.setattr(skills_app, "set_workspace_skill_disable", AsyncMock())
    monkeypatch.setattr(skills_app, "_schedule_disable_reconcile", lambda *a: None)

    app = create_test_app(skills_app.router, skills_app.workspace_router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        answered = await client.patch(path, json={"enabled": False})

    assert answered.status_code == 200
    assert answered.json()["command"] == "charts"


@pytest.mark.asyncio
@pytest.mark.parametrize("scope", ["workspace", "user"])
async def test_a_workspace_switch_answers_an_own_alias_an_org_skill_holds_as_the_rows_name(
    listing, monkeypatch, scope
):
    from unittest.mock import AsyncMock

    from httpx import ASGITransport, AsyncClient

    from src.server.app import skills as skills_app
    from tests.conftest import create_test_app

    own = {**_own("notes"), "command": "dcf"}
    monkeypatch.setattr(
        skills_app, "catalog_delivery", AsyncMock(return_value=CatalogDelivery((_org("dcf"),)))
    )
    monkeypatch.setattr(skills_app, "_require_owned_workspace", AsyncMock())
    monkeypatch.setattr(skills_app, "_schedule_disable_reconcile", lambda *a: None)
    monkeypatch.setattr(skills_app, "set_workspace_skill_disable", AsyncMock())
    monkeypatch.setattr(skills_app.WorkspaceManager, "schedule_skill_reconcile", lambda *a, **k: None)
    if scope == "workspace":
        monkeypatch.setattr(
            skills_app, "set_user_skill_enabled", AsyncMock(return_value={**own, "workspace_id": "ws-1"})
        )
    else:
        monkeypatch.setattr(skills_app, "set_user_skill_enabled", AsyncMock(return_value=None))
        monkeypatch.setattr(skills_app, "get_user_skill", AsyncMock(return_value=own))

    app = create_test_app(skills_app.router, skills_app.workspace_router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        answered = await client.patch("/api/v1/workspaces/ws-1/skills/notes", json={"enabled": False})

    assert answered.status_code == 200
    assert answered.json()["command"] == "notes"
