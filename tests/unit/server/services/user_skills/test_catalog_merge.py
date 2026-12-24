"""The organization's skills join the user tier of a member's skill bundle.

A catalog skill takes its name from the member's own skills, account and
workspace rows alike, so the member's copy is in neither the delivery view
nor the effective set. The delivery view stays the whole user tier, so a
workspace's disable of the name takes the skill out of that workspace's
specs and not out of the computer's shared directory.
"""

from unittest.mock import AsyncMock

import pytest

from src.server.database.account_disables import AccountDisables
from src.server.services.org_catalog.delivery import NO_CATALOG, CatalogDelivery
from src.server.services.plugins import bundled
from src.server.services.user_skills import audience, materialize


def _row(name: str, *, workspace_id: str | None = None, content: str = "c") -> dict:
    return {
        "name": name,
        "description": f"{name} skill",
        "content_hash": f"sha256:{content}",
        "confirmed": True,
        "enabled": True,
        "workspace_id": workspace_id,
        "user_skill_id": f"id-{name}-{workspace_id or 'user'}",
        "command": None,
    }


def _catalog(name: str) -> dict:
    return {
        "name": name,
        "description": f"{name} from the organization",
        "content_hash": "sha256:org",
        "archive_key": "catalog/key",
        "archive_bytes": 10,
        "file_count": 1,
        "workspace_id": None,
        "catalog_item_id": f"item-{name}",
        "catalog_version": 3,
        "catalog_draft": False,
    }


def _names(rows: list[dict]) -> list[tuple[str, bool]]:
    return [(r["name"], bool(r.get("catalog_item_id"))) for r in rows]


# --- CatalogDelivery.take ---------------------------------------------------------


def test_taking_splits_off_every_own_row_of_a_catalog_name_and_keeps_the_rest():
    account, workspace = _row("dcf"), _row("dcf", workspace_id="ws-1")
    rows = [account, _row("notes"), workspace, _row("scratch", workspace_id="ws-1")]

    kept, shadowed = CatalogDelivery((_catalog("dcf"),)).take(rows)

    assert _names(kept) == [("notes", False), ("scratch", False)]
    assert shadowed == [account, workspace]


def test_taking_with_no_catalog_keeps_every_row():
    rows = [_row("dcf")]
    assert NO_CATALOG.take(rows) == (rows, [])


def test_a_catalog_skill_is_found_by_its_name_alone():
    catalog = CatalogDelivery((_catalog("dcf"),))
    assert catalog.names == frozenset({"dcf"})
    assert catalog.get("dcf")["catalog_item_id"] == "item-dcf"
    assert catalog.get("notes") is None


# --- the bundle ------------------------------------------------------------------


@pytest.fixture
def world(monkeypatch):
    """The reads ``load_user_skill_bundle`` makes, and what each view got."""
    state = {"rows": [], "all_ws": [], "ws_disabled": set(), "catalog": []}
    seen: dict[str, list[dict]] = {}

    async def enabled(user_id, workspace_id=None):
        return list(state["rows"])

    async def all_ws(user_id, workspace_id=None):
        return state["all_ws"]

    async def ws_exclusions(workspace_id):
        return state["ws_disabled"], frozenset()

    async def resolve(user_id, rows, *, scope="user"):
        seen[scope] = list(rows)
        return (f"/cache/{scope}" if rows else None), rows

    async def none(user_id):
        return frozenset()

    async def empty(user_id):
        return {}

    async def no_disables(user_id):
        return AccountDisables(servers=frozenset(), bundles=frozenset())

    monkeypatch.setattr(audience, "owner_flags", AsyncMock(return_value=None))
    monkeypatch.setattr(materialize, "list_enabled_user_skills", enabled)
    monkeypatch.setattr(materialize, "list_user_skills", all_ws)
    monkeypatch.setattr(materialize, "workspace_skill_exclusions", ws_exclusions)
    monkeypatch.setattr(
        materialize,
        "catalog_delivery",
        AsyncMock(side_effect=lambda _u: CatalogDelivery(tuple(state["catalog"]))),
    )
    monkeypatch.setattr(materialize, "get_disabled_builtin_skills", none)
    monkeypatch.setattr(materialize, "get_skill_command_overrides", empty)
    monkeypatch.setattr(materialize, "list_account_disables", no_disables)
    monkeypatch.setattr(
        bundled, "component_owners", lambda: bundled.ComponentOwners(servers={}, skills={})
    )
    monkeypatch.setattr(materialize, "resolve_user_skill_dir", resolve)
    state["seen"] = seen
    return state


@pytest.mark.asyncio
async def test_a_catalog_skill_is_delivered_and_specced_from_the_catalog_row(world):
    world["catalog"] = [_catalog("dcf")]
    world["rows"] = [_row("notes")]

    bundle = await materialize.load_user_skill_bundle("u-1")

    assert _names(world["seen"]["user"]) == [("notes", False), ("dcf", True)]
    specs = {s.name: s for s in bundle.skills}
    assert specs["dcf"].description == "dcf from the organization"
    assert specs["dcf"].workspace_scoped is False
    assert specs["notes"].description == "notes skill"


@pytest.mark.asyncio
async def test_the_catalog_skills_are_delivered_read_only(world, monkeypatch):
    world["catalog"] = [_catalog("dcf")]
    world["rows"] = [_row("notes")]
    monkeypatch.setattr(materialize, "skill_audience", AsyncMock(return_value=None))
    monkeypatch.setattr(materialize, "computer_withheld_skills", lambda _a: frozenset())

    params = await materialize.sandbox_skill_sync_params("u-1")

    assert params["skills"].readonly == frozenset({"dcf"})


def test_a_catalog_skill_moves_the_view_off_an_own_skill_of_its_content():
    """Published from a user's own skill, it has that skill's content hash,
    and is delivered read-only where the own one is not."""
    own = dict(_row("dcf"), content_hash="sha256:org")
    assert materialize._view_hash([own]) != materialize._view_hash([_catalog("dcf")])
    assert materialize._view_hash([own]) == materialize._view_hash([dict(own)])


@pytest.mark.asyncio
async def test_an_own_account_row_and_a_workspace_row_of_a_catalog_name_are_in_neither_view(world):
    world["catalog"] = [_catalog("dcf")]
    own_account, own_workspace = _row("dcf"), _row("dcf", workspace_id="ws-1")
    world["rows"] = [own_account, own_workspace, _row("ws-only", workspace_id="ws-1")]
    world["all_ws"] = [own_workspace, _row("ws-only", workspace_id="ws-1")]

    bundle = await materialize.load_user_skill_bundle("u-1", "ws-1")

    assert _names(world["seen"]["user"]) == [("dcf", True)]
    own_scope = materialize._own_scope_key("ws-1")
    assert [r["name"] for r in world["seen"][own_scope]] == ["ws-only"]
    assert all(r is not own_account and r is not own_workspace
               for rows in world["seen"].values() for r in rows)
    by_name = {s.name: s for s in bundle.skills}
    assert set(by_name) == {"dcf", "ws-only"}
    assert by_name["dcf"].description == "dcf from the organization"
    assert by_name["dcf"].workspace_scoped is False


@pytest.mark.asyncio
async def test_a_workspace_that_disables_the_name_loses_it_from_its_specs_and_not_from_delivery(world):
    world["catalog"] = [_catalog("dcf")]
    world["ws_disabled"] = {"dcf"}

    bundle = await materialize.load_user_skill_bundle("u-1", "ws-1")

    assert [s.name for s in bundle.skills] == []
    assert _names(world["seen"]["user"]) == [("dcf", True)], "the computer's shared directory keeps it"
    assert bundle.dir == "/cache/user"
    assert bundle.workspace_disabled_builtins == frozenset({"dcf"})


@pytest.mark.asyncio
async def test_a_workspace_with_no_row_or_disable_of_the_name_gets_the_catalog_skill(world):
    world["catalog"] = [_catalog("dcf")]
    world["all_ws"] = [_row("other", workspace_id="ws-1")]

    bundle = await materialize.load_user_skill_bundle("u-1", "ws-1")

    assert [(s.name, s.description) for s in bundle.skills] == [
        ("dcf", "dcf from the organization")
    ]


# --- triggers ---------------------------------------------------------------------


def test_an_alias_a_catalog_skill_holds_falls_back_to_the_rows_name():
    from src.server.services.user_skills.commands import effective_trigger, free_overrides

    notes = {**_row("notes"), "command": "dcf"}
    assert effective_trigger(notes) == "dcf"
    assert effective_trigger(notes, frozenset({"dcf"})) == "notes"
    assert effective_trigger({**_row("notes"), "command": "n"}, frozenset({"dcf"})) == "n"
    assert free_overrides({"web": "dcf", "pdf": "p"}, frozenset({"dcf"})) == {"pdf": "p"}


@pytest.mark.asyncio
async def test_a_catalog_skill_keeps_its_slash_command_from_an_own_alias_in_any_tier(world, monkeypatch):
    from types import SimpleNamespace

    from src.server.handlers.chat.request_prep import user_skill_commands

    monkeypatch.setattr(
        materialize, "get_skill_command_overrides", AsyncMock(return_value={"web-search": "dcf"})
    )
    world["catalog"] = [_catalog("dcf")]
    account = {**_row("notes"), "command": "dcf"}
    workspace = {**_row("memo", workspace_id="ws-1"), "command": "dcf"}
    world["rows"] = [account, workspace]
    world["all_ws"] = [workspace]

    bundle = await materialize.load_user_skill_bundle("u-1", "ws-1")

    assert {s.name: s.command for s in bundle.skills} == {
        "notes": "notes", "memo": "memo", "dcf": "dcf"
    }
    assert dict(bundle.command_overrides) == {}
    config = SimpleNamespace(
        user_skills=list(bundle.skills), skill_command_overrides=dict(bundle.command_overrides)
    )
    assert user_skill_commands(config) == {"notes": "notes", "memo": "memo", "dcf": "dcf"}


# --- command edits ------------------------------------------------------------------

ORG_DCF = CatalogDelivery((_catalog("dcf"),))


@pytest.fixture
def edits(monkeypatch):
    from src.server.services.user_skills import command_edits, commands

    delivery = AsyncMock(return_value=CatalogDelivery((_catalog("dcf"),)))
    write = AsyncMock(return_value=None)
    monkeypatch.setattr(commands, "catalog_delivery", delivery)
    monkeypatch.setattr(command_edits, "ensure_free_of_platform", AsyncMock())
    monkeypatch.setattr(command_edits, "set_user_skill_command", write)
    monkeypatch.setattr(command_edits, "get_user_skill", AsyncMock(return_value=None))
    return command_edits, write


@pytest.mark.asyncio
@pytest.mark.parametrize("workspace_id", [None, "ws-1"])
async def test_an_own_alias_cannot_take_a_catalog_skills_name(edits, workspace_id):
    from fastapi import HTTPException

    command_edits, write = edits
    with pytest.raises(HTTPException) as refused:
        if workspace_id is None:
            await command_edits.apply_user_command_edit("u-1", "notes", "/dcf", ORG_DCF)
        else:
            await command_edits.apply_workspace_command_edit(
                "u-1", workspace_id, "notes", "dcf", ORG_DCF
            )

    assert refused.value.status_code == 409
    write.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("workspace_id", [None, "ws-1"])
async def test_renaming_a_catalog_skills_command_says_it_is_fixed_not_missing(edits, workspace_id):
    from fastapi import HTTPException

    command_edits, _ = edits
    with pytest.raises(HTTPException) as refused:
        if workspace_id is None:
            await command_edits.apply_user_command_edit("u-1", "dcf", "d", ORG_DCF)
        else:
            await command_edits.apply_workspace_command_edit("u-1", workspace_id, "dcf", "d", ORG_DCF)

    assert refused.value.status_code == 409
    assert "organization" in refused.value.detail
