"""The skills listing: the platform, catalog, user and workspace tiers merged
into the rows the Skills and Plugins pages and the slash menu read.

View assembly only. The routes (``src/server/app/skills.py``) check access
before they call in, and build single rows with the same helpers here.
"""

from __future__ import annotations

import asyncio
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import Any, Literal, TypeVar

from harness.agent.middleware.skills import builtin_skills, list_skills
from src.server.database.account_disables import AccountDisables, list_account_disables
from src.server.database.new_workspace_disables import list_new_workspace_disables
from src.server.database.user_skills import (
    list_all_user_skills,
    list_enabled_user_skills,
    list_skill_disables_for_user,
    list_user_skills,
)
from src.server.models.skill import SkillInfo
from src.server.services.features import (
    get_disabled_builtin_skills,
    get_skill_command_overrides,
)
from src.server.services.org_catalog.delivery import catalog_delivery
from src.server.services.user_skills.audience import (
    computer_withheld_skills,
    skill_audience,
    workspace_skill_exclusions,
)
from src.server.services.user_skills.commands import effective_trigger, free_overrides

_T = TypeVar("_T")


async def _nothing(value: _T) -> _T:
    return value


def user_row_info(
    row: dict,
    *,
    editable: bool = True,
    deletable: bool = True,
    held: Collection[str] = (),
) -> SkillInfo:
    """``editable``/``deletable`` mean "through the surface returning this row"
    — a user-tier skill listed in a workspace view is managed elsewhere, and a
    plugin's skill goes with its plugin. ``held`` is the organization's skill
    names, whose triggers an alias gives way to (``effective_trigger``)."""
    return SkillInfo(
        name=row["name"],
        description=row["description"],
        tool_count=0,
        tools=[],
        command=effective_trigger(row, held),
        origin="workspace" if row.get("workspace_id") else "user",
        enabled=bool(row["enabled"]),
        editable=editable,
        deletable=deletable and not row["plugin_id"],
        confirmed=bool(row["confirmed"]),
        # Indexed, not .get(): every read joins these and every writer
        # subselects them, so an absent key means a new writer skipped the
        # projection. A .get() default would answer "no plugin" to that and
        # quietly drop the badge and the suppressed state instead of failing.
        plugin_id=row["plugin_id"],
        plugin_name=row["plugin_name"],
        plugin_enabled=(
            bool(row["plugin_enabled"])
            if row["plugin_enabled"] is not None
            else None
        ),
        size_bytes=int(row.get("archive_bytes") or 0),
        updated_at=row.get("updated_at"),
        workspace_id=row.get("workspace_id"),
    )


def own_row_info(row: dict, org_names: Collection[str]) -> SkillInfo:
    """A row of the user's own beside the organization's skills
    (``org_names``): an alias one holds gives way, and a row whose name one
    takes is marked ``shadowed_by_org``."""
    info = user_row_info(row, held=org_names)
    info.shadowed_by_org = row["name"] in org_names
    return info


def catalog_info(row: dict) -> SkillInfo:
    """An organization catalog skill: read-only here, switched off only per
    workspace (by name, through the workspace routes)."""
    return SkillInfo(
        name=row["name"],
        description=row["description"],
        tool_count=0,
        command=row["name"],
        origin="org",
        size_bytes=int(row.get("archive_bytes") or 0),
        catalog_item_id=row["catalog_item_id"],
        catalog_version=row["catalog_version"],
        catalog_draft=bool(row["catalog_draft"]),
    )


@dataclass(frozen=True)
class BundleState:
    """Which bundle ships each platform skill, and whether it is switched on.

    Read once per listing rather than per row: both halves are one directory
    read and one query, and every platform skill asks the same question. A
    skill no bundle claims answers ``(None, None)`` — the same "no provenance"
    a hand-uploaded row carries.
    """

    owners: Mapping[str, str]
    disables: AccountDisables

    def of(self, name: str) -> tuple[str | None, bool | None]:
        owner = self.owners.get(name)
        if owner is None:
            return None, None
        return owner, owner not in self.disables.bundles


async def bundle_state(user_id: str) -> BundleState:
    from src.server.services.plugins.bundled import component_owners

    return BundleState(
        owners=component_owners().skills,
        disables=await list_account_disables(user_id),
    )


def platform_info(
    entry: dict,
    *,
    enabled: bool = True,
    command_override: str | None = None,
    bundles: BundleState | None = None,
) -> SkillInfo:
    info = SkillInfo(**entry, enabled=enabled)
    if command_override:
        info.command = command_override
    if bundles is not None:
        info.plugin_name, info.plugin_enabled = bundles.of(info.name)
    return info


def builtin_skill(name: str):
    """The platform skill by this name, or None. A user skill can never take
    a platform name (reserved at upload), so a hit settles the tier."""
    return builtin_skills().get(name)


def builtin_info(
    skill,
    *,
    enabled: bool,
    overrides: dict[str, str],
    disabled_scope: Literal["user", "workspace"] | None = None,
) -> SkillInfo:
    """Response for a registry-backed (platform) skill, alias applied."""
    return SkillInfo(
        name=skill.name,
        description=skill.description,
        tool_count=len(skill.listed_tool_names()),
        tools=skill.listed_tool_names(),
        command=overrides.get(skill.name) or skill.command,
        enabled=enabled,
        disabled_scope=disabled_scope,
    )


async def offered_platform_skills(
    user_id: str | None, disables: AccountDisables | None = None
) -> list[dict]:
    """The platform skills listed to ``user_id``: less those their computer
    is not given (``computer_withheld_skills``: those requiring a
    built-in server they go without, and those needing a feature they lack;
    with no user, every skill an audience or a feature limits)."""
    from src.server.services.plugins.bundled import disabled_servers_for_listing

    off = disabled_servers_for_listing(disables) if disables is not None else None
    withheld = computer_withheld_skills(await skill_audience(user_id, disabled_servers=off))
    return [entry for entry in list_skills() if entry["name"] not in withheld]


async def assemble_skills(
    user_id: str,
    include_disabled: bool,
    workspace_id: str | None,
) -> dict[str, Any]:
    """The merged listing for one scope: platform + user tier, plus — inside a
    workspace — that workspace's rows shadowing same-named user skills and its
    disables of inherited ones."""
    (
        disabled_builtins,
        overrides,
        bundles,
        (ws_disabled, ws_withheld),
        user_rows,
        all_ws_rows,
        catalog,
    ) = await asyncio.gather(
        get_disabled_builtin_skills(user_id),
        get_skill_command_overrides(user_id),
        bundle_state(user_id),
        workspace_skill_exclusions(workspace_id)
        if workspace_id
        else _nothing((set(), frozenset())),
        list_user_skills(user_id) if include_disabled else list_enabled_user_skills(user_id),
        list_user_skills(user_id, workspace_id=workspace_id) if workspace_id else _nothing([]),
        catalog_delivery(user_id),
    )
    org_names = catalog.names
    # The organization's skills keep their names as triggers, so the menu
    # offers each once: a rename or an alias one holds gives way.
    overrides = free_overrides(overrides, org_names)
    # Filtered by the bundles' disables, which name the servers it goes without.
    platform = [
        entry
        for entry in await offered_platform_skills(user_id, bundles.disables)
        if entry["name"] not in ws_withheld
    ]

    skills: list[SkillInfo] = []
    for entry in platform:
        user_dis = entry["name"] in disabled_builtins
        ws_dis = entry["name"] in ws_disabled
        override = overrides.get(entry["name"])
        if not (user_dis or ws_dis):
            info = platform_info(entry, command_override=override, bundles=bundles)
            # The enabled-only response is the slash-command menu, and
            # materialize already subtracts a switched-off bundle's skills from
            # what the agent loads, so advertising one here offers a command
            # that cannot run. The management view keeps the row: the skill's
            # own switch really is on, and ``plugin_enabled`` is what says why
            # it is not in effect.
            if include_disabled or info.plugin_enabled is not False:
                skills.append(info)
        elif include_disabled:
            info = platform_info(
                entry, enabled=False, command_override=override, bundles=bundles
            )
            # disabled_scope is a workspace-view annotation only: it tells
            # that surface which disables it cannot undo. The user view can
            # undo its own disables, so it stays unset there.
            if workspace_id is not None:
                info.disabled_scope = "user" if user_dis else "workspace"
            skills.append(info)

    # Shadowing is by name regardless of enabled state (same rule as the
    # delivery bundle), so ws_names comes from the unfiltered rows and the
    # enabled filter only decides what this listing emits.
    ws_names = {r["name"] for r in all_ws_rows}
    ws_rows = (
        all_ws_rows if include_disabled else [r for r in all_ws_rows if r["enabled"]]
    )
    user_names = {r["name"] for r in user_rows}

    for r in catalog.rows:
        info = catalog_info(r)
        if r["name"] in ws_disabled:
            if not include_disabled:
                continue
            info.enabled = False
            info.disabled_scope = "workspace"
        skills.append(info)

    for r in user_rows:
        if r["name"] in org_names:
            # The organization's skill takes the name; the menu offers it once.
            if not include_disabled:
                continue
            info = user_row_info(
                r, editable=workspace_id is None, deletable=workspace_id is None
            )
            info.shadowed_by_org = True
            skills.append(info)
            continue
        if workspace_id is None:
            skills.append(user_row_info(r, held=org_names))
            continue
        if r["name"] in ws_names:
            # Shadowed — the workspace row below represents this name.
            continue
        row_disabled = not r["enabled"]
        ws_dis = r["name"] in ws_disabled
        if (row_disabled or ws_dis) and not include_disabled:
            continue
        info = user_row_info(r, editable=False, deletable=False, held=org_names)
        if row_disabled:
            # A user-level disable is not workspace-reversible (mirrors the
            # MCP builtin-disable asymmetry) — surfaced so the UI can say why.
            info.disabled_scope = "user"
        elif ws_dis:
            info.enabled = False
            info.disabled_scope = "workspace"
        skills.append(info)

    for r in ws_rows:
        if r["name"] in org_names and not include_disabled:
            continue
        info = own_row_info(r, org_names)
        info.shadows_inherited = r["name"] in user_names
        skills.append(info)

    return {"skills": skills}


async def assemble_all_scopes(user_id: str, include_disabled: bool) -> dict[str, Any]:
    """Every scope at once — the Plugins page's scope-management inventory.

    No shadowing or workspace-disable filtering here: each row appears exactly
    once, tagged with its scope (``workspace_id``) and, for all-workspaces
    entries, the deny-list of workspaces that switched it off and whether a new
    workspace starts with it.
    """
    (
        disabled_builtins,
        overrides,
        bundles,
        disables,
        kept_out,
        catalog,
        rows,
    ) = await asyncio.gather(
        get_disabled_builtin_skills(user_id),
        get_skill_command_overrides(user_id),
        bundle_state(user_id),
        list_skill_disables_for_user(user_id),
        list_new_workspace_disables(user_id),
        catalog_delivery(user_id),
        list_all_user_skills(user_id),
    )
    overrides = free_overrides(overrides, catalog.names)
    disables_by_name: dict[str, list[str]] = {}
    for d in disables:
        disables_by_name.setdefault(d["name"], []).append(d["workspace_id"])

    def reach(info: SkillInfo) -> None:
        info.disabled_workspace_ids = sorted(disables_by_name.get(info.name, []))
        info.enabled_in_new_workspaces = info.name not in kept_out.skills

    skills: list[SkillInfo] = []
    for entry in await offered_platform_skills(user_id, bundles.disables):
        user_dis = entry["name"] in disabled_builtins
        if user_dis and not include_disabled:
            continue
        info = platform_info(
            entry,
            enabled=not user_dis,
            command_override=overrides.get(entry["name"]),
            bundles=bundles,
        )
        reach(info)
        skills.append(info)

    for r in catalog.rows:
        info = catalog_info(r)
        reach(info)
        skills.append(info)

    user_names = {r["name"] for r in rows if not r.get("workspace_id")}
    for r in rows:
        if not r["enabled"] and not include_disabled:
            continue
        info = own_row_info(r, catalog.names)
        if r.get("workspace_id"):
            info.shadows_inherited = r["name"] in user_names
        else:
            reach(info)
        skills.append(info)
    return {"skills": skills}
