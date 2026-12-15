"""A slash-trigger edit from the skills routes, answered as the row it
leaves: input normalisation, the per-tier dispatch, and the HTTP refusals.
The collision policy itself is ``commands``'s."""

from __future__ import annotations

from fastapi import HTTPException

from src.server.database.user_skills import get_user_skill, set_user_skill_command
from src.server.models.skill import SkillInfo
from src.server.services.features import get_disabled_builtin_skills
from src.server.services.org_catalog.delivery import CatalogDelivery
from src.server.services.user_skills.commands import (
    ensure_free_of_platform,
    refuse_catalog_trigger,
    set_platform_alias,
)
from src.server.services.user_skills.listing import (
    builtin_info,
    builtin_skill,
    own_row_info,
)
from src.server.services.user_skills.validate import valid_command


def normalize_command_input(raw: str | None) -> str | None:
    """A user-typed trigger: leading slash tolerated, empty clears the alias
    (falls back to the skill name), anything else must pass the charset."""
    if raw is None:
        return None
    command = raw.strip().lstrip("/").strip()
    if not command:
        return None
    if not valid_command(command):
        raise HTTPException(
            status_code=422,
            detail=(
                "Commands are lowercase letters, digits and hyphens, "
                "64 characters max"
            ),
        )
    return command


async def apply_platform_command_edit(
    user_id: str, skill, command: str | None
) -> SkillInfo:
    """Rename a builtin's trigger; collision policy lives in
    :func:`set_platform_alias`."""
    try:
        overrides = await set_platform_alias(
            user_id, skill.name, skill.command, command
        )
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e))
    disabled = await get_disabled_builtin_skills(user_id)
    return builtin_info(
        skill, enabled=skill.name not in disabled, overrides=overrides
    )


def _refuse_if_catalog(catalog: CatalogDelivery, name: str) -> None:
    """No row of the user's own answers to ``name``: if the organization's
    skill does, say its command is fixed rather than that it is missing."""
    if catalog.get(name) is not None:
        raise HTTPException(
            status_code=409,
            detail="An organization's skill answers to its name; its command cannot change",
        )


async def apply_user_command_edit(
    user_id: str, name: str, raw: str | None, catalog: CatalogDelivery
) -> SkillInfo:
    """Re-alias the user's skill ``name``. ``catalog`` is the organization's
    delivery, read by the caller ahead of any write, so a failed read cannot
    answer 500 for an edit that committed."""
    command = normalize_command_input(raw)
    if command == name:
        command = None

    skill = builtin_skill(name)
    if skill is not None:
        return await apply_platform_command_edit(user_id, skill, command)

    try:
        if command is not None:
            await ensure_free_of_platform(user_id, command)
            refuse_catalog_trigger(catalog.names, command)
        row = await set_user_skill_command(user_id, name, command)
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e))
    if row is None:
        _refuse_if_catalog(catalog, name)
        raise HTTPException(status_code=404, detail="Skill not found")
    return own_row_info(row, catalog.names)


async def apply_workspace_command_edit(
    user_id: str,
    workspace_id: str,
    name: str,
    raw: str | None,
    catalog: CatalogDelivery,
) -> SkillInfo:
    """:func:`apply_user_command_edit` for a row of one workspace."""
    command = normalize_command_input(raw)
    if command == name:
        command = None
    try:
        if command is not None:
            await ensure_free_of_platform(user_id, command)
            refuse_catalog_trigger(catalog.names, command)
        row = await set_user_skill_command(
            user_id, name, command, workspace_id=workspace_id
        )
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e))
    if row is not None:
        return own_row_info(row, catalog.names)
    _refuse_if_catalog(catalog, name)
    if builtin_skill(name) is not None or await get_user_skill(user_id, name) is not None:
        raise HTTPException(
            status_code=409,
            detail="This skill is inherited; rename its command in Plugins",
        )
    raise HTTPException(status_code=404, detail="Skill not found")
