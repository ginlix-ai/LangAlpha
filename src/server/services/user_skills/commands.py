"""Canonical slash-trigger policy for the skill tiers.

A skill's EFFECTIVE trigger is its ``command`` alias when set, else its name.
Availability layers bottom-up: reserved names (platform skills and their
default commands), every row's effective trigger, and the user's platform
command renames. The organization's skills delivered to the user hold their
names above all of these: an alias or a rename one of them holds is refused
when set and gives way when read. The DB layer re-checks row-vs-row collisions under the
per-user advisory lock (the race-safe truth); the helpers here own the
platform-tier checks and the seed policy shared by the upload and
sandbox-import paths. Conflicts raise ``ValueError`` (``SkillTriggerTaken``
where a client says which trigger to rename) with the user-facing message —
the routers map it to 409.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
from typing import Any

from src.server.database.user_skills import (
    SkillTriggerTaken,
    list_all_user_skills,
    list_user_skills,
    user_trigger_guard,
)
from src.server.services.features import (
    get_skill_command_overrides,
    set_skill_command_override,
)
from src.server.services.org_catalog.delivery import catalog_delivery
from src.server.services.user_skills.validate import (
    ValidatedSkill,
    reserved_skill_names,
)


def effective_trigger(row: dict[str, Any], held: Collection[str] = ()) -> str:
    """The trigger a row answers to: its alias when set, else its name.

    ``held`` is the names of the organization's skills delivered to the user,
    which keep their triggers: an alias one of them holds falls back to the
    row's name, which no catalog skill can hold while the row is delivered.
    """
    command = row.get("command") or row["name"]
    return row["name"] if command in held else command


def free_overrides(
    overrides: Mapping[str, str], held: Collection[str]
) -> dict[str, str]:
    """The platform renames left once the organization's skills (``held``)
    keep their names: a rename one of them holds drops, and the platform
    skill answers to its default command again."""
    return {name: cmd for name, cmd in overrides.items() if cmd not in held}


def taken_triggers(
    rows: Iterable[dict[str, Any]],
    overrides: Mapping[str, str] | None = None,
    *,
    exclude: tuple[str, str | None] | None = None,
) -> set[str]:
    """Every trigger in use among ``rows``, plus builtin-override aliases.

    A row's NAME stays reserved even when an alias hides it — clearing an
    alias (which skips collision checks by design) must always land back on
    a free trigger. ``exclude`` names one ``(name, workspace_id)`` row to
    skip — the row being edited or replaced.
    """
    taken: set[str] = set()
    for r in rows:
        if exclude is not None and (
            r["name"] == exclude[0] and r.get("workspace_id") == exclude[1]
        ):
            continue
        taken.add(r["name"])
        taken.add(effective_trigger(r))
    if overrides:
        taken |= set(overrides.values())
    return taken


def free_seed(
    validated: ValidatedSkill,
    rows: Iterable[dict[str, Any]],
    overrides: Mapping[str, str] | None,
    *,
    exclude: tuple[str, str | None] | None = None,
    held: Collection[str] = (),
) -> str | None:
    """Frontmatter ``command:`` seeds the alias column once, and only when
    nothing can already answer to it: reserved, an organization's skill
    (``held``), any visible row's effective trigger, or a builtin's override.
    Silent on conflict: the skill still installs, triggered by its name."""
    seed = validated.command
    if (
        not seed
        or seed == validated.name
        or seed in reserved_skill_names()
        or seed in held
    ):
        return None
    if seed in taken_triggers(rows, overrides, exclude=exclude):
        return None
    return seed


async def upload_seed(
    user_id: str, validated: ValidatedSkill, workspace_id: str | None
) -> str | None:
    """The upload path's seed: the visible rows are the user tier plus, on a
    scoped upload, that workspace's. Replaces never re-seed (the upsert skips
    the column), so excluding the same-scope row only covers that no-op case."""
    if not validated.command:
        return None
    rows = await list_user_skills(user_id)
    if workspace_id is not None:
        rows += await list_user_skills(user_id, workspace_id=workspace_id)
    return free_seed(
        validated,
        rows,
        await get_skill_command_overrides(user_id),
        exclude=(validated.name, workspace_id),
        held=(await catalog_delivery(user_id)).names,
    )


async def ensure_free_of_platform(
    user_id: str,
    command: str,
    *,
    overrides: Mapping[str, str] | None = None,
) -> None:
    """Row aliases must stay clear of the platform tier: builtin names and
    default commands (reserved), plus any alias the user gave a builtin.

    A caller checking a set of names passes the override map it already read,
    so a fan-out costs one preferences read rather than one per skill.
    """
    if command in reserved_skill_names():
        raise SkillTriggerTaken(
            f"/{command} is reserved by a built-in skill or command",
            code="trigger_reserved",
            trigger=command,
        )
    if overrides is None:
        overrides = await get_skill_command_overrides(user_id)
    if command in set(overrides.values()):
        raise SkillTriggerTaken(
            f"/{command} is already in use by another skill",
            code="trigger_taken",
            trigger=command,
        )


async def ensure_free_of_catalog(user_id: str, command: str) -> None:
    """:func:`refuse_catalog_trigger` against the user's delivery as it is now."""
    refuse_catalog_trigger((await catalog_delivery(user_id)).names, command)


def refuse_catalog_trigger(catalog_names: Collection[str], command: str) -> None:
    """An alias must stay clear of the organization's skills delivered to the
    user (``catalog_names``), which keep their names as triggers. A skill the
    catalog later delivers under a name an alias already holds is settled at
    read time (``effective_trigger``'s ``held``); this refuses the edit that
    would make the collision."""
    if command in catalog_names:
        raise SkillTriggerTaken(
            f"/{command} is the command of your organization's skill {command!r}",
            code="trigger_taken",
            trigger=command,
        )


async def set_platform_alias(
    user_id: str,
    skill_name: str,
    default_command: str | None,
    command: str | None,
) -> dict[str, str]:
    """Rename a builtin's trigger via preferences; returns the new override
    map. The alias must not collide with anything the slash menu can show:
    other reserved names (the skill's own name and default command mean
    "back to default"), any row's effective trigger in any scope, or another
    builtin's alias."""
    if command is not None and command in (skill_name, default_command):
        command = None
    if command is not None:
        # Read ahead of the guard: the delivery asks the account service.
        await ensure_free_of_catalog(user_id, command)
    # The guard holds the same per-user lock the row writers take for their
    # trigger checks, so neither tier can read the other pre-commit and
    # conclude a trigger is free while the other is writing it.
    async with user_trigger_guard(user_id):
        if command is not None:
            if command in reserved_skill_names() - {skill_name, default_command}:
                raise ValueError(
                    f"/{command} is reserved by a built-in skill or command"
                )
            rows = await list_all_user_skills(user_id)
            overrides = await get_skill_command_overrides(user_id)
            others = {n: c for n, c in overrides.items() if n != skill_name}
            if command in taken_triggers(rows, others):
                raise ValueError(f"/{command} is already in use by another skill")
        return await set_skill_command_override(user_id, skill_name, command)
