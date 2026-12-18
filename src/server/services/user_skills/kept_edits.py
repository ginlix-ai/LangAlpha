"""Adopting the edits a delivery set aside on a computer.

A delivered skill (a user's own, or one of their organization's) is the
server's copy: the next delivery replaces it. An edit made in the delivered
folder anyway is not lost. The computer moves the edited folder aside in its
shared skills tier (``skill_sync``), and this module makes it an account
skill of the owner's, ``<name>-edited`` (``-edited-2``, ... while taken), with
its SKILL.md name and its ``.agents/skills/<name>/`` paths renamed to match.
The skill is created turned off: any code on a computer can write a folder
where a set-aside one goes, so what comes back reaches no workspace until
its owner turns it on in the app, which no computer's token can.

It runs after a reconcile pass whose scan counted folders set aside, off
that pass's critical path, and before a sandbox replacement takes the
computer (:func:`adopt_before_teardown`). Adoptions for one user are
serialized on a try-only advisory lock, so a claim on the computer is only
ever the running adoption's or a crashed one's. Each folder is settled on
the computer as soon as its skill exists, and each step is idempotent: a
folder claimed and then lost to a crash is claimed again, and one already
adopted (an account row at one of its names holding its content, renamed to
that name) is just removed. A folder no skill can be made of (too large, not
a skill, the account at its cap) is moved to the computer's leftovers folder,
where its owner finds it.
"""

from __future__ import annotations

import asyncio
import logging
import posixpath
from collections.abc import Awaitable, Callable, Collection, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from harness.core.sandbox import skill_sync

from src.server.database.user_skills import (
    SkillCapReached,
    SkillNameTaken,
    SkillSyncLockBusy,
    SkillTriggerTaken,
    list_all_user_skills,
    upsert_user_skill,
    workspace_skill_sync_lock,
)
from src.server.services import skill_archive_storage
from src.server.services.features import get_skill_command_overrides
from src.server.services.org_catalog.delivery import catalog_delivery
from src.server.services.user_skills.commands import upload_seed
from src.server.services.user_skills.limits import MAX_SKILL_INLINE_BLOB_BYTES
from src.server.services.user_skills.materialize import drop_archive_if_unused
from src.server.services.user_skills.reconcile import download_folder
from src.server.services.user_skills.validate import (
    SkillValidationError,
    ValidatedSkill,
    renamed_archive,
    reserved_skill_names,
    validate_skill_archive,
)

if TYPE_CHECKING:
    from harness.core.sandbox import Sandbox

logger = logging.getLogger(__name__)

#: How many names an edit tries before it is a leftover instead.
MAX_CANDIDATES = 50

#: Bounded like a reconcile pass: past this the computer stopped answering,
#: and the lock goes back rather than pinning every later adoption.
ADOPT_TIMEOUT_SECONDS = 300

_MAX_NAME = 64

#: A folder of the computer's own that no retry changes.
_DETERMINISTIC = frozenset(
    {"unsyncable", "unreadable", "too_many_files", "tree_too_large", "file_too_large"}
)


def lock_id(user_id: str) -> str:
    """The advisory lock id one user's adoptions share; a namespace no
    workspace id can take."""
    return f"kept-edits:{user_id}"


def candidate_names(name: str) -> list[str]:
    """``<name>-edited``, then ``-edited-2`` and on, each cut to fit the
    name limit."""
    out = []
    for i in range(1, MAX_CANDIDATES + 1):
        suffix = "-edited" if i == 1 else f"-edited-{i}"
        out.append(name[: _MAX_NAME - len(suffix)].rstrip("-") + suffix)
    return out


def leftover_name(edit: skill_sync.KeptEdit) -> str:
    """Where a folder no skill can be made of goes in the leftovers folder."""
    return "kept-skill-" + edit.dir.lstrip(".").split("-", 1)[-1]


@dataclass
class AdoptStats:
    adopted: list[str] = field(default_factory=list)
    #: Already adopted by an earlier run, or the same as one of the user's skills.
    duplicates: int = 0
    leftovers: list[str] = field(default_factory=list)
    #: Left claimed for the next adoption.
    deferred: int = 0


class KeptEditsPending(RuntimeError):
    """Edits set aside on a computer are not yet saved anywhere else."""


class _Leftover(Exception):
    """This folder will never be a skill; keep it for its owner."""


#: ``_adopt_one``'s answer for a folder confirmed absent since the claim.
_GONE = object()


@dataclass
class _Names:
    """What a new name must clear, read once per adoption and again after a
    create loses a name to a write the read did not see."""

    rows: dict[str, list[dict[str, Any]]]
    reserved: Collection[str]
    held: Collection[str]
    overrides: Mapping[str, str]
    #: Names a create was refused in this adoption.
    refused: set[str] = field(default_factory=set)

    @classmethod
    async def read(cls, user_id: str) -> "_Names":
        return cls(
            rows=await _rows_by_name(user_id),
            reserved=reserved_skill_names(),
            held=(await catalog_delivery(user_id)).names,
            overrides=await get_skill_command_overrides(user_id),
        )

    def taken(self, name: str) -> bool:
        return (
            name in self.rows
            or name in self.reserved
            or name in self.held
            or name in self.refused
            or name in set(self.overrides.values())
        )


async def _rows_by_name(user_id: str) -> dict[str, list[dict[str, Any]]]:
    rows: dict[str, list[dict[str, Any]]] = {}
    for row in await list_all_user_skills(user_id):
        rows.setdefault(row["name"], []).append(row)
    return rows


async def adopt_kept_edits(sandbox: "Sandbox", user_id: str) -> AdoptStats | None:
    """Adopt every edit set aside on ``sandbox``'s computer as an account
    skill of ``user_id``, the computer's owner. Never raises; None when
    another adoption for the user holds the lock or this one failed."""
    try:
        async with workspace_skill_sync_lock(lock_id(user_id)):
            return await asyncio.wait_for(
                _adopt(sandbox, user_id), timeout=ADOPT_TIMEOUT_SECONDS
            )
    except SkillSyncLockBusy:
        return None
    except Exception:
        logger.exception("[kept_edits] adoption failed (user=%s)", user_id)
        return None


async def adopt_before_teardown(sandbox: "Sandbox", user_id: str) -> None:
    """Adopt what ``sandbox``'s computer holds set aside before the sandbox
    is destroyed, where a machine backup does not reach. Raises
    :class:`KeptEditsPending` when any is left on the computer, so the
    caller keeps the sandbox: a busy lock, a failure or a folder deferred."""
    if not await _pending(sandbox):
        return
    await adopt_kept_edits(sandbox, user_id)
    left = await _pending(sandbox)
    if left:
        raise KeptEditsPending(f"{left} edited skill(s) on the computer are not saved yet")


async def _pending(sandbox: "Sandbox") -> int:
    """The count, where a count that cannot be read keeps the sandbox."""
    try:
        return await skill_sync.count_kept_edits(sandbox)
    except Exception as e:
        raise KeptEditsPending(f"the edited skills on the computer cannot be counted: {e}") from e


async def _adopt(sandbox: "Sandbox", user_id: str) -> AdoptStats:
    stats = AdoptStats()
    claimed = await skill_sync.claim_kept_edits(sandbox)
    if not claimed:
        return stats
    names = await _Names.read(user_id)
    base = skill_sync.skills_base(sandbox)
    for edit in claimed:
        # Settled one by one, so a run cut short by its timeout leaves the
        # next one only what it had not reached.
        try:
            created = await _adopt_one(sandbox, user_id, base, edit, names)
        except _Leftover as e:
            logger.info("[kept_edits] %s kept as a leftover: %s", edit.dir, e)
            settled = await skill_sync.settle_kept_edits(
                sandbox, leftover={edit.dir: leftover_name(edit)}
            )
            stats.leftovers.extend(settled.moved.values())
            stats.deferred += len(settled.failed)
            continue
        except Exception:
            logger.warning(
                "[kept_edits] %s stays claimed for the next adoption", edit.dir, exc_info=True
            )
            stats.deferred += 1
            continue
        if created is _GONE:
            continue
        settled = await skill_sync.settle_kept_edits(sandbox, remove=[edit.dir])
        stats.deferred += len(settled.failed)
        if created is None:
            stats.duplicates += 1
        else:
            stats.adopted.append(created)
    stats.leftovers.sort()
    if stats.adopted or stats.leftovers or stats.deferred:
        logger.info(
            "[kept_edits] user=%s adopted=%s duplicates=%d leftovers=%s deferred=%d",
            user_id,
            stats.adopted,
            stats.duplicates,
            stats.leftovers,
            stats.deferred,
        )
    return stats


async def _adopt_one(
    sandbox: "Sandbox",
    user_id: str,
    base: str,
    edit: skill_sync.KeptEdit,
    names: _Names,
) -> Any:
    """The name of the skill made of ``edit``; None when an account skill
    already holds it, ``_GONE`` when the folder is confirmed absent. Raises
    ``_Leftover`` for a folder that will never be one."""
    if not edit.name:
        raise _Leftover("its name carries no skill")
    try:
        # Read as the computer's edit check read it, links left out, so a
        # link beside the edit does not refuse the folder that check kept.
        raw = await download_folder(sandbox, posixpath.join(base, edit.dir), skip_links=True)
    except skill_sync.SkillSyncError as e:
        if e.code == "missing":
            # Absent since the claim: nothing to adopt, keep or remove.
            return _GONE
        if e.code in _DETERMINISTIC:
            raise _Leftover(str(e)) from e
        raise
    candidates = candidate_names(edit.name)
    as_named: dict[str, ValidatedSkill] = {}

    async def renamed(name: str) -> ValidatedSkill:
        """The edit as the skill ``name``: renamed, then validated."""
        if name not in as_named:
            try:
                archive = await asyncio.to_thread(
                    renamed_archive, raw, old=edit.name, new=name
                )
                validated = await asyncio.to_thread(
                    validate_skill_archive, archive, upload=True
                )
            except SkillValidationError as e:
                raise _Leftover(str(e)) from e
            if validated.name != name:
                raise _Leftover(f"its SKILL.md names {validated.name!r}")
            as_named[name] = validated
        return as_named[name]

    # Each pass either creates the skill or takes one more name out of play.
    for _ in range(MAX_CANDIDATES):
        if await _adopted_already(user_id, names, candidates, renamed):
            return None
        name = next((n for n in candidates if not names.taken(n)), None)
        if name is None:
            break
        validated = await renamed(name)
        try:
            row = await _create(user_id, validated)
        except (SkillNameTaken, SkillTriggerTaken):
            # Lost to a write the read did not see: another adoption whose
            # lock went with its connection, a concurrent upload, or a
            # trigger. Read again, since the winner may be this same edit.
            names.refused.add(name)
            names.rows = await _rows_by_name(user_id)
            continue
        names.rows.setdefault(name, []).append(row)
        return name
    raise _Leftover(f"no free name among {edit.name}-edited and the next {MAX_CANDIDATES - 1}")


async def _adopted_already(
    user_id: str,
    names: _Names,
    candidates: list[str],
    renamed: Callable[[str], Awaitable[ValidatedSkill]],
) -> bool:
    """Whether an account row at any of ``candidates`` holds the edit as
    renamed to that row's name. A workspace row blocks a name but adopts
    nothing: the edit would reach no other workspace.

    A match in the adoption's first read is read again before the folder is
    deleted on its word: an account write since (an upload over that name)
    takes no lock this adoption holds, and the row may no longer hold it."""

    def holds(rows: dict[str, list[dict[str, Any]]], name: str, content_hash: str) -> bool:
        return any(
            r.get("workspace_id") is None and r.get("content_hash") == content_hash
            for r in rows.get(name, ())
        )

    for name in candidates:
        if not any(r.get("workspace_id") is None for r in names.rows.get(name, ())):
            continue
        content_hash = (await renamed(name)).content_hash
        if holds(names.rows, name, content_hash):
            names.rows = await _rows_by_name(user_id)
            if holds(names.rows, name, content_hash):
                return True
    return False


async def _create(user_id: str, validated: ValidatedSkill) -> dict[str, Any]:
    """Insert ``validated`` as an account skill, turned off; never replaces
    a row."""
    archive_key: str | None = None
    archive_blob: bytes | None = None
    if skill_archive_storage.is_configured():
        archive_key = await skill_archive_storage.store_archive(
            user_id=user_id,
            content=validated.canonical_zip,
            content_hash=validated.content_hash,
        )
    elif len(validated.canonical_zip) > MAX_SKILL_INLINE_BLOB_BYTES:
        raise _Leftover("too large to store without object storage")
    else:
        archive_blob = validated.canonical_zip
    try:
        row, _ = await upsert_user_skill(
            user_id,
            validated.name,
            description=validated.description,
            license=validated.license,
            frontmatter=validated.frontmatter,
            allowed_tools=validated.allowed_tools,
            confirmed=True,
            content_hash=validated.content_hash,
            archive_key=archive_key,
            archive_blob=archive_blob,
            archive_bytes=len(validated.canonical_zip),
            file_count=validated.file_count,
            enabled=False,
            workspace_id=None,
            command=await upload_seed(user_id, validated, None),
            overwrite=False,
        )
    except SkillCapReached as e:
        await drop_archive_if_unused(user_id, archive_key)
        raise _Leftover(str(e)) from e
    except BaseException:
        await drop_archive_if_unused(user_id, archive_key)
        raise
    return row
