"""The Drive's space rows (migrations 150 and 163): a person's own, and the
one each team and organization has, made the first time a member lists or
opens it. Who may reach a team's or organization's space is the account's
answer, never these rows'."""

from __future__ import annotations

import hashlib
import unicodedata
from collections.abc import Iterable
from typing import Any

from psycopg.errors import UniqueViolation

from src.server.database.drive.reads import fetch
from src.server.database.drive.records import (
    LIVE_SQL,
    ORG_FOLDER,
    TEAM_FOLDER_PREFIX,
    Space,
)

_COLUMNS = (
    "space_id::text AS space_id, kind, user_id, created_at, org_id, team_id, name, folder"
)

#: How long a name stands before another member's account may change it.
#: Members learn of a rename at different moments (each account is cached for
#: minutes), and without this the row would go back and forth between the old
#: name and the new with every listing until the last of them had.
_NAME_SETTLES_S = 600
#: The most characters a slug keeps, so a folder stays readable.
_SLUG_MAX = 60
#: The most UTF-8 bytes a slug keeps, half a path segment (255 bytes on
#: every file system), so the longest folder, a name's slug with its dotted
#: fallback, stays one whatever script the name or id is in.
_SLUG_MAX_BYTES = (255 - len(TEAM_FOLDER_PREFIX) - len(".")) // 2
#: The hex digits of a team id's digest its last folder carries.
_ID_DIGEST = 16


def _slug(name: str) -> str:
    """``name`` lower-cased, each run of characters that are not letters or
    digits in any script made one ``-``, trimmed. A combining mark stays with
    the letter it sits on, which in many scripts is part of the letter."""
    out: list[str] = []
    for ch in unicodedata.normalize("NFC", name).lower():
        if ch.isalnum() or unicodedata.category(ch).startswith("M"):
            out.append(ch)
        elif out and out[-1] != "-":
            out.append("-")
    cut = "".join(out)[:_SLUG_MAX].encode()[:_SLUG_MAX_BYTES]
    # ``ignore`` drops only a character the byte cut split, at the end.
    return cut.decode("utf-8", "ignore").strip("-")


def team_folders(name: str | None, team_id: str) -> tuple[str, ...]:
    """The folders a team's space takes, in order: its name's, then, where
    another team of the organization holds that, the same with the start of
    its id, then with a digest of the id. Both are joined by ``.``, which no
    slug yields, so no team's name can take those. Two ids can share a slug
    (``a_b`` and ``a-b``), so the last is a digest of the id as given, which
    no other team's is, and a team always finds a folder."""
    digest = hashlib.sha256(team_id.encode()).hexdigest()[:_ID_DIGEST]
    tag = _slug(team_id) or digest
    base = TEAM_FOLDER_PREFIX + (_slug(name or "") or tag[:8])
    return (base, f"{base}.{tag[:6]}", f"{base}.{digest}")


async def _one(where: str, params: dict[str, Any]) -> Space | None:
    found = await fetch(f"SELECT {_COLUMNS} FROM drive_spaces WHERE {where}", params)
    return Space(**found[0]) if found else None


async def _made(where: str, insert: str, tries: Iterable[dict[str, Any]]) -> Space:
    """The row ``where`` names, made on first use: ``insert``, which does
    nothing on a conflict, with each of ``tries`` in turn, the row read
    again after each, which also finds one another request made meanwhile."""
    tries = list(tries)
    found = await _one(where, tries[0])
    for params in tries:
        if found is not None:
            break
        # ``fetch`` reads rows, so the insert returns one where it landed.
        await fetch(f"{insert} RETURNING 1", params)
        found = await _one(where, params)
    if found is None:
        # Unreachable while every insert can land, as the last of
        # ``team_folders`` always can.
        raise RuntimeError(f"no drive space made for {tries[-1]}")
    return found


async def personal_space(user_id: str) -> Space:
    """The user's personal space, made on first use."""
    return await _made(
        "kind = 'personal' AND user_id = %(user_id)s",
        "INSERT INTO drive_spaces (kind, user_id) VALUES ('personal', %(user_id)s)"
        " ON CONFLICT (user_id) WHERE kind = 'personal' DO NOTHING",
        [{"user_id": user_id}],
    )


async def get_space(space_id: str) -> Space | None:
    return await _one("space_id = %(id)s", {"id": space_id})


async def org_space(org_id: str, name: str | None) -> Space:
    """The organization's space, made on first use, its name refreshed to
    ``name`` when that differs."""
    space = await _made(
        "kind = 'org' AND org_id = %(org)s",
        "INSERT INTO drive_spaces (kind, org_id, name, named_at, folder)"
        " VALUES ('org', %(org)s, %(name)s, now(), %(folder)s)"
        " ON CONFLICT (org_id) WHERE kind = 'org' DO NOTHING",
        [{"org": org_id, "name": name, "folder": ORG_FOLDER}],
    )
    if name and space.name != name:
        space = await _renamed(space, name, (space.folder,)) or space
    return space


async def team_space(org_id: str, team_id: str, name: str | None) -> Space:
    """The team's space, made on first use, its name and folder refreshed
    to ``name``'s when the name differs."""
    space = await _made(
        "kind = 'team' AND org_id = %(org)s AND team_id = %(team)s",
        # DO NOTHING on either key: the team's own row made meanwhile, or
        # its folder held by another team, which the next folder tries.
        "INSERT INTO drive_spaces (kind, org_id, team_id, name, named_at, folder)"
        " VALUES ('team', %(org)s, %(team)s, %(name)s, now(), %(folder)s)"
        " ON CONFLICT DO NOTHING",
        (
            {"org": org_id, "team": team_id, "name": name, "folder": folder}
            for folder in team_folders(name, team_id)
        ),
    )
    if name and space.name != name:
        space = await _renamed(space, name, team_folders(name, team_id)) or space
    return space


async def _renamed(space: Space, name: str, folders: tuple[str, ...]) -> Space | None:
    """``space`` under ``name`` and the first of ``folders`` no other space
    of its organization holds. None, leaving the row as it was, while a
    change holds the row (a refresh is never worth waiting behind a save,
    and the next listing makes it) or while its name has yet to settle."""
    for folder in folders:
        try:
            found = await fetch(
                "UPDATE drive_spaces SET name = %(name)s, folder = %(folder)s, named_at = now()"
                " WHERE space_id = (SELECT space_id FROM drive_spaces"
                "                    WHERE space_id = %(id)s AND (named_at IS NULL"
                "                      OR named_at < now() - make_interval(secs => %(settles)s))"
                "                    FOR UPDATE SKIP LOCKED)"
                f" RETURNING {_COLUMNS}",
                {"id": space.space_id, "name": name, "folder": folder, "settles": _NAME_SETTLES_S},
            )
        except UniqueViolation:
            continue
        return Space(**found[0]) if found else None
    return None


async def team_by_folder(org_id: str, folder: str) -> Space | None:
    return await _one(
        "kind = 'team' AND org_id = %(org)s AND folder = %(folder)s",
        {"org": org_id, "folder": folder},
    )


async def team_spaces(org_id: str, team_ids: list[str]) -> list[Space]:
    """The rows those of ``team_ids`` already have, in one read."""
    if not team_ids:
        return []
    found = await fetch(
        f"""
        SELECT {_COLUMNS}
          FROM drive_spaces
         WHERE kind = 'team'
           AND org_id = %(org)s
           AND team_id = ANY(%(teams)s)
        """,
        {"org": org_id, "teams": team_ids},
    )
    return [Space(**row) for row in found]


async def org_bytes(org_id: str) -> dict[str, int]:
    """The live bytes of each of the organization's spaces by id, which its
    one allowance counts. Only team and org rows name an organization."""
    rows = await fetch(
        f"""
        SELECT space_id::text AS space_id, {LIVE_SQL} AS live
          FROM drive_spaces
         WHERE org_id = %(org)s
        """,
        {"org": org_id},
    )
    return {r["space_id"]: int(r["live"]) for r in rows}
