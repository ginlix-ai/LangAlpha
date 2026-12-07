"""The boot checks that the base chain and every pack on disk are migrated.

A server started on a database no one migrated for its build serves until a
write meets a check or a column its code relies on. ``alembic upgrade head``
moves the base chain alone, so a deployment that runs it in place of
``python -m src.packs.migrate upgrade`` leaves the packs' chains behind too.
Refusing the start names the command instead. A database ahead of the build
is served: an older build keeps serving on a newer schema while a deploy cuts
over. What reads as ahead is ``src.packs.migrate.standing``'s, the same
judgement ``upgrade`` leaves such a chain alone by. The checks only read, on every worker, and read each pack's chain from
its files' text, so a start loads neither Alembic nor SQLAlchemy.
"""

from __future__ import annotations

import logging
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from src.packs.migrate import (
    AHEAD,
    AT_HEAD,
    BASE_CHAIN,
    SEVERAL,
    UNKNOWN,
    UNRECORDED,
    Chain,
    standing,
)

logger = logging.getLogger(__name__)

COMMAND = "python -m src.packs.migrate upgrade"

#: The base chain's head, which the start holds the database to. An image
#: that serves need not carry ``migrations/`` (a deployment may migrate from
#: another), so the head is written here, and a unit test holds it to the
#: chain's. Base revisions are numbers rising along the chain, which is how a
#: revision this build does not have reads as behind it or ahead of it.
BASE_HEAD = "161"


class BaseMigrationsBehind(RuntimeError):
    """The database's base chain is behind this build's head."""


class PackMigrationsBehind(RuntimeError):
    """A pack on disk is behind its chain's head."""


@dataclass(frozen=True)
class Verdict:
    """What the start does about one chain: ``ok``, ``warn`` or ``refuse``."""

    outcome: str
    message: str = ""


def judge(
    chain: Chain,
    applied: tuple[str, ...] | None,
    order: Sequence[str],
    adopts: Mapping[str, bool],
    tables: Collection[str],
    present: Collection[str],
) -> Verdict:
    """The verdict on a chain whose version table holds ``applied`` (None
    when the table is absent), with ``order`` its revisions first to head,
    ``adopts`` each revision's ``adopts_existing``, ``tables`` what the pack
    declares and ``present`` which of them exist."""
    head = order[-1] if order else None
    found = standing(applied, head or "", width=chain.width, order=order)
    if found.state == SEVERAL:
        return Verdict(
            "refuse",
            f"the pack {chain.name!r}'s {chain.version_table} records more than one "
            f"revision ({', '.join(applied)}), and a linear chain records one; the "
            f"table is put right by hand, since {COMMAND} refuses it too",
        )
    if found.state == AT_HEAD:
        return Verdict("ok")
    if found.state == AHEAD:
        return Verdict(
            "warn",
            f"the pack {chain.name!r} is at revision {found.at} of its migration chain, "
            f"which this build does not have: a later build migrated it",
        )
    if found.state == UNKNOWN:
        return Verdict(
            "refuse",
            f"the pack {chain.name!r} is at revision {found.at} of its migration chain, "
            f"which this build neither has nor numbers after its head {head}",
        )
    # An empty version table is an unrecorded chain too: stepping a chain
    # down to base empties it and leaves the tables of an adopting one.
    if (
        found.state == UNRECORDED
        and all(adopts.get(revision, False) for revision in order)
        and set(tables) <= set(present)
    ):
        return Verdict(
            "warn",
            f"the pack {chain.name!r} has its tables and no revision in "
            f"{chain.version_table}, so its migration chain is unrecorded; run {COMMAND} to record it, which its next "
            f"revision will need",
        )
    return Verdict(
        "refuse",
        f"the pack {chain.name!r} is behind its migration chain, at {found.at or 'no revision'} "
        f"with its head at {head}; run {COMMAND}",
    )


def judge_base(applied: tuple[str, ...] | None, head: str = BASE_HEAD) -> Verdict:
    """The verdict on the base chain whose ``alembic_version`` holds
    ``applied`` (None when the table is absent), read from its numbers
    alone."""
    found = standing(applied, head, width=BASE_CHAIN.width)
    if found.state == SEVERAL:
        return Verdict(
            "refuse",
            f"alembic_version records more than one revision ({', '.join(applied)}), "
            f"and the base chain is linear and records one; the table is put right "
            f"by hand, since {COMMAND} refuses it too",
        )
    if found.state == AT_HEAD:
        return Verdict("ok")
    if found.state == AHEAD:
        return Verdict(
            "warn",
            f"the database's base migration chain is at revision {found.at}, which this "
            f"build does not have: a later build migrated it",
        )
    if found.state == UNKNOWN:
        return Verdict(
            "refuse",
            f"the database's base migration chain is at revision {found.at}, which this "
            f"build neither has nor numbers after its head {head}",
        )
    return Verdict(
        "refuse",
        f"the database's base migration chain is behind, at {found.at or 'no revision'} "
        f"with its head at {head}; run {COMMAND}",
    )


async def _applied(cur: Any, chain: Chain) -> tuple[str, ...] | None:
    from psycopg import sql

    await cur.execute("SELECT to_regclass(%s) IS NOT NULL AS present", (chain.version_table,))
    if not (await cur.fetchone())["present"]:
        return None
    await cur.execute(
        sql.SQL("SELECT version_num FROM {}").format(sql.Identifier(chain.version_table))
    )
    return tuple(sorted(row["version_num"] for row in await cur.fetchall()))


async def _present(cur: Any, tables: Sequence[str]) -> set[str]:
    await cur.execute(
        "SELECT name FROM unnest(%s::text[]) AS name WHERE to_regclass(name) IS NOT NULL",
        (list(tables),),
    )
    return {row["name"] for row in await cur.fetchall()}


async def check_base_migration(pool: Any) -> None:
    """Refuses the start when the database's base chain is behind this
    build's head, and logs a warning where it is ahead."""
    from psycopg.rows import dict_row

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            applied = await _applied(cur, BASE_CHAIN)
    verdict = judge_base(applied)
    if verdict.outcome == "warn":
        logger.warning(verdict.message)
    elif verdict.outcome == "refuse":
        raise BaseMigrationsBehind(verdict.message)


async def check_pack_migrations(pool: Any, chains: Sequence[Chain] | None = None) -> None:
    """Refuses the start when a pack on disk is behind its chain's head or
    its chain is not one line of revisions, and logs a warning where the
    start goes on regardless."""
    from psycopg.rows import dict_row

    from src.packs import pack_tables
    from src.packs.migrate import pack_chains

    chains = pack_chains() if chains is None else chains
    if not chains:
        return
    declared = pack_tables()
    refusals = []
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            for chain in chains:
                files = chain.files()
                applied = await _applied(cur, chain)
                tables = declared.get(chain.name, ())
                present = await _present(cur, tables) if not applied and tables else set()
                verdict = judge(chain, applied, files.order, files.adopts, tables, present)
                if verdict.outcome == "warn":
                    logger.warning(verdict.message)
                elif verdict.outcome == "refuse":
                    refusals.append(verdict.message)
    if refusals:
        raise PackMigrationsBehind("; ".join(refusals))


async def check_migrations(pool: Any) -> None:
    """The start's checks, the base chain's first: its refusal names the
    command that brings the packs' chains up as well."""
    await check_base_migration(pool)
    await check_pack_migrations(pool)
