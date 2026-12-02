"""The boot check that every pack on disk has its migration chain applied.

``alembic upgrade head`` moves the base chain alone, so a deployment that
runs it in place of ``python -m src.packs.migrate upgrade`` leaves the packs'
chains behind. Refusing the start names the command, where serving would fail
later on a request that meets a missing table or column. It only reads, on
every worker, and reads each chain from its files' text, so a start loads
neither Alembic nor SQLAlchemy.
"""

from __future__ import annotations

import logging
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from src.packs.migrate import Chain

logger = logging.getLogger(__name__)

COMMAND = "python -m src.packs.migrate upgrade"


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
    if applied is not None and len(applied) > 1:
        return Verdict(
            "refuse",
            f"the pack {chain.name!r}'s {chain.version_table} records more than one "
            f"revision ({', '.join(applied)}), and a linear chain records one; the "
            f"table is put right by hand, since {COMMAND} refuses it too",
        )
    at = applied[0] if applied else None
    if at == head:
        return Verdict("ok")
    if at is not None and at not in order:
        return Verdict(
            "warn",
            f"the pack {chain.name!r} is at revision {at} of its migration chain, which "
            f"this build does not have: a later build migrated it",
        )
    # An empty version table is an unrecorded chain too: stepping a chain
    # down to base empties it and leaves the tables of an adopting one.
    if (
        not applied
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
        f"the pack {chain.name!r} is behind its migration chain, at {at or 'no revision'} "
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
