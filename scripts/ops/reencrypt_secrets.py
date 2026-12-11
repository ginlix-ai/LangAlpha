"""Rewrite the secrets stored at rest under the current pgcrypto options.

Every column in ``ENCRYPTED_COLUMNS`` holds ``pgp_sym_encrypt`` output under
``BYOK_ENCRYPTION_KEY``. A value keeps the options it was written with until
something rewrites it, so when ``PGP_SYM_OPTIONS`` changes (AES-128 to
AES-256, say), rows written before stay on the old ones. This rewrites them in
place, under the same key.

A value is current when its first bytes are what ``pgp_sym_encrypt`` writes
under the current options: the OpenPGP symmetric-key packet's tag, length,
version, cipher, S2K mode and S2K digest, which hold no secret and are read
without the key. The database is asked for those bytes rather than this file
spelling them, so they follow ``PGP_SYM_OPTIONS``.

Usage:
    uv run python scripts/ops/reencrypt_secrets.py            # dry run: counts per column
    uv run python scripts/ops/reencrypt_secrets.py --apply    # rewrite, in batches

Safe while the application serves. Each batch is one UPDATE in a transaction
of its own that decrypts and re-encrypts inside the statement, limited to
values not yet current, so a write the application commits meanwhile is
either current already or re-read, never overwritten with an older value. A
rerun skips what is done, so a stopped run resumes by running it again. A
value that does not decrypt under the key is left as it is and counted.
Rows of ``user_vault_secrets`` and ``user_mcp_oauth_connections`` get a new
``updated_at`` from their tables' trigger.

Offline key rotation (application and tunnel gateway stopped):
    OLD_BYOK_ENCRYPTION_KEY=<old> BYOK_ENCRYPTION_KEY=<new> \\
        uv run python scripts/ops/reencrypt_secrets.py \\
        --rotate-from-env OLD_BYOK_ENCRYPTION_KEY --application-stopped --apply

decrypts every value with the old key and encrypts it with the new one, in one
transaction that holds every encrypted table's write lock: all of them move or
none do. Keys are read from the environment only, never from the command line.
A value the old key does not decrypt but the new one does was saved after the
key changed: it is left as it is and counted in the summary. A value neither
key decrypts stops the rotation with nothing changed.
Beyond these tables the key also seals MCP connects waiting in Redis, which
then fail and are started again, and keys each user's Claude Code device id,
which changes once.

Connects with the DB_* variables (``_db.py``). Never prints a key or a value.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.errors import ExternalRoutineInvocationException

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.ops._db import build_db_uri  # noqa: E402
from src.server.database.encrypted_columns import (  # noqa: E402  import-free by design
    ENCRYPTED_COLUMNS,
    PGP_SYM_OPTIONS,
    EncryptedColumn,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("reencrypt_secrets")

KEY_ENV = "BYOK_ENCRYPTION_KEY"
# Tag (new-format, symmetric-key session key packet), length, version, cipher,
# S2K mode, S2K digest. The salt and iteration count follow and vary per value.
HEADER_LEN = 6
_CIPHERS = {7: "aes128", 8: "aes192", 9: "aes256", 2: "3des", 3: "cast5", 4: "bf"}
_DIGESTS = {1: "md5", 2: "sha1", 3: "ripemd160", 8: "sha256", 9: "sha384", 10: "sha512"}


def describe(header: bytes) -> str:
    """``aes128/sha1`` for a pgcrypto symmetric-key packet header, else ``unrecognised``."""
    if len(header) == HEADER_LEN and header[0] == 0xC3 and header[2] == 4:
        cipher = _CIPHERS.get(header[3], f"cipher {header[3]}")
        digest = _DIGESTS.get(header[5], f"digest {header[5]}")
        return f"{cipher}/{digest}"
    return "unrecognised"


def _rewrite_expr(column: EncryptedColumn) -> sql.Composable:
    """The column's value re-encrypted: decrypted with %(old)s, encrypted with %(new)s."""
    return sql.SQL("pgp_sym_encrypt(pgp_sym_decrypt({col}, %(old)s), %(new)s, {options})").format(
        col=sql.Identifier(column.column), options=sql.Literal(PGP_SYM_OPTIONS)
    )


def _not_current(column: EncryptedColumn) -> sql.Composable:
    return sql.SQL("{col} IS NOT NULL AND substring({col} from 1 for {n}) <> %(header)s").format(
        col=sql.Identifier(column.column), n=sql.Literal(HEADER_LEN)
    )


def _key_tuple(column: EncryptedColumn) -> sql.Composable:
    return sql.SQL("({})").format(sql.SQL(", ").join(map(sql.Identifier, column.key)))


async def current_header(conn: psycopg.AsyncConnection) -> bytes:
    cur = await conn.execute(
        sql.SQL("SELECT substring(pgp_sym_encrypt('', 'probe', {options}) from 1 for {n})").format(
            options=sql.Literal(PGP_SYM_OPTIONS), n=sql.Literal(HEADER_LEN)
        )
    )
    return bytes((await cur.fetchone())[0])


async def census(conn: psycopg.AsyncConnection, column: EncryptedColumn) -> dict[str, int]:
    """How many values the column holds, by the options they were written with."""
    cur = await conn.execute(
        sql.SQL(
            "SELECT substring({col} from 1 for {n}) AS header, count(*) FROM {table} "
            "WHERE {col} IS NOT NULL GROUP BY 1"
        ).format(
            col=sql.Identifier(column.column),
            table=sql.Identifier(column.table),
            n=sql.Literal(HEADER_LEN),
        )
    )
    counts: dict[str, int] = {}
    for header, n in await cur.fetchall():
        label = describe(bytes(header))
        counts[label] = counts.get(label, 0) + n
    return counts


async def decrypts(
    conn: psycopg.AsyncConnection, column: EncryptedColumn, key: str, header: bytes
) -> bool | None:
    """Whether one stored value, not yet current if there is one, decrypts under
    ``key``; None when the column is empty. A sample: --apply reports each value
    that does not."""
    query = sql.SQL(
        "SELECT pgp_sym_decrypt({col}, %(key)s) IS NOT NULL FROM {table} "
        "WHERE {col} IS NOT NULL "
        "ORDER BY substring({col} from 1 for {n}) = %(header)s LIMIT 1"
    ).format(
        col=sql.Identifier(column.column),
        table=sql.Identifier(column.table),
        n=sql.Literal(HEADER_LEN),
    )
    try:
        cur = await conn.execute(query, {"key": key, "header": header})
    except ExternalRoutineInvocationException:
        return False
    return None if await cur.fetchone() is None else True


async def rewrite_column(
    conn: psycopg.AsyncConnection,
    column: EncryptedColumn,
    *,
    key: str,
    header: bytes,
    batch_size: int,
    pause: float,
) -> tuple[int, int]:
    """Re-encrypt the column's values that are not current. Returns (rewritten, skipped).

    ``conn`` is in autocommit: each UPDATE is a transaction of its own and
    holds its rows' locks only for its own duration.
    """
    table, keys = sql.Identifier(column.table), _key_tuple(column)
    params = {"old": key, "new": key, "header": header}
    rewritten = skipped = 0
    after: tuple | None = None
    while True:
        query = sql.SQL("SELECT {cols} FROM {table} WHERE {stale}").format(
            cols=sql.SQL(", ").join(map(sql.Identifier, column.key)),
            table=table,
            stale=_not_current(column),
        )
        page_params: dict = {"header": header}
        if after is not None:
            query += sql.SQL(" AND {keys} > ({marks})").format(
                keys=keys, marks=sql.SQL(", ").join(sql.Placeholder(f"a{i}") for i in range(len(after)))
            )
            page_params.update({f"a{i}": v for i, v in enumerate(after)})
        query += sql.SQL(" ORDER BY {cols} LIMIT {n}").format(
            cols=sql.SQL(", ").join(map(sql.Identifier, column.key)), n=sql.Literal(batch_size)
        )
        page = [tuple(row) for row in await (await conn.execute(query, page_params)).fetchall()]
        if not page:
            return rewritten, skipped
        after = page[-1]
        try:
            rewritten += await _update_rows(conn, column, page, params)
        except ExternalRoutineInvocationException:
            # A value in the page does not decrypt under the key: take the
            # page one row at a time, so the rest still move.
            for row in page:
                try:
                    rewritten += await _update_rows(conn, column, [row], params)
                except ExternalRoutineInvocationException:
                    skipped += 1
                    logger.warning(
                        "%s.%s: the value at %s=%s does not decrypt under the key; left as it is",
                        column.table, column.column, column.key, row,
                    )
        if pause:
            await asyncio.sleep(pause)


async def _update_rows(
    conn: psycopg.AsyncConnection, column: EncryptedColumn, rows: list[tuple], params: dict
) -> int:
    width = len(column.key)
    marks = sql.SQL(", ").join(
        sql.SQL("({})").format(sql.SQL(", ").join(sql.Placeholder(f"k{r}_{c}") for c in range(width)))
        for r in range(len(rows))
    )
    # The decrypt reads the row version the UPDATE locks: a write committed
    # since the page was read is re-checked against the filter and, if it is
    # still not current, re-encrypted from what it now holds.
    query = sql.SQL("UPDATE {table} SET {col} = {value} WHERE {keys} IN ({marks}) AND {stale}").format(
        table=sql.Identifier(column.table),
        col=sql.Identifier(column.column),
        value=_rewrite_expr(column),
        keys=_key_tuple(column),
        marks=marks,
        stale=_not_current(column),
    )
    bound = dict(params)
    bound.update({f"k{r}_{c}": v for r, row in enumerate(rows) for c, v in enumerate(row)})
    cur = await conn.execute(query, bound)
    return cur.rowcount


async def _rotate_row_by_row(
    conn: psycopg.AsyncConnection, column: EncryptedColumn, *, old_key: str, new_key: str
) -> tuple[int, int]:
    """Rotate the column's values one at a time, each under its own savepoint.
    Returns (rotated, already_rotated): a value the old key does not decrypt
    but the new key does was saved after the key changed and is left as it is.
    A value neither key decrypts raises."""
    table, keys = sql.Identifier(column.table), _key_tuple(column)
    where = sql.SQL("{keys} = ({marks})").format(
        keys=keys, marks=sql.SQL(", ").join(sql.Placeholder(f"k{i}") for i in range(len(column.key)))
    )
    rows_query = sql.SQL("SELECT {cols} FROM {table} WHERE {col} IS NOT NULL ORDER BY {cols}").format(
        cols=sql.SQL(", ").join(map(sql.Identifier, column.key)),
        table=table,
        col=sql.Identifier(column.column),
    )
    update = sql.SQL("UPDATE {table} SET {col} = {value} WHERE {where}").format(
        table=table, col=sql.Identifier(column.column), value=_rewrite_expr(column), where=where
    )
    probe = sql.SQL("SELECT pgp_sym_decrypt({col}, %(new)s) IS NOT NULL FROM {table} WHERE {where}").format(
        col=sql.Identifier(column.column), table=table, where=where
    )
    rotated = already = 0
    for row in [tuple(r) for r in await (await conn.execute(rows_query)).fetchall()]:
        bound = {f"k{i}": v for i, v in enumerate(row)}
        try:
            async with conn.transaction():
                await conn.execute(update, {**bound, "old": old_key, "new": new_key})
            rotated += 1
            continue
        except ExternalRoutineInvocationException:
            pass
        try:
            async with conn.transaction():
                await conn.execute(probe, {**bound, "new": new_key})
        except ExternalRoutineInvocationException:
            logger.error(
                "%s.%s: the value at %s=%s decrypts under neither key; nothing was changed",
                column.table, column.column, column.key, row,
            )
            raise
        already += 1
    return rotated, already


async def rotate(
    conn: psycopg.AsyncConnection, *, old_key: str, new_key: str
) -> tuple[dict[str, int], int]:
    """Every value from ``old_key`` to ``new_key`` under the current options, all or none.

    Returns (rotated per column, count of values left as they are because they
    already decrypt under ``new_key``).
    """
    moved: dict[str, int] = {}
    already = 0
    async with conn.transaction():
        tables = sorted({c.table for c in ENCRYPTED_COLUMNS})
        # EXCLUSIVE blocks writes and lets reads through: no value is written
        # under either key while the transaction runs.
        await conn.execute(
            sql.SQL("LOCK TABLE {} IN EXCLUSIVE MODE").format(
                sql.SQL(", ").join(map(sql.Identifier, tables))
            )
        )
        for column in ENCRYPTED_COLUMNS:
            query = sql.SQL("UPDATE {table} SET {col} = {value} WHERE {col} IS NOT NULL").format(
                table=sql.Identifier(column.table),
                col=sql.Identifier(column.column),
                value=_rewrite_expr(column),
            )
            try:
                # A savepoint, so a failed statement leaves the transaction usable.
                async with conn.transaction():
                    cur = await conn.execute(query, {"old": old_key, "new": new_key})
                moved[f"{column.table}.{column.column}"] = cur.rowcount
            except ExternalRoutineInvocationException:
                # Some value is not under the old key: find out which, one by one.
                moved[f"{column.table}.{column.column}"], extra = await _rotate_row_by_row(
                    conn, column, old_key=old_key, new_key=new_key
                )
                already += extra
    return moved, already


async def _other_sessions(conn: psycopg.AsyncConnection) -> int:
    cur = await conn.execute(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
        "AND pid <> pg_backend_pid() AND backend_type = 'client backend'"
    )
    return (await cur.fetchone())[0]


def _env_key(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"{name} is not set")
    return value


async def _run(args: argparse.Namespace) -> int:
    new_key = _env_key(KEY_ENV)
    old_key = _env_key(args.rotate_from_env) if args.rotate_from_env else new_key
    rotating = args.rotate_from_env is not None
    if rotating and old_key == new_key:
        raise SystemExit(f"{args.rotate_from_env} and {KEY_ENV} hold the same key")
    if rotating and args.apply and not args.application_stopped:
        raise SystemExit(
            "Rotation rewrites every value under a new key: stop the application and the "
            "tunnel gateway first, then pass --application-stopped"
        )

    async with await psycopg.AsyncConnection.connect(build_db_uri(), autocommit=True) as conn:
        header = await current_header(conn)
        logger.info("current options %r write values headed %s (%s)",
                    PGP_SYM_OPTIONS, header.hex(), describe(header))
        remaining = 0
        unreadable = 0
        for column in ENCRYPTED_COLUMNS:
            counts = await census(conn, column)
            total = sum(counts.values())
            current = counts.get(describe(header), 0)
            stale = total if rotating else total - current
            remaining += stale
            ok = await decrypts(conn, column, old_key, header)
            if ok is False and rotating:
                # A value saved after the key changed is under the new key.
                ok = await decrypts(conn, column, new_key, header)
            if ok is False:
                unreadable += 1
            logger.info(
                "%-45s total=%-6d %s=%-6d to_rewrite=%-6d %s%s",
                f"{column.table}.{column.column}", total, describe(header), current, stale,
                " ".join(f"{k}={v}" for k, v in sorted(counts.items()) if k != describe(header)),
                "  (a value does not decrypt under the key)" if ok is False else "",
            )
        if not args.apply:
            logger.info("dry run: %d value(s) to rewrite. Pass --apply to rewrite them.", remaining)
            return 1 if unreadable else 0

        if rotating:
            if unreadable:
                logger.error("a column holds a value neither key decrypts; nothing was changed")
                return 1
            others = await _other_sessions(conn)
            if others:
                logger.warning("%d other session(s) are connected to this database", others)
            moved, already = await rotate(conn, old_key=old_key, new_key=new_key)
            for name, n in moved.items():
                logger.info("%-45s rotated=%d", name, n)
            logger.info(
                "rotated %d value(s); %d already under the new key were left as they are; "
                "start the application with the new key",
                sum(moved.values()), already,
            )
            return 0

        total_rewritten = total_skipped = 0
        for column in ENCRYPTED_COLUMNS:
            rewritten, skipped = await rewrite_column(
                conn, column, key=new_key, header=header,
                batch_size=args.batch_size, pause=args.pause,
            )
            total_rewritten += rewritten
            total_skipped += skipped
            logger.info("%-45s rewritten=%d skipped=%d",
                        f"{column.table}.{column.column}", rewritten, skipped)
        logger.info("rewrote %d value(s), skipped %d that do not decrypt under the key",
                    total_rewritten, total_skipped)
        # A column whose sampled value did not decrypt fails the run as the
        # dry run does, even when every value is current and none was read.
        return 1 if total_skipped or unreadable else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--apply", action="store_true", help="rewrite; without it, only count")
    parser.add_argument("--batch-size", type=int, default=200, help="rows per UPDATE (default 200)")
    parser.add_argument("--pause", type=float, default=0.0, help="seconds between batches")
    parser.add_argument(
        "--rotate-from-env", metavar="VAR",
        help=f"offline rotation: the environment variable holding the old key ({KEY_ENV} holds the new)",
    )
    parser.add_argument(
        "--application-stopped", action="store_true",
        help="confirm that nothing else uses the database's encrypted tables (required to rotate)",
    )
    args = parser.parse_args(argv)
    if args.batch_size < 1:
        parser.error("--batch-size must be at least 1")
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
