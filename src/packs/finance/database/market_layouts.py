"""Private layout drafts never replace the saved revision until accepted."""

from datetime import datetime
from uuid import UUID

from psycopg.rows import dict_row

from src.server.pack_api.db import SafeJson, get_db_connection, lock_user_writes


class Conflict(ValueError):
    pass


_FIELDS = """id, layout, revision, target_id, base_revision, updated_at,
    jsonb_path_query_array(history, '$[*].preview_id') AS preview_ids"""


async def library(user: str):
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT {_FIELDS} FROM finance_market_layouts WHERE user_id=%s ORDER BY updated_at DESC",
            (user,),
        )
        return await cur.fetchall()


async def _read(cur, user, key):
    await cur.execute(
        f"SELECT {_FIELDS}, history FROM finance_market_layouts WHERE user_id=%s AND id=%s",
        (user, key),
    )
    row = await cur.fetchone()
    if not row:
        raise LookupError("Layout not found")
    return row


async def get(user: str, key: UUID):
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        # Accepted proposal links follow the saved layout while retained in history.
        await cur.execute(
            f"""SELECT {_FIELDS}, history FROM finance_market_layouts
                WHERE user_id=%s AND (id=%s OR history @> %s::jsonb)""",
            (user, key, SafeJson([{"preview_id": str(key)}])),
        )
        row = await cur.fetchone()
        if not row:
            raise LookupError("Layout not found")
        return row


async def _check(cur, user, key, version):
    current = await _read(cur, user, key)
    if not current["revision"] or current["revision"] != version:
        raise Conflict(
            "The saved layout changed. Open its latest revision before editing."
        )
    return current


async def _room(cur, user, draft):
    await cur.execute(
        "SELECT count(*) AS n FROM finance_market_layouts WHERE user_id=%s AND (revision=0)=%s",
        (user, draft),
    )
    if (await cur.fetchone())["n"] >= 50:
        raise Conflict(
            "Remove an old preview first." if draft else "Remove an old layout first."
        )


async def _draft(cur, user, key, seen):
    row = await _read(cur, user, key)
    if row["revision"] or row["updated_at"] != seen:
        raise Conflict("This preview has changed. Reopen it before continuing.")
    return row


async def propose(
    user: str,
    layout: dict,
    target: UUID | None,
    version: int | None,
    draft: UUID | None,
    seen: datetime | None,
):
    async with (
        get_db_connection() as conn,
        conn.transaction(),
        conn.cursor(row_factory=dict_row) as cur,
    ):
        await lock_user_writes(cur, user)
        if draft:
            pending = await _draft(cur, user, draft, seen)
            if target and (target, version) != (
                pending["target_id"],
                pending["base_revision"],
            ):
                raise Conflict("A preview cannot change which layout it updates.")
            target, version = pending["target_id"], pending["base_revision"]
        if target:
            await _check(cur, user, target, version)
        if draft:
            await cur.execute(
                f"""UPDATE finance_market_layouts SET layout=%s, updated_at=clock_timestamp()
                    WHERE user_id=%s AND id=%s RETURNING {_FIELDS}""",
                (SafeJson(layout), user, draft),
            )
            return await cur.fetchone()
        await _room(cur, user, True)
        await cur.execute(
            f"""INSERT INTO finance_market_layouts(user_id,layout,revision,target_id,base_revision)
                VALUES (%s,%s,0,%s,%s) RETURNING {_FIELDS}""",
            (user, SafeJson(layout), target, version),
        )
        return await cur.fetchone()


async def save(
    user: str,
    layout: dict,
    target: UUID | None,
    version: int | None,
    draft: UUID | None,
    seen: datetime | None,
):
    async with (
        get_db_connection() as conn,
        conn.transaction(),
        conn.cursor(row_factory=dict_row) as cur,
    ):
        await lock_user_writes(cur, user)
        if draft:
            pending = await _draft(cur, user, draft, seen)
            if (
                pending["target_id"],
                pending["base_revision"],
            ) != (target, version):
                raise Conflict("This preview has already changed.")
        await cur.execute(
            """SELECT 1 FROM finance_market_layouts WHERE user_id=%s AND revision>0
               AND id IS DISTINCT FROM %s AND lower(layout->>'name')=lower(%s)""",
            (user, target, layout["name"]),
        )
        if await cur.fetchone():
            raise Conflict(
                "You already have a layout with that name. Choose another name."
            )
        if target:
            current = await _check(cur, user, target, version)
            previous = {key: current[key] for key in ("revision", "layout")}
            if draft:
                previous["preview_id"] = str(draft)
            history = [previous, *current["history"][:9]]
            await cur.execute(
                f"""UPDATE finance_market_layouts SET layout=%s, revision=revision+1,
                    history=%s, updated_at=now() WHERE user_id=%s AND id=%s RETURNING {_FIELDS}""",
                (SafeJson(layout), SafeJson(history), user, target),
            )
        else:
            await _room(cur, user, False)
            if draft:
                await cur.execute(
                    f"""UPDATE finance_market_layouts SET layout=%s, revision=1, updated_at=now()
                        WHERE user_id=%s AND id=%s RETURNING {_FIELDS}""",
                    (SafeJson(layout), user, draft),
                )
            else:
                await cur.execute(
                    f"""INSERT INTO finance_market_layouts(user_id,layout,revision)
                        VALUES (%s,%s,1) RETURNING {_FIELDS}""",
                    (user, SafeJson(layout)),
                )
        result = await cur.fetchone()
        if target and draft:
            await cur.execute(
                "DELETE FROM finance_market_layouts WHERE user_id=%s AND id=%s",
                (user, draft),
            )
        return result


async def remove(user: str, key: UUID, revision: int, seen: datetime | None):
    async with (
        get_db_connection() as conn,
        conn.transaction(),
        conn.cursor(row_factory=dict_row) as cur,
    ):
        await lock_user_writes(cur, user)
        current = (
            await _read(cur, user, key)
            if revision
            else await _draft(cur, user, key, seen)
        )
        if current["revision"] != revision:
            raise Conflict(
                "The layout changed. Check the latest revision before deleting it."
            )
        await cur.execute(
            "DELETE FROM finance_market_layouts WHERE user_id=%s AND id=%s", (user, key)
        )
