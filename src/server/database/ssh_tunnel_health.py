"""What a tunneled machine's helper says of itself, kept on its tunnel's row
(migration 168): the gateway's fold of its control channel, its signed
failure reports, the diagnostics its owner asks for, and whether it is kept
awake. Folded and read by ``contracts/tunnel_health``; the tunnel's
liveness stays in ``ssh_tunnels``, which the gateway alone writes. A crash
counted with no change of status waits on the row for the owner to be told
(``health_untold_at``, migration 170), since the gateway has no feed of its
own to tell them on.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, AsyncIterator, Callable, Dict, List, Mapping, Optional

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Json

from src.server.contracts import tunnel_health
from src.server.database.pool import get_db_connection, get_db_connection_string
from src.server.database.ssh_tunnels import LIVE_SQL

# Where any worker asks the gateway to send a machine something: a NOTIFY on
# this channel naming the tunnel and what to send (``KICKS``), which the
# gateway builds from the tunnel's row. The workers hold no connection to a
# machine; the one process that does listens here.
GATEWAY_CONTROL_CHANNEL = "ssh_gateway_control"
KICK_SETTINGS = "settings"
KICK_COLLECT = "collect"
KICK_INVENTORY = "inventory_v1"
KICKS = frozenset({KICK_SETTINGS, KICK_COLLECT, KICK_INVENTORY})
# A NOTIFY listener on a connection gone half-open would wait for asks
# forever; TCP keepalives find it out within about a minute and a half.
_LISTEN_KEEPALIVES = dict(
    keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=6
)

_HEALTH_COLUMNS = (
    "health, health_detail, health_since, helper_version, helper_os, unclean_runs, drops"
)


def kick_sql(send: str) -> str:
    """SQL notifying the gateway, at commit, to send *send* to the machine of
    the row a CTE named ``kicked`` returned (with its ``tunnel_id``)."""
    assert send in KICKS
    return (
        "SELECT pg_notify("
        f"'{GATEWAY_CONTROL_CHANNEL}', "
        f"json_build_object('tunnel_id', tunnel_id::text, 'send', '{send}')::text"
        ") FROM kicked"
    )


def _health_values(new: tunnel_health.Stored) -> Dict[str, Any]:
    return {
        "health": new.health,
        "health_detail": Json(new.detail),
        "health_since": new.since,
        "helper_version": new.helper_version,
        "helper_os": new.helper_os,
        "unclean_runs": list(new.unclean),
    }


_SET_HEALTH = (
    "health = %(health)s, health_detail = %(health_detail)s, "
    "health_since = %(health_since)s, helper_version = %(helper_version)s, "
    "helper_os = %(helper_os)s, unclean_runs = %(unclean_runs)s::timestamptz[]"
)


async def _rewrite_health(
    tunnel_id: str,
    change: Callable[[tunnel_health.Stored, Mapping[str, Any]], Optional[tunnel_health.Stored]],
    *,
    reported: bool = False,
) -> Optional[str]:
    """Write the tunnel's stored health as *change* leaves it, under the
    row's lock, so the gateway's fold and a signed report landing together
    apply in order. *change* is given the health as stored and the row, with
    ``live`` and the database's ``now``, and None leaves it as it was;
    ``reported`` stamps the write as a report's. The tunnel's owner, or None
    when the row is gone."""
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {_HEALTH_COLUMNS}, user_id, reported_at, {LIVE_SQL} AS live, "
                "NOW() AS now "
                "FROM ssh_tunnels WHERE tunnel_id = %s::uuid FOR UPDATE",
                (tunnel_id,),
            )
            row = await cur.fetchone()
            if row is None:
                return None
            stored = tunnel_health.Stored.of(row)
            new = change(stored, row)
            if new is not None:
                stamp = "reported_at = NOW(), " if reported else ""
                # Neither a crash nor a drop moves a status: the helper is back
                # within its grace, so the owner is told through
                # take_untold_health. A drop is read only while the machine is
                # connected, so it is its next hello that has something to tell.
                back = new.health == tunnel_health.CONNECTED != stored.health
                since = row["now"] - tunnel_health.DROPS_WINDOW
                dropped = back and any(t > since for t in row["drops"] or ())
                if set(new.unclean) - set(stored.unclean) or dropped:
                    stamp += "health_untold_at = NOW(), "
                await cur.execute(
                    f"UPDATE ssh_tunnels SET {stamp}{_SET_HEALTH} "
                    "WHERE tunnel_id = %(tunnel_id)s::uuid",
                    {**_health_values(new), "tunnel_id": tunnel_id},
                )
            return row["user_id"]


async def record_control(
    tunnel_id: str,
    word: List[Mapping[str, Any]],
    *,
    continues: bool = False,
    held: bool = True,
) -> None:
    """Write the word of the login that speaks for a tunnel's machine, what
    its helper said on its control channel (``ControlSession.word``), as the
    tunnel's stored health in place of any other login's; ``continues`` when
    the row holds that login's earlier word (``tunnel_health.spoken``).

    A word written once its login is gone (``held`` False) does not stand
    over a signed report made after the latest of it was heard: the report
    is the machine's newer word."""

    def change(stored: tunnel_health.Stored, row: Mapping[str, Any]):
        if not held and not row["live"] and _reported_after(row, word):
            return None
        new = tunnel_health.spoken(stored, word, row["now"], continues=continues)
        return new if new != stored else None

    await _rewrite_health(tunnel_id, change)


def _reported_after(row: Mapping[str, Any], word: List[Mapping[str, Any]]) -> bool:
    reported = row.get("reported_at")
    heard = [m["heard_at"] for m in word if isinstance(m.get("heard_at"), datetime)]
    return reported is not None and (not heard or reported > max(heard))


async def take_untold_health() -> List[str]:
    """The owners of the tunnels whose helper's crash count grew since the
    last take, each once, with the stamps cleared: of two takes at once each
    row goes to one, so its owner is told by one."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "UPDATE ssh_tunnels SET health_untold_at = NULL "
                "WHERE health_untold_at IS NOT NULL RETURNING user_id"
            )
            return sorted({row["user_id"] for row in await cur.fetchall()})


async def tunnel_public_key(tunnel_id: str) -> Optional[str]:
    """The key a tunnel logs in with, which signs its reports; None when the
    tunnel is gone."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT public_key FROM ssh_tunnels WHERE tunnel_id = %s::uuid",
                (tunnel_id,),
            )
            row = await cur.fetchone()
            return row["public_key"] if row else None


async def record_report(tunnel_id: str, report: Mapping[str, Any]) -> Optional[str]:
    """Write a signed failure report, its validated body as JSON, as the
    tunnel's health; the tunnel's owner, or None when the row is gone. A tunnel that is live
    meanwhile keeps its health, and is not counted as reported, since a
    later drop with no word must read silent on time: the report was sent
    while it was down."""

    def change(stored: tunnel_health.Stored, row: Mapping[str, Any]):
        return None if row["live"] else tunnel_health.from_report(stored, report, row["now"])

    return await _rewrite_health(tunnel_id, change, reported=True)


async def ask_diagnostics(tunnel_id: str, ask_id: str, *, logs: bool) -> bool:
    """Record the owner's ask for diagnostics in place of the last answer,
    and have the gateway send it to the machine; False when the tunnel is
    gone. Whether logs were asked lives with the ask, so an answer carrying
    log lines nobody asked for drops them (:func:`record_diagnostics`)."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "WITH kicked AS (UPDATE ssh_tunnels SET diagnostics = jsonb_build_object("
                "'id', %(id)s::text, 'logs', %(logs)s::boolean, 'asked_at', NOW()), "
                "diagnostics_at = NULL WHERE tunnel_id = %(tunnel_id)s::uuid "
                f"RETURNING tunnel_id) {kick_sql(KICK_COLLECT)}",
                {"id": ask_id, "logs": logs, "tunnel_id": tunnel_id},
            )
            return await cur.fetchone() is not None


async def diagnostics_ask(tunnel_id: str) -> Optional[Dict[str, Any]]:
    """The tunnel's ask for diagnostics not answered yet, as ``id`` and
    ``logs``; None when there is none."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT diagnostics->>'id' AS id, "
                "COALESCE((diagnostics->>'logs')::boolean, FALSE) AS logs "
                "FROM ssh_tunnels WHERE tunnel_id = %s::uuid "
                "AND diagnostics->>'id' IS NOT NULL AND diagnostics_at IS NULL",
                (tunnel_id,),
            )
            return await cur.fetchone()


async def record_diagnostics(
    tunnel_id: str,
    ask_id: str,
    checks: List[Dict[str, Any]],
    log_tail: Optional[List[str]],
) -> bool:
    """The diagnostics the tunnel's helper sent back for the ask *ask_id*,
    its log lines kept only when that ask wanted them. False when it is not
    the tunnel's ask, and nothing is kept."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE ssh_tunnels SET diagnostics_at = NOW(), "
                "diagnostics = diagnostics || jsonb_build_object("
                "'checks', %(checks)s::jsonb, 'log_tail', CASE WHEN "
                "(diagnostics->>'logs')::boolean THEN %(log_tail)s::jsonb END) "
                "WHERE tunnel_id = %(tunnel_id)s::uuid AND diagnostics->>'id' = %(id)s",
                {
                    "checks": Json(checks),
                    "log_tail": Json(log_tail),
                    "tunnel_id": tunnel_id,
                    "id": ask_id,
                },
            )
            return cur.rowcount > 0


async def get_diagnostics(tunnel_id: str) -> Optional[Dict[str, Any]]:
    """The tunnel's last answered diagnostics, with when they came; None
    before any, or while an ask since is unanswered."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT diagnostics, diagnostics_at FROM ssh_tunnels "
                "WHERE tunnel_id = %s::uuid AND diagnostics_at IS NOT NULL",
                (tunnel_id,),
            )
            return await cur.fetchone()


async def set_keep_awake(tunnel_id: str, keep_awake: bool) -> bool:
    """Whether the tunnel's machine is kept awake, as its owner asked, sent
    to it by the gateway at commit; False when the tunnel is gone."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "WITH kicked AS (UPDATE ssh_tunnels SET keep_awake = %s "
                f"WHERE tunnel_id = %s::uuid RETURNING tunnel_id) {kick_sql(KICK_SETTINGS)}",
                (keep_awake, tunnel_id),
            )
            return await cur.fetchone() is not None


async def tunnel_keep_awake(tunnel_id: str) -> Optional[bool]:
    """Whether the owner asked that the tunnel's machine be kept awake; None
    when never asked, or the tunnel is gone."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT keep_awake FROM ssh_tunnels WHERE tunnel_id = %s::uuid",
                (tunnel_id,),
            )
            row = await cur.fetchone()
            return None if row is None else row["keep_awake"]


async def control_requests(listening: Callable[[], None]) -> AsyncIterator[str]:
    """What the workers ask the gateway to send (:data:`KICKS`), as they
    come, on a connection of their own held for as long as they are read.

    ``listening`` is called once the LISTEN is in place, so a reread of the
    rows then misses no request made before it."""
    conn = await psycopg.AsyncConnection.connect(
        get_db_connection_string(),
        autocommit=True,
        connect_timeout=10,
        **_LISTEN_KEEPALIVES,
    )
    async with conn:
        await conn.execute(f"LISTEN {GATEWAY_CONTROL_CHANNEL}")
        listening()
        async for note in conn.notifies():
            yield note.payload
