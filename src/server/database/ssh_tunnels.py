"""Database access for SSH tunnels and the gateway's keys (migration 084).

The gateway is the one writer of a tunnel's liveness; the server's workers
read it, and create and delete the rows. A tunnel counts as live while its
latest connect is newer than its latest disconnect and the gateway has seen
it within ``LIVE_WITHIN``: a gateway that died without writing the disconnect
stops refreshing ``seen_at``, so its tunnels lapse on their own.

A tunnel that is not live is only judged down while the gateway itself is
settled (``ssh_gateway_state``, migration 129): it beat within
``LIVE_WITHIN`` and started at least that long ago. A gateway that died, or
just restarted and is still taking its machines back, is the service's
outage, never every user's machine gone at once.
"""

from datetime import datetime, timedelta
from typing import (
    Any,
    AsyncIterator,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
)

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Json

from src.config.encryption import get_encryption_key
from src.server.database.encrypted_columns import PGP_SYM_OPTIONS
from src.server.database.pool import get_db_connection, get_db_connection_string
from src.server.database.sql_fences import FENCE_NOT_DELETED, advisory_key
from src.server.contracts import tunnel_health

# How often the gateway refreshes ``seen_at``; three missed refreshes and a
# tunnel no longer counts as connected.
HEARTBEAT = timedelta(minutes=1)
LIVE_WITHIN = 3 * HEARTBEAT

# Held by the running gateway for its whole life: it alone writes liveness,
# and a second one would mark the first one's tunnels down at its start.
_GATEWAY_LOCK = advisory_key("ssh_gateway", "singleton")

# How long after stamping ``swept_at`` a take-off may still be running the
# machine's uninstall: twice the longest it runs. No pairing renews the tunnel
# meanwhile. A claim stamps it too, so each claims only a tunnel it takes off,
# or forgets, at once.
TAKE_OFF_WINDOW = timedelta(seconds=30)

# Far more machines than anyone connects out, so only a pairing token used to
# mint tunnels in a loop reaches it.
MAX_TUNNELS_PER_USER = 50

# Literals rather than parameters, so every statement that judges a tunnel
# can include them as they are.
_WITHIN_LIVE = f"make_interval(secs => {LIVE_WITHIN.total_seconds()})"

# How long a machine may go unseen before work waiting on it gives up: a
# notification parked for it, and a command left running there.
AWAY_GIVE_UP_DAYS = 7

_LIVE = (
    "(connected_at IS NOT NULL "
    " AND (disconnected_at IS NULL OR connected_at > disconnected_at) "
    f" AND seen_at > NOW() - {_WITHIN_LIVE})"
)
# Down since a newer pairing of its machine superseded it (migration 124). A
# connect after that stamp, as from a folder restored with the old keys, is
# the machine back on this tunnel, so its next drop reads as any other.
_PAIRED_ELSEWHERE = (
    "(superseded_at IS NOT NULL"
    " AND (connected_at IS NULL OR superseded_at > connected_at)"
    f" AND NOT {_LIVE})"
)
# The gateway has beaten within ``LIVE_WITHIN`` and has run that long, the
# time its machines' keepalives take to give up on a connection the previous
# gateway held and connect again.
_GATEWAY_SETTLED = (
    "EXISTS (SELECT 1 FROM ssh_gateway_state g"
    f" WHERE g.seen_at > NOW() - {_WITHIN_LIVE}"
    f" AND g.started_at <= NOW() - {_WITHIN_LIVE})"
)
# A gateway beating but not settled: it has just started, and its machines
# are still connecting back to it.
_GATEWAY_STARTING = (
    "EXISTS (SELECT 1 FROM ssh_gateway_state g"
    f" WHERE g.seen_at > NOW() - {_WITHIN_LIVE}"
    f" AND g.started_at > NOW() - {_WITHIN_LIVE})"
)
# A row's ``state``: superseded, then not judged while the gateway is not
# settled (a row a previous gateway saw live is not live on this one yet, so a
# dial to it fails as this gateway's start), then live, else down. ``live``
# stays a column of its own: whether the machine was last seen connected,
# settled or not.
_COLUMNS = (
    "tunnel_id::text AS tunnel_id, user_id, public_key, fingerprint, hostname, "
    "username, host_key, port, created_at, paired_at, "
    "helper_version, helper_os, health, health_detail, health_since, unclean_runs, "
    "reported_at, keep_awake, "
    f"connected_at, disconnected_at, seen_at, {_LIVE} AS live, "
    f"CASE WHEN {_PAIRED_ELSEWHERE} THEN 'paired_elsewhere' "
    f"WHEN NOT {_GATEWAY_SETTLED} THEN 'unsettled' "
    f"WHEN {_LIVE} THEN 'live' ELSE 'down' END AS state"
)

# No computer that is not deleted names the tunnel ``t``, whoever owns it: a
# computer moved to another user still rides the tunnel it was made on.
_UNNAMED = (
    "NOT EXISTS (SELECT 1 FROM computers c"
    " WHERE c.provider_config->>'tunnel' = t.tunnel_id::text"
    f" AND c.{FENCE_NOT_DELETED})"
)
# No take-off of the tunnel ``ssh_tunnels`` may be running its uninstall.
_NOT_TAKING_OFF = (
    "(ssh_tunnels.swept_at IS NULL"
    " OR ssh_tunnels.swept_at < NOW() - %(take_off_window)s)"
)


# The alias the predicates below read their computer by: one no caller's
# query uses, so a caller's ``c.computer_id`` cannot be captured by it.
_TUNNELED = "tunneled_computer"


def _tunneled_sql(computer_id: str, tunnel_rows: str = "TRUE") -> str:
    """SQL true while the computer ``computer_id`` (an SQL text expression)
    is not deleted and connects out through a tunnel, and ``tunnel_rows``
    (SQL over its ``_TUNNELED`` row) holds. A computer reached directly or
    deleted never matches."""
    t = _TUNNELED
    return f"""EXISTS (
        SELECT 1 FROM computers {t}
        WHERE {t}.computer_id = ({computer_id})::uuid
          AND {t}.kind = 'ssh' AND {t}.{FENCE_NOT_DELETED}
          AND COALESCE({t}.provider_config->>'tunnel', '') <> ''
          AND {tunnel_rows})"""


def _tunnel_uuid(alias: str) -> str:
    """The tunnel the computer ``alias`` names, as a uuid, so a lookup by it
    uses the key's index, which the reconciler's pass makes for every
    tunneled computer every few seconds; NULL for a value that is not one."""
    value = f"{alias}.provider_config->>'tunnel'"
    return (
        f"CASE WHEN {value} ~* '^[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}$'"
        f" THEN ({value})::uuid END"
    )


def _no_tunnel_row_sql(tunnel_ok: str) -> str:
    """SQL over a ``_TUNNELED`` row: no row of its tunnel that ``tunnel_ok``
    holds for."""
    return f"""NOT EXISTS (
              SELECT 1 FROM ssh_tunnels
              WHERE ssh_tunnels.tunnel_id = {_tunnel_uuid(_TUNNELED)}
                AND {tunnel_ok})"""


def _tunnel_judged_sql(computer_id: str, tunnel_ok: str) -> str:
    """SQL true while the gateway is settled and the computer ``computer_id``
    (an SQL text expression) connects out through a tunnel with no row that
    ``tunnel_ok`` holds for. None matches while the gateway is not settled
    (``_GATEWAY_SETTLED``): its dials then fail as the gateway's outage."""
    return f"({_GATEWAY_SETTLED} AND {_tunneled_sql(computer_id, _no_tunnel_row_sql(tunnel_ok))})"


# Not down: live, or superseded by a newer pairing of its machine, which is
# not a machine that will answer later but one its owner must reconnect, so
# a dial says that rather than work waiting for it.
_NOT_DOWN = f"({_LIVE} OR {_PAIRED_ELSEWHERE})"


def computer_tunnel_down_sql(computer_id: str) -> str:
    """SQL true while the computer ``computer_id`` (an SQL text expression)
    connects out through a tunnel that is not live, for a statement every
    worker may run, and the one judgment of it (:func:`computer_tunnel_down`
    evaluates it alone). A tunnel its machine was paired again past is not
    down (``_NOT_DOWN``)."""
    return _tunnel_judged_sql(computer_id, _NOT_DOWN)


def computer_tunnel_not_live_sql(computer_id: str) -> str:
    """SQL true while the computer ``computer_id`` (an SQL text expression)
    connects out through a tunnel that is not live, one its machine was
    paired again past included, for a background pass to leave it out: a dial
    would only fail until the machine connects again, by itself or once its
    owner reconnects it. Judged only while the gateway is settled, as
    :func:`computer_tunnel_down_sql` is."""
    return _tunnel_judged_sql(computer_id, _LIVE)


# How long a tunnel may be down before its computer reads as stopped: a
# machine whose link blips, or that a restarted gateway is still taking back,
# reconnects well inside it.
STATUS_GRACE = timedelta(seconds=45)


def _said_on_this_connection(reasons) -> str:
    """The machine said one of *reasons* since its latest connect. A connect
    clears what was said before it (:func:`mark_connected`); the time is
    checked too, for a row an older gateway connected, which clears nothing.
    One never said is NULL, no word."""
    listed = ", ".join(f"'{reason}'" for reason in sorted(reasons))
    return (
        f"COALESCE(health = ANY(ARRAY[{listed}]) AND health_since >= connected_at, FALSE)"
    )


# The machine said it was going away for a while (``tunnel_health.GONE_AT_ONCE``),
# so its drop is no blip to wait out; a stopped helper may be restarting, and
# gets ``tunnel_health.STOPPED_GRACE``.
_SAID_GONE = _said_on_this_connection(tunnel_health.GONE_AT_ONCE)
_WITHIN_GRACE = (
    f"(CASE WHEN {_said_on_this_connection({tunnel_health.STOPPED})}"
    f" THEN make_interval(secs => {tunnel_health.STOPPED_GRACE.total_seconds()})"
    f" ELSE make_interval(secs => {STATUS_GRACE.total_seconds()}) END)"
)
# Live, or stopped being live within ``STATUS_GRACE``: dropped since, or its
# beats lapsed since, with no word from the machine that it was going.
_LIVE_LATELY = (
    f"({_LIVE} OR (connected_at IS NOT NULL AND NOT {_SAID_GONE} AND ("
    f"(disconnected_at >= connected_at AND disconnected_at > NOW() - {_WITHIN_GRACE})"
    " OR ((disconnected_at IS NULL OR connected_at > disconnected_at)"
    f" AND seen_at > NOW() - {_WITHIN_LIVE} - {_WITHIN_GRACE}))))"
)


#: The target of a stopped computer whose tunnel is back: a start, never a
#: bare status write (:func:`tunnel_starts`).
START = "start"


def tunnel_starts(returns_with: Iterable[str]) -> sql.Composable:
    """SQL true while the computer row aliased ``c`` is a stopped tunneled one
    whose tunnel is live and that keeps no failed start, or one whose code
    is in ``returns_with`` (its connection coming back explains it) recorded
    before that tunnel last connected. It comes back through a start: a stop
    or a start that failed or was cancelled may have revoked the tokens the
    machine held, which only a start mints again, and the row cannot say
    which did. One whose start failed on the current connection waits for
    the next, or for work, rather than start on every pass. Any other
    failure holds it stopped until work starts it."""
    since = (
        f"{_LIVE} AND (c.start_failure IS NULL OR ssh_tunnels.connected_at"
        " > (c.start_failure->>'at')::timestamptz)"
    )
    tunnel_live = _tunneled_sql("c.computer_id::text", f"NOT ({_no_tunnel_row_sql(since)})")
    return (
        sql.SQL(
            "(c.status = 'stopped' AND c.provider_ref IS NOT NULL"
            " AND (c.start_failure IS NULL OR c.start_failure->>'code' = ANY("
        )
        + sql.Literal(sorted(set(returns_with)))
        + sql.SQL(f"::text[])) AND {tunnel_live})")
    )


def tunnel_takes_down() -> sql.Composable:
    """SQL true while the computer row aliased ``c`` is a running or errored
    tunneled one whose tunnel has been down past ``STATUS_GRACE``, judged
    only while the gateway is settled."""
    return sql.SQL(
        "(c.status IN ('running', 'error')"
        f" AND {_tunnel_judged_sql('c.computer_id::text', _LIVE_LATELY)})"
    )


def tunnel_moves(target: str, returns_with: Iterable[str]) -> sql.Composable:
    """The predicate under which the tunneled computer ``c`` moves to
    ``target`` (``START`` or stopped): the one
    :func:`tunneled_computers_out_of_step` reads it by, for the status write
    or the start's claim to recheck as it lands."""
    if target == START:
        return tunnel_starts(returns_with)
    if target == "stopped":
        return tunnel_takes_down()
    raise ValueError(f"A tunnel moves a computer only to a start or stopped: {target!r}")


async def tunneled_computers_out_of_step(
    returns_with: Iterable[str], *, conn=None
) -> List[Dict[str, Any]]:
    """The tunneled computers whose status disagrees with their tunnel, each
    with the ``status`` read, the ``target`` it should be, and its owner.

    A stopped one whose tunnel is live is started (:func:`tunnel_starts`,
    target ``START``); a running or errored one whose tunnel has been down
    past ``STATUS_GRACE`` is stopped (:func:`tunnel_takes_down`). Read from
    the rows as they stand, so a pass converges however the gateway's writes
    arrived. A status a claim holds is never read.
    """
    query = (
        sql.SQL(
            "SELECT c.computer_id::text AS computer_id, c.user_id::text AS user_id,"
            " c.kind, c.status,"
            f" CASE WHEN c.status = 'stopped' THEN '{START}' ELSE 'stopped' END AS target"
            " FROM computers c WHERE c.kind = 'ssh' AND ("
        )
        + tunnel_starts(returns_with)
        + sql.SQL(" OR ")
        + tunnel_takes_down()
        + sql.SQL(")")
    )
    async with get_db_connection(conn) as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query)
            return list(await cur.fetchall())


async def gateway_settled(*, conn=None) -> bool:
    """Whether the gateway has run long enough to judge its tunnels
    (``_GATEWAY_SETTLED``), on ``conn`` where a caller passes one."""
    async with get_db_connection(conn) as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(f"SELECT {_GATEWAY_SETTLED} AS settled")
            row = await cur.fetchone()
            return bool(row and row["settled"])


async def computer_tunnel_down(computer_id: str, *, conn=None) -> bool:
    """Whether the computer connects out through a tunnel that is not live
    (:func:`computer_tunnel_down_sql`), on ``conn`` where a caller passes one."""
    async with get_db_connection(conn) as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {computer_tunnel_down_sql('%(computer_id)s')} AS down",
                {"computer_id": str(computer_id)},
            )
            row = await cur.fetchone()
            return bool(row and row["down"])


def computer_tunnel_lost_sql(computer_id: str) -> str:
    """SQL true while the computer ``computer_id`` (an SQL text expression)
    connects out through a tunnel the gateway has not seen for
    ``AWAY_GIVE_UP_DAYS``, or that is gone: a machine that has not come back
    in that long, which work waiting on it gives up on."""
    return _tunnel_judged_sql(
        computer_id,
        "COALESCE(ssh_tunnels.seen_at, ssh_tunnels.created_at)"
        f" > NOW() - make_interval(days => {AWAY_GIVE_UP_DAYS})",
    )


def awaited_computer_back_sql(awaits: str, workspace_id: str) -> str:
    """SQL true once work waiting for the computer ``awaits`` (an SQL text
    expression) may look again: it no longer connects through a tunnel, its
    tunnel is not down, or the workspace ``workspace_id`` (an SQL
    expression) its turn runs in is on another computer now (moved, or its
    computer removed). Its start then looks at the computer it is on now,
    and waits again naming that one if it is away too. Not while a gateway
    that just started settles: its machines are still connecting back, and
    work let go would dial one that may be asleep and be skipped for it. A
    gateway that stopped beating judges no tunnel down, so work is let go
    and fails as the service's outage."""
    return f"""(NOT {_tunneled_sql(awaits)}
        OR (NOT {_GATEWAY_STARTING} AND NOT {computer_tunnel_down_sql(awaits)})
        OR EXISTS (
        SELECT 1 FROM workspaces ws
        WHERE ws.workspace_id = ({workspace_id})
          AND ws.computer_id IS NOT NULL
          AND ws.computer_id::text IS DISTINCT FROM ({awaits})))"""


class TunnelKeyTaken(Exception):
    """Another user's tunnel has this key."""


class TooManyTunnels(Exception):
    """The user holds ``MAX_TUNNELS_PER_USER`` tunnels, none with this key."""


async def upsert_tunnel(
    user_id: str, *, public_key: str, fingerprint: str, hostname: str
) -> Optional[Dict[str, Any]]:
    """The user's tunnel for this key, made on first ask; None while it is
    being taken off its machine (:func:`renew_tunnel`).

    Pairing a machine again sends the key its tunnel already has, which finds
    the same row, so the computers already on it keep working.

    Raises:
        TunnelKeyTaken: One machine login paired from two accounts keeps one
            key, and a second tunnel for it would take the machine's service
            from the first account's computers.
        TooManyTunnels: The user holds ``MAX_TUNNELS_PER_USER`` already.
    """
    params = dict(
        user_id=user_id,
        public_key=public_key,
        fingerprint=fingerprint,
        hostname=hostname,
        take_off_window=TAKE_OFF_WINDOW,
    )
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            # The count holds against the user's other pairings at once.
            await cur.execute(
                "SELECT pg_advisory_xact_lock(%s)",
                (advisory_key("ssh_tunnels", user_id),),
            )
            await cur.execute(
                """
                SELECT bool_or(user_id <> %(user_id)s) AS theirs,
                       bool_or(user_id = %(user_id)s) AS ours,
                       (SELECT count(*) FROM ssh_tunnels
                        WHERE user_id = %(user_id)s) AS held
                FROM ssh_tunnels WHERE fingerprint = %(fingerprint)s
                """,
                params,
            )
            found = await cur.fetchone()
            assert found is not None
            if found["theirs"]:
                raise TunnelKeyTaken(fingerprint)
            if not found["ours"] and found["held"] >= MAX_TUNNELS_PER_USER:
                raise TooManyTunnels(user_id)
            await cur.execute(
                f"""
                INSERT INTO ssh_tunnels (user_id, public_key, fingerprint, hostname)
                VALUES (%(user_id)s, %(public_key)s, %(fingerprint)s, %(hostname)s)
                ON CONFLICT (fingerprint)
                DO UPDATE SET hostname = EXCLUDED.hostname, paired_at = NOW()
                WHERE ssh_tunnels.user_id = EXCLUDED.user_id AND {_NOT_TAKING_OFF}
                RETURNING {_COLUMNS}
                """,
                params,
            )
            row = await cur.fetchone()
            if row is None:
                # Another account's insert can land after the read above.
                await cur.execute(
                    "SELECT 1 FROM ssh_tunnels WHERE fingerprint = %(fingerprint)s"
                    " AND user_id <> %(user_id)s",
                    params,
                )
                if await cur.fetchone() is not None:
                    raise TunnelKeyTaken(fingerprint)
            return row


async def renew_tunnel(user_id: str, tunnel_id: str) -> Optional[bool]:
    """Mark the user's tunnel paired again, for a pairing or a create using it.

    A take-off stamps the row before it runs the machine's uninstall, only if
    the row was not paired again since its claim (:func:`begin_take_off`).
    Either this lands first and the take-off leaves the machine alone, or the
    stamp does and this refuses while the uninstall may run. True when
    renewed, False while a take-off is running, None when the user has no
    such tunnel.
    """
    params = {
        "tunnel_id": tunnel_id,
        "user_id": user_id,
        "take_off_window": TAKE_OFF_WINDOW,
    }
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE ssh_tunnels SET paired_at = NOW()
                WHERE tunnel_id = %(tunnel_id)s::uuid AND user_id = %(user_id)s
                  AND {_NOT_TAKING_OFF}
                RETURNING 1
                """,
                params,
            )
            if await cur.fetchone() is not None:
                return True
            await cur.execute(
                "SELECT 1 FROM ssh_tunnels "
                "WHERE tunnel_id = %(tunnel_id)s::uuid AND user_id = %(user_id)s",
                params,
            )
            return False if await cur.fetchone() is not None else None


async def get_tunnel(tunnel_id: str) -> Optional[Dict[str, Any]]:
    """Any user's tunnel by id, for the gateway's login check."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {_COLUMNS} FROM ssh_tunnels "
                "WHERE tunnel_id = %(tunnel_id)s::uuid",
                dict(tunnel_id=tunnel_id),
            )
            return await cur.fetchone()


async def get_user_tunnel(user_id: str, tunnel_id: str) -> Optional[Dict[str, Any]]:
    """The tunnel if it is this user's; None for anyone else's or none at all."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {_COLUMNS} FROM ssh_tunnels "
                "WHERE tunnel_id = %(tunnel_id)s::uuid AND user_id = %(user_id)s",
                dict(tunnel_id=tunnel_id, user_id=user_id),
            )
            return await cur.fetchone()


async def get_tunnels(tunnel_ids: Iterable[str], *, conn=None) -> Dict[str, Dict[str, Any]]:
    """The tunnels a listing's computers name, by id, whoever owns each, on
    ``conn`` where a caller holding locks on it passes one."""
    async with get_db_connection(conn) as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {_COLUMNS} FROM ssh_tunnels "
                "WHERE tunnel_id = ANY(%(tunnel_ids)s::uuid[])",
                dict(tunnel_ids=list(tunnel_ids)),
            )
            return {row["tunnel_id"]: row for row in await cur.fetchall()}


async def set_tunnel_login(
    tunnel_id: str, *, username: str, host_key: str, port: int
) -> None:
    """Keep the login a pairing reached the machine with, for its cleanup."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE ssh_tunnels SET username = %s, host_key = %s, port = %s "
                "WHERE tunnel_id = %s::uuid",
                (username, host_key, port, tunnel_id),
            )


async def claim_unused_tunnels(
    *,
    paired_before: timedelta,
    retry_after: timedelta,
    give_up_after: timedelta,
    limit: int,
) -> List[Dict[str, Any]]:
    """Take up to ``limit`` tunnels no computer names, paired ``paired_before`` ago.

    Only those the sweep acts on: with no login to reach the machine, live, or
    away for ``give_up_after``. One away for less is left unmarked, since the
    mark refuses a pairing while it is fresh. Each taken is marked tried, so
    that no worker takes it again for ``retry_after``: a machine that does not
    answer is tried about once per ``retry_after`` however many workers sweep.
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                WITH unused AS (
                    SELECT t.tunnel_id AS id FROM ssh_tunnels t
                    WHERE t.paired_at < NOW() - %(paired_before)s
                      AND (t.swept_at IS NULL
                           OR t.swept_at < NOW() - %(retry_after)s)
                      AND {_UNNAMED}
                      AND (t.username = '' OR t.host_key = ''
                           OR {_LIVE}
                           OR COALESCE(t.seen_at, t.paired_at)
                              < NOW() - %(give_up_after)s)
                    ORDER BY t.swept_at ASC NULLS FIRST, t.paired_at
                    LIMIT %(limit)s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE ssh_tunnels SET swept_at = NOW()
                FROM unused WHERE tunnel_id = unused.id
                RETURNING {_COLUMNS}
                """,
                dict(
                    paired_before=paired_before,
                    retry_after=retry_after,
                    give_up_after=give_up_after,
                    limit=limit,
                ),
            )
            return list(await cur.fetchall())


async def claim_released_tunnel(
    tunnel_id: str,
    *,
    retry_after: timedelta,
    made_at: Optional[datetime],
    paired_within: timedelta,
) -> Optional[Dict[str, Any]]:
    """Take the tunnel for the release of a computer made at ``made_at``.

    Marked tried as the sweep marks it, so of two computers removed together,
    or a removal and a sweep, one runs the machine's uninstall. None when a
    computer names it, it was tried within ``retry_after``, or it was paired
    again since ``made_at`` and within ``paired_within``: that pairing is for
    a computer about to be made on the same machine, which needs the service,
    and the sweep takes the tunnel if none is.
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                UPDATE ssh_tunnels t SET swept_at = NOW()
                WHERE t.tunnel_id = %(tunnel_id)s::uuid
                  AND (t.swept_at IS NULL OR t.swept_at < NOW() - %(retry_after)s)
                  AND {_UNNAMED}
                  AND (%(made_at)s::timestamptz IS NULL
                       OR NOT (t.paired_at > %(made_at)s::timestamptz
                               AND t.paired_at > NOW() - %(paired_within)s))
                RETURNING {_COLUMNS}
                """,
                dict(
                    tunnel_id=tunnel_id,
                    retry_after=retry_after,
                    made_at=made_at,
                    paired_within=paired_within,
                ),
            )
            return await cur.fetchone()


async def taken_off_elsewhere(tunnel_id: str, *, within: timedelta) -> bool:
    """Whether a release or the sweep claimed the unused tunnel within ``within``.

    That claimant may still log in to the machine anew, with the key line a
    removal would otherwise take off, and a sweep that finds the login refused
    forgets the tunnel while its service stays on the machine.
    """
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT 1 FROM ssh_tunnels t
                WHERE t.tunnel_id = %(tunnel_id)s::uuid
                  AND t.swept_at >= NOW() - %(within)s
                  AND {_UNNAMED}
                """,
                {"tunnel_id": tunnel_id, "within": within},
            )
            return await cur.fetchone() is not None


async def begin_take_off(tunnel_id: str, *, paired_at: datetime) -> bool:
    """Stamp the tunnel as being taken off its machine, if still as claimed.

    ``paired_at`` is the caller's claim. False when the tunnel was paired
    again, or given a computer, since then: its machine's service is wanted.
    """
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE ssh_tunnels t SET swept_at = NOW()
                WHERE t.tunnel_id = %(tunnel_id)s::uuid
                  AND t.paired_at = %(paired_at)s
                  AND {_UNNAMED}
                """,
                {"tunnel_id": tunnel_id, "paired_at": paired_at},
            )
            return cur.rowcount > 0


async def delete_unused_tunnel(tunnel_id: str, *, paired_at: datetime) -> bool:
    """Forget the tunnel unless a computer names it.

    ``paired_at`` is the caller's claim: a tunnel paired again since then is
    being set up, and is left for a computer to be made on it.
    """
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                DELETE FROM ssh_tunnels t
                WHERE t.tunnel_id = %(tunnel_id)s::uuid
                  AND t.paired_at = %(paired_at)s
                  AND {_UNNAMED}
                """,
                {"tunnel_id": tunnel_id, "paired_at": paired_at},
            )
            return cur.rowcount > 0


# -- Liveness, written by the gateway alone ------------------------------------


async def try_gateway_lock(conn: Any) -> bool:
    """Take the gateway's lock on *conn*'s session; False when another has it.

    A session lock, so it lasts until *conn* closes, however the process ends.
    """
    async with conn.cursor() as cur:
        await cur.execute("SELECT pg_try_advisory_lock(%s)", (_GATEWAY_LOCK,))
        row = await cur.fetchone()
    return bool(row and row[0])


async def check_gateway_lock(conn: Any) -> None:
    """Raise when *conn*'s session has ended, and the gateway's lock with it.

    Nothing else releases a session lock, so the session answering means the
    lock is still held.
    """
    async with conn.cursor() as cur:
        await cur.execute("SELECT 1")


async def mark_connected(tunnel_id: str) -> bool:
    """The machine's forward is up. False when the row is gone.

    What its helper said before is cleared: the tunnel coming up proves an
    away reason stale, and a connected one belongs to the connection before,
    so only what is said on this one stands. Crash history is kept apart.
    """
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE ssh_tunnels SET connected_at = NOW(), seen_at = NOW(), "
                "health = NULL, health_detail = NULL, health_since = NULL "
                "WHERE tunnel_id = %s::uuid",
                (tunnel_id,),
            )
            return cur.rowcount > 0


async def mark_disconnected(tunnel_id: str) -> None:
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE ssh_tunnels SET disconnected_at = NOW() "
                "WHERE tunnel_id = %s::uuid",
                (tunnel_id,),
            )


async def mark_superseded(tunnel_id: str) -> None:
    """A newer pairing of the tunnel's machine superseded it, as its machine
    said, logged in with the tunnel's key."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE ssh_tunnels SET superseded_at = NOW() "
                "WHERE tunnel_id = %s::uuid",
                (tunnel_id,),
            )


async def gateway_beat(tunnel_ids: Iterable[str]) -> Set[str]:
    """The gateway's heartbeat: it is up, and the tunnels it holds still
    connected; answers those that still exist.

    One transaction, so a tunnel never outlives the gateway's own beat: when
    the beats stop, the tunnels lapse no earlier than the gateway stops
    counting as settled, and none reads as down for it.
    """
    ids = list(tunnel_ids)
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("UPDATE ssh_gateway_state SET seen_at = NOW()")
            if not ids:
                return set()
            await cur.execute(
                "UPDATE ssh_tunnels SET seen_at = NOW() "
                "WHERE tunnel_id = ANY(%s::uuid[]) "
                "RETURNING tunnel_id::text AS tunnel_id",
                (ids,),
            )
            return {row["tunnel_id"] for row in await cur.fetchall()}


_ALL_DOWN = (
    "UPDATE ssh_tunnels SET disconnected_at = NOW() "
    "WHERE connected_at IS NOT NULL "
    "AND (disconnected_at IS NULL OR connected_at > disconnected_at)"
)


async def gateway_started() -> int:
    """At the gateway's start: none of the connections it held survived it,
    and it is not settled until its machines have had time to connect again.

    One transaction, so no worker sees the tunnels down under the previous
    gateway's beat, which may still be fresh after a crash.
    """
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                "INSERT INTO ssh_gateway_state (singleton, started_at, seen_at) "
                "VALUES (TRUE, NOW(), NOW()) ON CONFLICT (singleton) "
                "DO UPDATE SET started_at = NOW(), seen_at = NOW()"
            )
            await cur.execute(_ALL_DOWN)
            return cur.rowcount


async def gateway_stopped() -> int:
    """At the gateway's stop: its connections end with it, and no tunnel
    reads as down until a gateway is back and settled."""
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute("UPDATE ssh_gateway_state SET seen_at = NULL")
            await cur.execute(_ALL_DOWN)
            return cur.rowcount


# -- The gateway's keys -----------------------------------------------------------


async def ensure_gateway_key(
    name: str, generate: Callable[[], Tuple[str, str]]
) -> Tuple[str, str]:
    """The gateway key called *name*, as (public line, private text).

    ``generate`` makes a new pair when there is none yet. The gateway and the
    server's workers may ask at once; the first insert wins and every caller
    answers the stored pair.
    """
    enc_key = get_encryption_key()
    select = (
        "SELECT public_key, pgp_sym_decrypt(private_key, %s) AS private_key "
        "FROM ssh_gateway_keys WHERE name = %s"
    )
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(select, (enc_key, name))
            row = await cur.fetchone()
            if row is None:
                public_key, private_key = generate()
                await cur.execute(
                    f"""
                    INSERT INTO ssh_gateway_keys (name, public_key, private_key)
                    VALUES (%s, %s, pgp_sym_encrypt(%s, %s, '{PGP_SYM_OPTIONS}'))
                    ON CONFLICT (name) DO NOTHING
                    """,
                    (name, public_key, private_key, enc_key),
                )
                await cur.execute(select, (enc_key, name))
                row = await cur.fetchone()
            assert row is not None
            return row["public_key"], row["private_key"]


# -- Health (migration 167) -----------------------------------------------------

# Where any worker asks the gateway to send a machine something: a NOTIFY on
# this channel naming the tunnel and what to send (``KICKS``), which the
# gateway builds from the tunnel's row. The workers hold no connection to a
# machine; the one process that does listens here.
GATEWAY_CONTROL_CHANNEL = "ssh_gateway_control"
KICK_SETTINGS = "settings"
KICK_COLLECT = "collect"
KICKS = frozenset({KICK_SETTINGS, KICK_COLLECT})
# A NOTIFY listener on a connection gone half-open would wait for asks
# forever; TCP keepalives find it out within about a minute and a half.
_LISTEN_KEEPALIVES = dict(
    keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=6
)

_HEALTH_COLUMNS = "health, health_detail, health_since, helper_version, helper_os, unclean_runs"


def _kick(send: str) -> str:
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


async def computer_tunnel(
    computer_id: str, tunnel_id: str, *, conn=None
) -> Tuple[bool, Optional[Dict[str, Any]]]:
    """Whether the computer's tunnel is down (:func:`computer_tunnel_down_sql`)
    and the tunnel's row, None when it is gone, in one read."""
    async with get_db_connection(conn) as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {computer_tunnel_down_sql('%(computer_id)s')} AS down, t.* "
                "FROM (SELECT 1) AS one LEFT JOIN LATERAL ("
                f"SELECT {_COLUMNS} FROM ssh_tunnels "
                "WHERE tunnel_id = %(tunnel_id)s::uuid) AS t ON TRUE",
                {"computer_id": str(computer_id), "tunnel_id": tunnel_id},
            )
            row = await cur.fetchone()
    assert row is not None
    down = bool(row.pop("down"))
    return down, row if row.get("tunnel_id") else None


async def record_control(tunnel_id: str, messages: List[Mapping[str, Any]]) -> None:
    """Fold what a tunnel's helper said on its control channel into its
    stored health, in one write under the row's lock, so a signed report
    landing meanwhile is folded in order with it."""
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {_HEALTH_COLUMNS}, NOW() AS now FROM ssh_tunnels "
                "WHERE tunnel_id = %s::uuid FOR UPDATE",
                (tunnel_id,),
            )
            row = await cur.fetchone()
            if row is None:
                return
            stored = tunnel_health.Stored.of(row)
            new = tunnel_health.fold(stored, messages, row["now"])
            if new != stored:
                await cur.execute(
                    f"UPDATE ssh_tunnels SET {_SET_HEALTH} WHERE tunnel_id = %(tunnel_id)s::uuid",
                    {**_health_values(new), "tunnel_id": tunnel_id},
                )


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


async def record_report(tunnel_id: str, report: tunnel_health.HelperReport) -> bool:
    """Write a signed failure report as the tunnel's health; False when the
    row is gone. A tunnel that is live meanwhile keeps its health: the report
    was sent while it was down."""
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {_HEALTH_COLUMNS}, {_LIVE} AS live, NOW() AS now "
                "FROM ssh_tunnels WHERE tunnel_id = %s::uuid FOR UPDATE",
                (tunnel_id,),
            )
            row = await cur.fetchone()
            if row is None:
                return False
            stored = tunnel_health.Stored.of(row)
            new = stored if row["live"] else tunnel_health.from_report(stored, report, row["now"])
            await cur.execute(
                f"UPDATE ssh_tunnels SET reported_at = NOW(), {_SET_HEALTH} "
                "WHERE tunnel_id = %(tunnel_id)s::uuid",
                {**_health_values(new), "tunnel_id": tunnel_id},
            )
            return True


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
                f"RETURNING tunnel_id) {_kick(KICK_COLLECT)}",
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
                f"WHERE tunnel_id = %s::uuid RETURNING tunnel_id) {_kick(KICK_SETTINGS)}",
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


async def control_requests() -> AsyncIterator[str]:
    """What the workers ask the gateway to send (:data:`KICKS`), as they
    come, on a connection of their own held for as long as they are read."""
    conn = await psycopg.AsyncConnection.connect(
        get_db_connection_string(),
        autocommit=True,
        connect_timeout=10,
        **_LISTEN_KEEPALIVES,
    )
    async with conn:
        await conn.execute(f"LISTEN {GATEWAY_CONTROL_CHANNEL}")
        async for note in conn.notifies():
            yield note.payload
