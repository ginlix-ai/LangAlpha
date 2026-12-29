"""What a tunneled machine's helper last said of itself, kept per tunnel
(``ssh_tunnels.health``, migration 168), and how it reads to its owner.

Two writers keep it: the gateway, from what the helper says on its control
channel (``helper/contract/control-from-helper``), and the signed report a
helper sends the API when its tunnel cannot come up (``helper/contract/report``).
Each change is folded into the stored row here, at the database's clock, so
``health_since`` and the tunnel's ``connected_at`` compare. Whether a machine
has gone silent is judged when the row is read, never stored: silence is the
absence of any write.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, Literal, Mapping, Optional, Tuple


from harness.core.sandbox.providers.ssh_errors import (
    GATEWAY_NOT_CONNECTED,
    GATEWAY_PAIRED_ELSEWHERE,
    GATEWAY_STARTING,
    TunnelAway,
    TunnelAwayReason,
    not_connected_reason,
)

# The stored health of a live tunnel, which comes with a hello; any other
# says why the tunnel is down, as the helper announced it or reported, or, as
# ``SILENT``, is judged when read.
CONNECTED: Literal["connected"] = "connected"
Health = Literal["connected"] | TunnelAwayReason

# A stopping message's cause, by the health it leaves. A cause not here is a
# newer helper's, and leaves the stored health as it was.
STOPPING_HEALTH: Dict[str, TunnelAwayReason] = {
    "shutdown": TunnelAwayReason.SHUT_DOWN,
    "stopped": TunnelAwayReason.STOPPED,
    "update": TunnelAwayReason.UPDATING,
    "uninstall": TunnelAwayReason.REMOVED,
}
# Away for longer than a blip, as the machine itself said before its tunnel
# closed: its computer reads stopped as soon as the tunnel is down, with none
# of the grace a drop with no word gets. An update is left out: its helper is
# back within seconds, which the grace rides out.
GONE_AT_ONCE = frozenset(
    {TunnelAwayReason.ASLEEP, TunnelAwayReason.SHUT_DOWN, TunnelAwayReason.REMOVED}
)
# A stopped helper is also one being restarted (by its service, the app or
# its owner), back within seconds, and a Mac's shutdown reads stopped too: it
# gets a short grace instead, which a restart rides out.
STOPPED_GRACE = timedelta(seconds=15)
# What the machine said before it went, which stands as its reason while the
# tunnel is down.
SAID_GOING = GONE_AT_ONCE | {TunnelAwayReason.STOPPED}

# How long a tunnel stays down with no word before it reads as silent.
SILENT_AFTER = timedelta(minutes=15)
# Starts of the helper's runs that followed an unclean end, kept this long
# and this many at most.
_UNCLEAN_WINDOW = timedelta(hours=24)
_UNCLEAN_MAX = 10
# Every hello of one run names the same unclean end, so starts this close
# are that one run: its uptime is whole seconds of the wall clock, taken
# back from when the gateway heard it, leaving transit. Narrower than the
# five seconds a service waits to restart a crashed helper, so a crash loop
# counts each crash.
_SAME_RUN = timedelta(seconds=3)

# Losses of a tunnel's connection with no word from its machine, kept this long
# and this many at most.
DROPS_WINDOW = timedelta(hours=24)
DROPS_MAX = 50
# How long after an answer that came too late the machine's link reads as slow.
SLOW_FOR = timedelta(minutes=15)

# An update that has not reconnected in this long reads as silent.
_UPDATE_TAKES = timedelta(minutes=5)
# A detail's free text, as a helper wrote it, is kept to this.
_DETAIL_TEXT_MAX = 500
# A helper's uptime or wait is cut to this, ten years: a number past it is no
# run's, and one too large for a timedelta would fail the whole batch.
_SECONDS_MAX = 10 * 365 * 24 * 3600.0


@dataclass(frozen=True)
class Stored:
    """A tunnel's health columns as they stand, and as a write leaves them."""

    health: Optional[str]
    detail: Dict[str, Any]
    since: Optional[datetime]
    helper_version: Optional[str] = None
    helper_os: Optional[str] = None
    unclean: Tuple[datetime, ...] = ()

    @classmethod
    def of(cls, row: Mapping[str, Any]) -> "Stored":
        return cls(
            health=row.get("health"),
            detail=dict(row.get("health_detail") or {}),
            since=row.get("health_since"),
            helper_version=row.get("helper_version"),
            helper_os=row.get("helper_os"),
            unclean=tuple(
                t for t in (_aware(t) for t in row.get("unclean_runs") or ()) if t
            ),
        )


def announced(message: Mapping[str, Any]) -> Optional[TunnelAwayReason]:
    """Why a machine said it is about to close its tunnel: the health a
    ``sleeping`` or ``stopping`` message leaves, or None for any other
    message, or a stopping cause this server does not know."""
    kind = message.get("type")
    if kind == "sleeping":
        return TunnelAwayReason.ASLEEP
    cause = message.get("cause")
    if kind == "stopping" and isinstance(cause, str):
        return STOPPING_HEALTH.get(cause)
    return None


def _recent(
    unclean: Iterable[datetime], now: datetime, *, run_start: Optional[datetime] = None
) -> Tuple[datetime, ...]:
    """The unclean ends still within the window, with *run_start* added
    unless a run already kept is that same one."""
    kept = sorted(t for t in unclean if now - t <= _UNCLEAN_WINDOW)
    if run_start is not None and not any(abs(t - run_start) <= _SAME_RUN for t in kept):
        kept = sorted([*kept, run_start])
    return tuple(kept[-_UNCLEAN_MAX:])


def _set(
    stored: Stored,
    health: str,
    detail: Dict[str, Any],
    now: datetime,
    *,
    since: Optional[datetime] = None,
    helper_version: Optional[str] = None,
    helper_os: Optional[str] = None,
    unclean: Optional[Tuple[datetime, ...]] = None,
) -> Stored:
    """*stored* moved to *health*. Its since moves with the health unless
    given; what else is not given stays as it was."""
    if since is None:
        since = stored.since if stored.health == health and stored.since else now
    return Stored(
        health=health,
        detail=detail,
        since=since,
        helper_version=helper_version or stored.helper_version,
        helper_os=helper_os or stored.helper_os,
        unclean=stored.unclean if unclean is None else unclean,
    )


def fold(stored: Stored, messages: Iterable[Mapping[str, Any]], now: datetime) -> Stored:
    """*stored* after what the helper said on its control channel, in order,
    *now* being the database's clock.

    A ``hello`` starts a connected health anew, since now, and keeps its run's
    start when the run before it ended unclean; a ``state`` adds to it;
    ``sleeping`` and ``stopping`` say why the tunnel is about to go.
    Anything else leaves it as it was.
    """
    for message in messages:
        kind = message.get("type")
        if kind == "hello":
            detail = {k: kept(message.get(k)) for k, kept in _HELLO_FIELDS.items()}
            if message.get("inventory_v1") is True and message.get("os") == "linux":
                detail["inventory_v1"] = True
            if stored.health == CONNECTED:
                detail.update({k: stored.detail[k] for k in _STATE_FIELDS if k in stored.detail})
            run_start = None
            if message.get("last_run") == "unclean":
                # Taken back from when the gateway heard it, not when the
                # write landed, so every write of one hello, and every hello
                # of one run, lands on one start.
                heard = _aware(message.get("heard_at")) or now
                run_start = heard - timedelta(seconds=_seconds(message.get("uptime_s")))
            stored = _set(
                stored,
                CONNECTED,
                detail,
                now,
                since=now,
                helper_version=_text(message.get("version")),
                helper_os=_text(message.get("os")),
                unclean=_recent(stored.unclean, now, run_start=run_start),
            )
        elif kind == "state":
            detail = dict(stored.detail) if stored.health == CONNECTED else {}
            detail.update({k: kept(message.get(k)) for k, kept in _STATE_FIELDS.items()})
            stored = _set(stored, CONNECTED, detail, now)
        elif (health := announced(message)) is not None:
            stored = _set(stored, health, {"cause": _text(message.get("cause"))}, now)
    return stored


def spoken(
    stored: Stored,
    word: Iterable[Mapping[str, Any]],
    now: datetime,
    *,
    continues: bool = False,
) -> Stored:
    """*stored* holding one login's whole *word* (its helper's latest hello,
    state and farewell, in order) in place of whatever another login said:
    folded from no health, so nothing of the other's detail is left, keeping
    what outlives a connection (the helper's version and system, its unclean
    runs). With nothing said, there is no health. When *stored* is this same
    login's earlier word (``continues``), a health it already had keeps its
    since, so a new state does not move when the helper connected."""
    base = replace(stored, health=None, detail={}, since=None)
    new = fold(base, word, now)
    if continues and new.health is not None and new.health == stored.health and stored.since:
        new = replace(new, since=stored.since)
    return new


def _blocked(checks: Iterable[Mapping[str, Any]]) -> bool:
    """Whether the network keeps a machine from the gateway: direct SSH did
    not get through, and nothing answered its WebSocket route either. That
    route fails as ``reset`` or ``stalled`` only past TLS, as when the gateway
    is busy or hung."""
    failed = {c.get("name"): c.get("failure") or "" for c in checks if not c.get("ok")}
    relay = failed.get("wss_gateway", "")
    answered = relay in ("tls", "reset", "stalled") or relay.startswith("http_")
    return not answered and not failed.keys().isdisjoint(("dns_gateway", "tcp_gateway"))


def from_report(stored: Stored, report: Mapping[str, Any], now: datetime) -> Stored:
    """*stored* after a signed failure report, *report* its validated body
    as JSON (``HelperReport``): blocked when its checks show the
    network in the way, else failing. The report is the detail."""
    blocked = _blocked(report.get("checks") or ())
    return _set(
        stored,
        TunnelAwayReason.BLOCKED if blocked else TunnelAwayReason.FAILING,
        dict(report),
        now,
        helper_version=_text(report.get("version")),
        helper_os=_text(report.get("os")),
    )


def _text(value: Any) -> Optional[str]:
    return value[:64] if isinstance(value, str) and value else None


def _prose(value: Any) -> Optional[str]:
    return value[:_DETAIL_TEXT_MAX] if isinstance(value, str) and value else None


def _flag(value: Any) -> Optional[bool]:
    return value if isinstance(value, bool) else None


def _count(value: Any) -> Optional[int]:
    ok = isinstance(value, int) and not isinstance(value, bool) and value >= 0
    return value if ok else None


def _seconds(value: Any) -> float:
    ok = isinstance(value, (int, float)) and not isinstance(value, bool) and value >= 0
    if not ok:
        return 0.0
    try:
        seconds = float(value)
    except OverflowError:
        # An integer past any float: past the cap too.
        return _SECONDS_MAX
    return min(seconds, _SECONDS_MAX) if math.isfinite(seconds) else 0.0


# The hello's and the state's fields kept in a connected health's detail,
# each as the type it is read back as: a helper is another program, and one
# value of another type would fail its owner's whole computer list.
_HELLO_FIELDS = {"last_run": _text, "last_run_detail": _prose, "wsl": _flag, "arch": _text}
_STATE_FIELDS = {"transport": _text, "attempts": _count, "last_error": _prose}


def _aware(value: Any) -> Optional[datetime]:
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def last_live(row: Mapping[str, Any]) -> Optional[datetime]:
    """When the tunnel was last up: its disconnect, else when the gateway
    last saw it (a gateway that died wrote no disconnect), else its pairing."""
    connected = _aware(row.get("connected_at"))
    disconnected = _aware(row.get("disconnected_at"))
    if disconnected is not None and (connected is None or disconnected >= connected):
        return disconnected
    return _aware(row.get("seen_at")) or _aware(row.get("created_at"))


@dataclass(frozen=True)
class Reading:
    """A tunnel's health as its owner is shown it (``ComputerSSHHealth``)."""

    reason: Health
    since: Optional[datetime]
    detail: Dict[str, Any]
    helper_version: Optional[str]
    crashes_24h: int
    drops_24h: int
    slow: bool
    reported_at: Optional[datetime]

    def away(self, *, helper: bool) -> Optional[TunnelAway]:
        """Why the tunnel is down, for the sentence a dial gets; None while
        it is connected. ``helper`` as ``TunnelAway`` takes it."""
        if self.reason == CONNECTED:
            return None
        return TunnelAway(self.reason, self.since, helper=helper)


# A helper that speaks the control channel says hello within seconds of its
# tunnel coming up, so a tunnel up this long with no hello on it has a helper
# from before the channel.
HELLO_WITHIN = timedelta(seconds=60)


def outdated(row: Optional[Mapping[str, Any]], now: datetime) -> bool:
    """Whether the tunnel *row* is up with no hello from its helper on this
    connection for ``HELLO_WITHIN``: a helper too old to say why it goes
    away, keep its machine awake or run diagnostics. Only a helper's tunnel
    reads this way; a pairing script's never says hello. Said on this
    connection is ``since >= connected_at``, as the SQL of the same question
    has it (``ssh_tunnels._said_on_this_connection``)."""
    if not row or not row.get("live"):
        return False
    connected = _aware(row.get("connected_at"))
    if connected is None or now - connected < HELLO_WITHIN:
        return False
    stored = Stored.of(row)
    return not (
        stored.health == CONNECTED and stored.since is not None and stored.since >= connected
    )


def read(row: Optional[Mapping[str, Any]], now: datetime) -> Optional[Reading]:
    """The health of the tunnel *row* (as ``ssh_tunnels`` selects it), or None
    when nothing is known.

    Connected only while the tunnel is live; announced or reported reasons
    only while it is not. Silent once it has been down ``SILENT_AFTER`` with
    no announcement and no report meanwhile, or once a reported failure has
    gone that long without another, judged only while the gateway is
    settled. A tunnel its machine paired again past reads as that, elsewhere.
    """
    if not row or not row.get("tunnel_id"):
        return None
    state = row.get("state")
    if state == "paired_elsewhere":
        return None
    stored = Stored.of(row)
    reported_at = _aware(row.get("reported_at"))
    drops = [t for t in (_aware(t) for t in row.get("drops") or ()) if t]
    slow_at = _aware(row.get("slow_at"))

    def reading(reason: Health, since: Optional[datetime]) -> Reading:
        return Reading(
            reason=reason,
            since=_aware(since),
            detail=stored.detail,
            helper_version=stored.helper_version,
            crashes_24h=len(_recent(stored.unclean, now)),
            drops_24h=sum(now - t <= DROPS_WINDOW for t in drops),
            slow=slow_at is not None and now - slow_at <= SLOW_FOR,
            reported_at=reported_at,
        )

    if row.get("live"):
        return reading(CONNECTED, stored.since) if stored.health == CONNECTED else None
    settled = state != "unsettled"
    if stored.health in (TunnelAwayReason.BLOCKED, TunnelAwayReason.FAILING):
        # A failing helper reports every ten minutes, so a report this old
        # means the machine itself went away since.
        if settled and (reported_at is None or now - reported_at >= SILENT_AFTER):
            return reading(TunnelAwayReason.SILENT, reported_at or stored.since)
        return reading(TunnelAwayReason(stored.health), stored.since)
    if stored.health in SAID_GOING:
        return reading(TunnelAwayReason(stored.health), stored.since)
    lost = last_live(row)
    if (
        settled
        and lost is not None
        and now - lost >= SILENT_AFTER
        and (reported_at is None or now - reported_at >= SILENT_AFTER)
    ):
        return reading(TunnelAwayReason.SILENT, lost)
    if stored.health == TunnelAwayReason.UPDATING:
        if stored.since is not None and now - stored.since >= _UPDATE_TAKES:
            return reading(TunnelAwayReason.SILENT, lost or stored.since)
        return reading(TunnelAwayReason.UPDATING, stored.since)
    return None


def away(row: Optional[Mapping[str, Any]], now: datetime) -> Optional[TunnelAway]:
    """Why the tunnel *row* is down as a dial is told it, or None when
    nothing is known or it is up; a helper's tunnel is one whose helper
    said its version, and a silent one is pointed at the helper."""
    reading = read(row, now)
    if reading is None:
        return None
    return reading.away(helper=bool(row and row.get("helper_version")))


def dial_refusal(row: Optional[Mapping[str, Any]], now: datetime) -> str:
    """How the gateway refuses a dial to the tunnel *row* (None when gone)
    with no connection open.

    Paired elsewhere when a newer pairing of its machine superseded it;
    starting while the gateway is too new to judge a tunnel (its machine may
    still be connecting back), unless the machine said it was going before
    it went, which a connect would have cleared; else not connected, with
    why where its helper said or it has been silent a while.
    """
    if row is None:
        return GATEWAY_NOT_CONNECTED
    state = row.get("state")
    if state == "paired_elsewhere":
        return GATEWAY_PAIRED_ELSEWHERE
    why = away(row, now)
    if state == "unsettled" and (why is None or why.reason not in SAID_GOING):
        return GATEWAY_STARTING
    return not_connected_reason(why)
