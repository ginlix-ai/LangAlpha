"""Host-side tool discovery for the user catalog.

Every remote (``http``/``sse``) catalog row is discovered from this process
now, not only the OAuth ones: an OAuth row sends the bearer from the token
store, any other row sends its own headers with vault refs resolved, and an
open server sends nothing. The cache row lives in ``user_mcp_tool_schemas``
either way; a schema-digest change fans out a version bump so sessions
re-resolve, while an unchanged re-discovery stays silent. A stdio row has no
host-side path (its command is the user's code) and is left to the sandbox.

Discovery runs on the writes that move a row already in service, on the
switch that puts one in service, and on the self-heal a listing kicks, so a
row's tool count and its auth verdict are known before the user's next turn
rather than after it. A row that is switched off is never dialled from here:
create, import and promote all land inert templates, and what their headers
carry reaches the address they name when the user switches the row on.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from src.server.database.mcp_config_version import bump_user_versions
from src.server.database.mcp_oauth import SERVABLE, ConnectionStatus, get_connection
from src.server.database.mcp_servers import (
    claim_probe_kick,
    get_catalog_server,
)
from src.server.database.mcp_tool_schemas import (
    SchemaWrite,
    get_user_tool_schemas,
    upsert_user_tool_schemas,
)
from src.server.database.pool import get_db_connection
from src.server.models.mcp_server import OK_VERDICTS, ProbeResult
from src.server.services import connector_families
from src.server.services.mcp_descriptions.jobs import enqueue_if_new
from src.server.services.mcp_discovery import RELIST_AFTER_S, relist_due
from src.server.services.mcp_identity import bounded_identity
from src.server.services.mcp_oauth.lifecycle import (
    TokenUnavailable,
    ensure_fresh_access_token,
)
from src.server.services.mcp_probe import (
    DISCOVERY_TIMEOUT_S,
    ProbeOutcome,
    bounded_probe,
    probe_configured,
    probe_result,
)

logger = logging.getLogger(__name__)

REMOTE_TRANSPORTS = ("http", "sse")


def schema_digest(tools: list[dict]) -> str:
    canonical = json.dumps(tools, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _discarded(server_name: str, write: SchemaWrite) -> TokenUnavailable:
    """The connection left the servable set while we were on the network.

    Answered exactly as the entry gate would have: the status IS the reason, so
    a disconnect that lands mid-discovery reads the same to the caller (409)
    whether it beat the gate or the write.
    """
    reason = write.connection_status or "unknown_connection"
    logger.info(
        "[mcp_discovery] dropped a discovery write for %s: connection is %s",
        server_name, reason,
    )
    return TokenUnavailable(reason)


def _claimed(server_name: str, write: SchemaWrite) -> TokenUnavailable:
    """A connection took the row over while our header probe was on the network.

    The headers are no longer what this server is dialled with, so landing
    their snapshot would serve one account's tools to a session sending the
    other account's token. Raised as the same refusal a disconnect earns: the
    connection's status is the answer either way.
    """
    reason = write.connection_status or "unknown_connection"
    logger.info(
        "[mcp_discovery] dropped a header discovery write for %s: a connection "
        "now claims the row (%s)",
        server_name, reason,
    )
    return TokenUnavailable(reason)


def crossed_servable(write: SchemaWrite, *, now_ok: bool) -> bool:
    """Whether this write moved the row in or out of the set a grant is issued for.

    Worth a version bump on its own, because the digest cannot see it: the
    no-downgrade upsert keeps the tools, the status and the digest of a row
    that answered once and now 401s, so only ``last_probe`` moved. A warm agent
    session re-resolves its grants only when ``mcp_config_version`` changes, so
    without the bump the direct tool and its ``header_mcp`` grant outlive the
    verdict that retired them, and a vendor-side recovery never restores them.
    """
    return (write.replaced_verdict in OK_VERDICTS) is not now_ok


def surface_moved(write: SchemaWrite, *, now_ok: bool, schema_digest: str = "", **_) -> bool:
    """Whether sessions have to resolve again after this write: the row crossed
    in or out of the servable set, or its tools are not the ones it replaced."""
    return write.row is not None and (
        crossed_servable(write, now_ok=now_ok)
        or (now_ok and write.replaced_digest != schema_digest)
    )


async def list_to_replace(user_id: str, server_name: str, fingerprint: str) -> str | None:
    """When the list a relist sets out to replace was taken, or None when no
    list is due any more. Read before the credential, so a sign-in to another
    account either comes first and is what gets listed, or moves this list and
    turns the write away."""
    for row in await get_user_tool_schemas(user_id):
        if row["server_name"] == server_name and row["config_hash"] == fingerprint:
            return row["discovered_at"] if relist_due(row) else None
    return None


def _superseded(server_name: str) -> TokenUnavailable:
    """The catalog config moved while we were on the network.

    The edit that moved it schedules its own rediscovery, which owns
    convergence — landing this result would key the snapshot to a dead
    fingerprint and delete the current one.
    """
    logger.info(
        "[mcp_discovery] dropped a stale discovery write for %s: config changed",
        server_name,
    )
    return TokenUnavailable("superseded", "server config changed during discovery")


def _reprobed(server_name: str) -> TokenUnavailable:
    """A probe claimed after ours took this row over while we were on the network.

    The fingerprint cannot see this one: it hashes ``${vault:NAME}`` refs and
    never their values, so a rotated secret leaves it identical and the probe
    that dialled with the old key would otherwise overwrite the verdict the new
    one earned. The kick that rotation scheduled owns convergence.
    """
    logger.info(
        "[mcp_discovery] dropped a stale discovery write for %s: reprobed since",
        server_name,
    )
    return TokenUnavailable("superseded", "server was reprobed during discovery")


@dataclass(frozen=True)
class _SnapshotWriter:
    """The fenced write every host-side discovery lands through.

    One transaction covers the fingerprint re-check and the write, under the
    catalog row's FOR UPDATE: a concurrent edit either commits first (this
    result is discarded as stale) or blocks until this snapshot lands and the
    edit's own rediscovery supersedes it. Without the fence, a slow discovery
    finishing after a newer one deletes the current config's snapshot and
    resurrects a dead fingerprint's. The lock is exclusive rather than shared so
    that it fences writers against each other too: the verdict this write
    replaced is what decides the fan-out, and that reading is sound only while
    no sibling probe can land between our read and our write. The snapshot row's
    own lock cannot do it, because on the first probe of a config there is no
    row there yet to lock. The row's kick clock is the second fence, for the
    move the fingerprint cannot see: a rotated vault value. The version bump
    rides in that transaction too: committed apart, a failure between the two
    lands a verdict no warm session is ever told about, and the next probe
    repeats that verdict without crossing anything, so the bump is never made
    up.
    """

    user_id: str
    server_name: str
    fingerprint: str
    connection_id: str | None
    # The ``probe_kicked_at`` this discovery claimed, for callers that claimed
    # one. None keeps the fingerprint as the only fence, which is what the
    # paths with no kick behind them (a direct refresh, the add form) get.
    claimed_at: datetime | None = None
    # When the list was taken that this is a routine second look at. Only a
    # success is written, and only over that same list, so an outage while
    # nobody was using the server costs the row nothing. A credential that
    # died is found where it matters, by the call it refuses.
    replaces: str | None = None

    def _reprobed_since(self, current: dict) -> bool:
        kicked = current.get("probe_kicked_at")
        if self.claimed_at is None or kicked is None:
            return False
        return datetime.fromisoformat(kicked) > self.claimed_at

    async def write(
        self, *, probe: ProbeResult, now_ok: bool, **upsert_kwargs
    ) -> SchemaWrite:
        from src.server.services.mcp_config import user_row_to_server_config
        from src.server.services.mcp_discovery import mcp_discovery_fingerprint

        async with get_db_connection() as conn:
            async with conn.transaction():
                current = await get_catalog_server(
                    self.user_id, self.server_name, conn=conn, for_update=True
                )
                if current is None or mcp_discovery_fingerprint(
                    user_row_to_server_config(current)
                ) != self.fingerprint:
                    raise _superseded(self.server_name)
                if self._reprobed_since(current):
                    raise _reprobed(self.server_name)
                write = await land_verdict(
                    conn, user_id=self.user_id, server_name=self.server_name,
                    fingerprint=self.fingerprint, connection_id=self.connection_id,
                    probe=probe, now_ok=now_ok, describe=True,
                    replaces=self.replaces, **upsert_kwargs,
                )
        if write.row is not None and now_ok:
            connector_families.note_unclassified(
                current.get("url"), upsert_kwargs.get("tools") or ()
            )
        if write.superseded:
            raise _reprobed(self.server_name)
        if write.row is None:
            # Refused under the write's own lock, whichever way the credential
            # moved: a disconnect already purged what we would be re-adding, or
            # a connect means these headers no longer address this server.
            raise (
                _discarded(self.server_name, write)
                if self.connection_id is not None
                else _claimed(self.server_name, write)
            )
        return write

    async def fail(self, probe: ProbeResult) -> dict:
        return (await self.write(**verdict_write(probe))).row

    async def settle(self, outcome: ProbeOutcome) -> dict | None:
        """Land a probe's verdict: an error row, or the tools plus a bump when
        the surface moved. None for a relist that failed, which lands nothing,
        or that found the same tools, which nobody has to be told."""
        probe = probe_result(outcome)
        if not outcome.ok and self.replaces:
            logger.info(
                "[mcp_discovery] kept the last tool list of %s, a relist failed: %s",
                self.server_name, outcome.error,
            )
            return None
        if not outcome.ok:
            logger.warning(
                "[mcp_discovery] discovery failed for %s: %s",
                self.server_name, outcome.error,
            )
            return await self.fail(probe)

        for name, reason in outcome.skipped:
            logger.info(
                "[mcp_discovery] skipped tool %r on %s: %s",
                name, self.server_name, reason,
            )
        landed = verdict_write(probe, outcome)
        write = await self.write(**landed)
        logger.info(
            "[mcp_discovery] discovered %d tools on %s (digest %s)",
            len(outcome.tools), self.server_name, landed["schema_digest"][:12],
        )
        if self.replaces and not surface_moved(write, **landed):
            return None
        return write.row


def verdict_write(probe: ProbeResult, outcome: ProbeOutcome | None = None) -> dict[str, Any]:
    """What :func:`land_verdict` writes for a probe: the tools of a
    successful ``outcome``, else an error row."""
    if outcome is None or not outcome.ok:
        return {
            "probe": probe, "now_ok": False, "status": "error", "error": probe.error,
            "observed_meta": {"probe": "host"},
        }
    return {
        "probe": probe,
        "now_ok": True,
        "tools": outcome.tools,
        "status": "ok",
        "schema_digest": schema_digest(outcome.tools),
        # What the CACHED tools came with, which is why the server's own
        # mark is here as well as on the verdict: this copy survives a
        # later probe that fails, so the row keeps its icon.
        "observed_meta": {
            "probe": "host",
            "skipped": [list(s) for s in outcome.skipped],
            "server_info": bounded_identity(outcome.identity),
        },
    }


async def land_verdict(
    conn,
    *,
    user_id: str,
    server_name: str,
    fingerprint: str,
    connection_id: str | None,
    probe: ProbeResult,
    now_ok: bool,
    describe: bool,
    **upsert_kwargs,
) -> SchemaWrite:
    """Write a probe's verdict in the caller's fenced transaction, queue a
    description for a tool list that lands (``describe``), and bump the
    user's versions when the row crossed in or out of the servable set or
    its tools moved."""
    write = await upsert_user_tool_schemas(
        user_id, server_name, fingerprint,
        connection_id=connection_id, conn=conn,
        last_probe=probe.model_dump(mode="json"),
        **upsert_kwargs,
    )
    # In the same transaction, so a tool list that lands is queued for a
    # description or not landed at all. Before the bump, so the scope lock is
    # taken before any ``workspaces`` row, in the order landing a description
    # takes them.
    if describe and write.row is not None and now_ok and upsert_kwargs.get("tools") is not None:
        await enqueue_if_new(
            user_id=user_id,
            server_name=server_name,
            tools=upsert_kwargs["tools"],
            from_vendor=True,
            conn=conn,
        )
    # A moved tool surface means sessions must regenerate wrappers. The digest
    # arm compares against what this write actually replaced, not a snapshot
    # read before it: two workers probing the same row both read the
    # pre-write digest, and the one that lands second would see its own value
    # there and decline the bump its row needs. The crossing arm also carries
    # the vendor-side recovery, which comes back with the same tools and so
    # the same digest.
    if surface_moved(write, now_ok=now_ok, **upsert_kwargs):
        async with conn.cursor() as cur:
            await bump_user_versions(cur, user_id)
    return write


async def refresh_user_tool_schemas(
    user_id: str,
    server_name: str,
    *,
    claimed_at: datetime | None = None,
    relist: bool = False,
) -> dict | None:
    """Discover an OAuth server's tools host-side and cache the snapshot.

    Returns the cache row. Never raises for discovery failures — they land as
    an ``error`` row (the no-downgrade upsert keeps the last good snapshot).
    A ``relist`` returns None unless it landed tools that moved.
    Raises :class:`TokenUnavailable` when the connection is unusable, including
    when it stops being usable while this discovery is in flight.
    """
    from src.server.services.mcp_config import (
        same_consented_url,
        user_row_to_server_config,
    )
    from src.server.services.mcp_discovery import mcp_discovery_fingerprint

    row = await get_catalog_server(user_id, server_name)
    if row is None:
        raise TokenUnavailable("unknown_server")
    connection = await get_connection(user_id, server_name)
    if connection is None:
        raise TokenUnavailable("unknown_connection")
    if connection.status not in SERVABLE:
        # Raised rather than recorded: a connection the user has to repair is
        # the caller's answer (409), not a discovery error row that would then
        # read as "this server's tools are broken".
        raise TokenUnavailable(str(connection.status))
    # This is where the token meets the URL: an edit may have moved the catalog
    # row off the endpoint the user consented to (and the revoke that follows
    # such an edit is not atomic with it), so re-bind here rather than trust
    # that every write path got there first.
    if not same_consented_url(connection.server_url, row.get("url")):
        raise TokenUnavailable("needs_reauth", "server URL changed since consent")

    fingerprint = mcp_discovery_fingerprint(user_row_to_server_config(row))
    replaces = await list_to_replace(user_id, server_name, fingerprint) if relist else None
    if relist and replaces is None:
        return None
    writer = _SnapshotWriter(
        user_id, server_name, fingerprint, connection.connection_id, claimed_at, replaces
    )
    try:
        token = await ensure_fresh_access_token(connection.connection_id)
    except TokenUnavailable as e:
        if relist:
            raise
        # Recorded as an OAuth verdict rather than a bare failure: this row
        # holds a connection whose token cannot be minted, and reconnecting is
        # the whole repair.
        return await writer.fail(
            probe_result(
                ProbeOutcome(
                    ok=False, auth="oauth", error=f"token unavailable: {e.reason}"
                )
            )
        )

    outcome = await bounded_probe(
        row["url"],
        {"Authorization": token.header()},
        timeout_s=DISCOVERY_TIMEOUT_S,
        background=True,
    )
    return await writer.settle(outcome)


async def discover_catalog_server(
    user_id: str,
    server_name: str,
    *,
    claimed_at: datetime | None = None,
    relist: bool = False,
) -> dict | None:
    """Discover one catalog row from this process, whatever it authenticates with.

    Returns the cache row, or None for a row that has no host-side path (a
    stdio command, a legacy ``sse`` row, or a name that is not in the catalog)
    and for one the user has not switched on.
    A row any connection short of revoked claims takes the OAuth refresh, and
    its :class:`TokenUnavailable` propagates; only a row nothing claims sends
    its own headers, vault refs resolved from the user's vault, and lands
    whatever the server said as the row. A connection that appears while those
    headers are on the wire claims the row too: that write is refused under the
    lock and raises the same exception.
    """
    from src.server.services.mcp_config import user_row_to_server_config
    from src.server.services.mcp_discovery import mcp_discovery_fingerprint

    row = await get_catalog_server(user_id, server_name)
    # ``http`` only: the probe dials streamable HTTP, so an ``sse`` row has no
    # path from here and keeps the sandbox's own discovery.
    if row is None or row.get("transport") != "http" or not row.get("url"):
        return None
    if not row.get("enabled") or row.get("plugin_enabled") is False:
        # An inert template is not dialled, whichever kick asked. Create,
        # import and promote all land rows switched off, and an imported row's
        # headers carry the credential the same import just wrote into the
        # vault; sending it to the address a pasted file named is the user's
        # decision, and the switch is where they make it. A disabled plugin is
        # the same switch one level up: its rows keep their own flag but are
        # withheld from every runtime, so nothing they would be probed for can
        # run, and their credential stays off the wire with them. The add
        # form's own ``POST /servers/probe`` is a different door and still
        # dials what the user typed, in front of them.
        return None
    connection = await get_connection(user_id, server_name)
    # Read the way the relay and the write-time warning read it: a connection
    # that has not been revoked claims the row whatever its state. The user was
    # told these headers are not sent while the server is OAuth-connected, so a
    # token that needs repair answers as the OAuth path does -- reconnect --
    # rather than quietly falling back to the headers.
    if connection is not None and connection.status is not ConnectionStatus.REVOKED:
        return await refresh_user_tool_schemas(
            user_id, server_name, claimed_at=claimed_at, relist=relist
        )

    fingerprint = mcp_discovery_fingerprint(user_row_to_server_config(row))
    replaces = await list_to_replace(user_id, server_name, fingerprint) if relist else None
    if relist and replaces is None:
        return None
    writer = _SnapshotWriter(user_id, server_name, fingerprint, None, claimed_at, replaces)
    # A secret the headers cannot resolve lands as the row's verdict rather
    # than a log line: the user changed a secret, and the page is where they
    # will look for what it broke.
    outcome = await probe_configured(
        user_id,
        row["url"],
        row.get("headers"),
        timeout_s=DISCOVERY_TIMEOUT_S,
        background=True,
    )
    return await writer.settle(outcome)


# Strong refs: asyncio holds only weak references to tasks, so a bare
# fire-and-forget handle can be garbage-collected mid-flight.
_discovery_tasks: set[asyncio.Task] = set()
# Execution context for THIS worker, never truth about a row: which probe this
# process is running, and which of them a newer kick has queued behind it. A
# sibling worker's probe is invisible here, which is why the rate limit every
# worker has to agree on is the row's own ``probe_kicked_at`` stamp and not a
# dict.
_in_flight: dict[tuple[str, str], asyncio.Task] = {}
_rerun: set[tuple[str, str]] = set()
# A write's stamp, still landing, for the rerun it queued to wait on: a stamp
# that commits after the rerun's claim leaves the row's epoch newer than the
# rerun's, and fences out the very write it was sent for. Each stamp waits on
# the one it replaced, so the newest stands for every write before it.
_pending_stamp: dict[tuple[str, str], asyncio.Task] = {}
SELF_HEAL_INTERVAL_S = 120.0


async def _discovery_pass(
    user_id: str,
    name: str,
    reason: str,
    *,
    claimed_at: datetime | None = None,
    relist: bool = False,
) -> None:
    """One discovery, plus the live-sandbox resync a changed surface owes.

    Never raises: this runs detached, so a vendor failure has to land as a row
    and a log line rather than as a task nobody awaits.
    """
    from src.server.services.mcp_oauth.connect import resync_live_sandboxes

    try:
        row = await discover_catalog_server(
            user_id, name, claimed_at=claimed_at, relist=relist
        )
    except TokenUnavailable as e:
        # A connection the user has to repair: nothing to write, the
        # connection status already says what to do.
        logger.info(
            "[mcp_discovery] %s discovery for %s skipped: %s", reason, name, e.reason
        )
        return
    except Exception:
        logger.warning(
            "[mcp_discovery] %s discovery failed for %s", reason, name, exc_info=True
        )
        return
    if row is not None and row.get("status") == "ok":
        try:
            await resync_live_sandboxes(user_id)
        except Exception:
            logger.warning(
                "[mcp_discovery] resync after %s discovery of %s failed",
                reason, name, exc_info=True,
            )


def _detach(coro, name: str) -> asyncio.Task:
    task = asyncio.create_task(coro, name=name)
    _discovery_tasks.add(task)
    task.add_done_callback(_discovery_tasks.discard)
    return task


async def _stamp_probe_kick(
    user_id: str, name: str, *, after: asyncio.Task | None = None
) -> None:
    if after is not None:
        # Waited on rather than awaited: a cancelled predecessor must not take
        # this stamp down with it.
        await asyncio.wait({after})
    try:
        await claim_probe_kick(user_id, name, throttle_s=None)
    except Exception:
        logger.warning(
            "[mcp_discovery] probe kick stamp failed for %s", name, exc_info=True
        )


def schedule_catalog_discovery(
    user_id: str,
    name: str,
    *,
    reason: str,
    throttle: bool = False,
    relist: bool = False,
) -> None:
    """Discover a catalog row in the background, then resync live sandboxes.

    Fire-and-forget: discovery is a vendor network round-trip and must not
    hold a write's response. ``throttle`` is for callers that merely noticed a
    row without a snapshot (the list route) rather than changed one: those
    kicks are rate-limited per row, while a write always gets its probe.
    ``relist`` asks a server that works for its list again, at most once per
    ``RELIST_AFTER_S`` across every worker, and writes only a success.

    A write that lands while a probe is on the wire queues one more pass
    instead of returning. The running probe is asking about the configuration
    that write just replaced, so letting its completion stand for the new one
    left the edit unprobed until a self-heal noticed, two minutes later.
    """
    key = (user_id, name)
    if (running := _in_flight.get(key)) is not None and not running.done():
        if not (throttle or relist):
            _rerun.add(key)
            # The stamp lands here rather than on the rerun: the probe on the
            # wire dialled with the configuration this write just replaced, and
            # a newer epoch is what fences its verdict out before it can write.
            # A throttled kick stamps nothing, because the probe already
            # running is the answer it asked for. The rerun still claims after
            # this stamp lands, which ``_pending_stamp`` orders.
            stamp = _detach(
                _stamp_probe_kick(user_id, name, after=_pending_stamp.get(key)),
                f"mcp-kick-{name}",
            )
            _pending_stamp[key] = stamp
            stamp.add_done_callback(
                lambda t: _pending_stamp.pop(key, None)
                if _pending_stamp.get(key) is t
                else None
            )
        return

    async def _run() -> None:
        nonlocal relist
        throttle_s = (
            RELIST_AFTER_S if relist else SELF_HEAL_INTERVAL_S if throttle else None
        )
        try:
            while True:
                # The write's stamp runs detached: claiming ahead of it takes
                # an epoch the stamp then overtakes, and this pass would write
                # under a fence its own kick had already moved past.
                while (stamp := _pending_stamp.get(key)) is not None:
                    await asyncio.wait({stamp})
                # A write queued behind this task, whether before its claim or
                # during its pass, makes the round the write's own: never
                # rate-limited, and its failure is the row's to show. Taken
                # before the claim, looked for again after it: a kick that
                # arrives from here on is newer than what this round lands.
                if key in _rerun:
                    _rerun.discard(key)
                    throttle_s = None
                    relist = False
                claimed_at = await claim_probe_kick(
                    user_id, name, throttle_s=throttle_s
                )
                # Unclaimed: another worker stamped a newer probe inside the
                # window, so this pass would only dial the same server again.
                if claimed_at:
                    await _discovery_pass(
                        user_id, name, reason, claimed_at=claimed_at, relist=relist
                    )
                if key not in _rerun:
                    return
        finally:
            _rerun.discard(key)

    task = _detach(_run(), f"mcp-discover-{name}")
    _in_flight[key] = task
    task.add_done_callback(lambda t: _in_flight.pop(key, None) if _in_flight.get(key) is t else None)


def schedule_post_edit_rediscovery(
    user_id: str, name: str, *, prior: dict | None, updated: dict
) -> None:
    """Re-run host-side discovery after an edit moves a row's discovery
    fingerprint.

    The user-tier snapshot serves only under the CURRENT fingerprint, and no
    other path re-discovers a remote row host-side. Without this, an edit (a
    header, a trailing slash, ``discovery_uses_secrets``) empties the row's
    tools in every workspace until something else asks. A create (no prior)
    is a fingerprint move from nothing.
    """
    from src.server.services.mcp_config import user_row_to_server_config
    from src.server.services.mcp_discovery import mcp_discovery_fingerprint

    if prior is not None and mcp_discovery_fingerprint(
        user_row_to_server_config(prior)
    ) == mcp_discovery_fingerprint(user_row_to_server_config(updated)):
        return
    if updated.get("transport") != "http":
        return
    schedule_catalog_discovery(user_id, name, reason="post-edit")
