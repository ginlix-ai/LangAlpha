"""Shared MCP discovery service: run in-sandbox discovery, sanitize, cache.

Single implementation used by both the on-demand API probe and the session
Phase-2 sync path, so sanitization and the schema cache never diverge.
Discovery executes untrusted code merely to list tools — it runs without
vault access (the generated client substitutes inert placeholders).
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from typing import Any

from harness.config.core import MCPServerConfig
from harness.core.mcp_sanitize import (
    app_only,
    compact_data_shape,
    discovery_affecting_payload,
    sanitize_tool_name,
    sanitize_tool_markdown,
    unsalvageable_required_params,
    wrapper_name,
)

from src.server.database.mcp_tool_schemas import get_tool_schemas, upsert_tool_schemas
from src.server.database.org_keys import org_key
from src.server.services.egress.naming import fold_tool_name
from src.server.services.mcp_descriptions.jobs import enqueue_if_new
from src.server.services.mcp_app_meta import app_uri
from src.server.services.mcp_identity import bounded_identity

logger = logging.getLogger(__name__)

# Discovery-boundary caps for hostile/buggy servers (plan §6). The prompt-side
# detailed-mode caps live in the formatter; these bound what we cache at all.
#
# So neither bounds prompt cost, which is what makes them cheap to raise: a
# server over the formatter's caps renders as a summary either way, and what
# these actually size is the cached JSON and the wrapper module a sandbox gets.
#
# Sized against what brokers and data vendors really ship, not a round number.
# Going over is not graceful degradation -- the cut is by list position, so a
# server one tool past the cap loses whichever capability it happened to
# enumerate last. moomoo publishes 88 tools, and the old cap of 64 silently
# took its entire paper-trading suite along with news, insider and short
# interest data, none of which anything on screen could explain. Alpha Vantage
# publishes 133, and 128 cost it congressional trading and its own tool index.
MAX_TOOLS_PER_SERVER = 200
MAX_SCHEMA_CHARS_PER_SERVER = 400_000

# How long a cached list serves before a workspace that uses it asks the server
# again. Vendors add and retire tools without anyone here changing a config,
# which is all the fingerprint can see. An hour under the day a warm session
# goes between looks, so the list one look asked for is due at the next.
RELIST_AFTER_S = 23 * 60 * 60


def relist_due(snapshot: dict[str, Any] | None) -> bool:
    """Whether a servable snapshot is old enough to ask its server again.

    A server with no servable snapshot is not due: it is still waiting for its
    first list, which other paths ask for sooner. One that was asked and did
    not answer waits its turn again, though its list is as old as it was.
    """
    if snapshot is None or not ok_snapshot(snapshot) or not snapshot.get("discovered_at"):
        return False
    asked = [snapshot["discovered_at"], (snapshot.get("last_probe") or {}).get("probed_at")]
    latest = max(datetime.fromisoformat(at) for at in asked if at)
    return (datetime.now(UTC) - latest).total_seconds() >= RELIST_AFTER_S


def mcp_discovery_fingerprint(server: MCPServerConfig) -> str:
    """Stable per-server hash of discovery-affecting config — never secret values.

    Captures everything that can change a server's ``tools/list`` result:
    transport, command, args, url, the full env/header maps (literal values AND
    ``${vault:NAME}`` ref strings — the stored values are never resolved
    secrets), and the secret-less-discovery decision. It deliberately EXCLUDES
    ``enabled`` (toggling a server off/on reuses its cached schema) and the
    prompt-only fields (description / instruction / tool_exposure_mode).

    This is the discovery-cache key, keyed off the server's OWN identity, so
    mutating or toggling an UNRELATED server never orphans this one's snapshot.
    Shares :func:`discovery_affecting_payload` with the sandbox asset-upload hash
    so a config change can never invalidate one without the other.

    Because only the ``${vault:NAME}`` ref STRING is hashed, changing a secret's
    VALUE never churns this hash — vault mutations instead invalidate explicitly
    (version bump + snapshot purge for secret-dependent servers; see
    ``src/server/services/vault_invalidation.py``).
    """
    payload = discovery_affecting_payload(server, include_identity=False)
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def ok_snapshot(row: dict[str, Any]) -> bool:
    """Acceptance predicate for consumers that may only serve real tools."""
    return row.get("status") == "ok"


def tools_by_name(snapshot: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """A snapshot's tools by folded name, and by the name the agent's code calls
    each (``resolve_id`` for ``resolve-id``): text the agent wrote may use
    either. The server's own names win, so one always means itself."""
    tools = list(reversed(snapshot.get("tools") or []))
    return {
        fold_tool_name(spell(t["name"])): t for spell in (wrapper_name, str) for t in tools
    }


class ToolSnapshotIndex:
    """Hash-gated view over the two discovery-snapshot tiers.

    A cached snapshot may be served only if it was discovered under the
    server's CURRENT ``mcp_discovery_fingerprint`` — an unrelated mutation
    leaves that hash untouched (cache hit), the server's own edit does not
    (miss ⇒ re-verify). Which tier answers is also fixed here: an inherited
    (``source='user'``) server reads its USER-tier snapshot first, because the
    host-side OAuth discovery that writes it is purged on disconnect and
    refreshed on connect, whereas the per-workspace snapshot's fingerprint is
    OAuth-blind and can outlive a disconnect/reconnect. A tier the row is
    missing from, or whose row ``accept`` rejects, falls through to the next:
    every remote row now gets a user-tier row from the host-side probe, so a
    host-side failure must not hide the answer the sandbox wrote. An OAuth
    server is the exception -- its user tier is the whole answer, since a row
    there says the token is dead and the snapshot beneath it was taken before
    the connection existed.

    Rows are supplied by the caller (each lane already reads what it needs);
    the index owns only the acceptance rule.
    """

    def __init__(
        self,
        *,
        workspace_rows: Iterable[dict[str, Any]] = (),
        user_rows: Iterable[dict[str, Any]] = (),
    ) -> None:
        self._workspace = {(r["server_name"], r.get("config_hash")): r for r in workspace_rows}
        self._user = {(r["server_name"], r.get("config_hash")): r for r in user_rows}

    def snapshot(
        self,
        server: MCPServerConfig,
        *,
        accept: Callable[[dict[str, Any]], bool] | None = None,
    ) -> dict[str, Any] | None:
        """The current-config snapshot for ``server``, or None.

        ``accept`` further filters each tier's row (e.g. ok-only, or a
        freshness window); a tier whose row it rejects is passed over for the
        next one, except on an OAuth server, which reads its user tier alone.
        """
        key = (server.name, mcp_discovery_fingerprint(server))
        source = getattr(server, "source", None)
        if source == "org":
            # Discovered on the host alone, per member, under the connector's
            # id: its name is the organization's to change, and a user server
            # may hold the same one.
            key = (org_key(server.org_connector_id or ""), key[1])
            tiers = (self._user,)
        elif source != "user":
            tiers = (self._workspace,)
        elif getattr(server, "oauth_connection_id", None):
            # The sandbox never holds this server's credential, so its
            # snapshot predates the connection (the fingerprint is
            # OAuth-exempt, so it still matches) and must not stand in for a
            # host-side row saying the token no longer works.
            tiers = (self._user,)
        else:
            tiers = (self._user, self._workspace)
        for tier in tiers:
            row = tier.get(key)
            if row is None or (accept is not None and not accept(row)):
                continue
            return row
        return None

    def ok(self, server: MCPServerConfig) -> dict[str, Any] | None:
        """The current-config snapshot for ``server`` iff discovery succeeded."""
        return self.snapshot(server, accept=ok_snapshot)


def sanitize_discovered_tools(
    tools: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[tuple[str, str]]]:
    """Sanitize one server's raw ``tools/list`` snapshot for caching.

    Keeps the ORIGINAL tool name (wrappers must call the server by its real
    name; identifier sanitization happens again at codegen), but drops tools
    whose names cannot become a legal identifier or that collide after
    sanitization, drops tools meant only for the server's own app, sanitizes
    description text, and enforces count/size caps.
    Returns ``(kept, skipped)`` where skipped entries are ``(name, reason)``.

    The schema container is validated here, not downstream: a malformed
    ``input_schema`` (or ``properties``) reaches wrapper generation as an
    AttributeError that has no per-server isolation, so one hostile server
    would wedge a whole workspace's asset sync. A tool whose REQUIRED param
    name is unsalvageable is dropped for the opposite reason — codegen would
    emit it, minus that param, as a permanently uncallable wrapper.
    """
    kept: list[dict[str, Any]] = []
    skipped: list[tuple[str, str]] = []
    seen: set[str] = set()
    total_chars = 0
    shapes = []
    for tool in tools:
        name = str(tool.get("name") or "")
        if app_only(tool.get("meta")):
            skipped.append((name, "only the server's own app may call it"))
            continue
        sanitized = sanitize_tool_name(name)
        if sanitized is None:
            skipped.append((name, "name is not a valid Python identifier"))
            continue
        if sanitized in seen:
            skipped.append((name, f"sanitized name {sanitized!r} collides with another tool"))
            continue
        raw_schema = tool.get("input_schema")
        if raw_schema is None:
            raw_schema = {}
        if not isinstance(raw_schema, dict):
            skipped.append((name, "input_schema is not a JSON object"))
            continue
        properties = raw_schema.get("properties")
        if properties is not None and not isinstance(properties, dict):
            skipped.append((name, "input_schema properties is not a JSON object"))
            continue
        if bad_required := unsalvageable_required_params(raw_schema):
            joined = ", ".join(repr(p) for p in bad_required)
            skipped.append(
                (name, f"required parameter {joined} is not a valid Python identifier")
            )
            continue
        if len(kept) >= MAX_TOOLS_PER_SERVER:
            skipped.append((name, f"server exceeds {MAX_TOOLS_PER_SERVER}-tool cap"))
            continue
        entry = {
            "name": name,
            "description": sanitize_tool_markdown(tool.get("description")),
            "input_schema": raw_schema,
        }
        if tool.get("read_only_hint") is True:
            entry["read_only_hint"] = True
        if uri := app_uri(tool.get("meta")):
            entry["app_uri"] = uri
        entry_chars = len(json.dumps(entry, ensure_ascii=False))
        if total_chars + entry_chars > MAX_SCHEMA_CHARS_PER_SERVER:
            skipped.append((name, "server exceeds total schema size cap"))
            continue
        seen.add(sanitized)
        total_chars += entry_chars
        kept.append(entry)
        if shape := compact_data_shape(tool.get("output_schema")):
            shapes.append((entry, shape))
    # Spend only spare capacity on optional hints. Losing a hint must never
    # displace a callable tool from a previously full catalog.
    for entry, shape in shapes:
        cost = len(json.dumps({"data_shape": shape}, ensure_ascii=False))
        if total_chars + cost <= MAX_SCHEMA_CHARS_PER_SERVER:
            entry["data_shape"] = shape
            total_chars += cost
    return kept, skipped


async def _stale_server_names(
    workspace_id: str, servers: list[MCPServerConfig]
) -> set[str]:
    """Servers whose CURRENT DB config no longer matches their kick-time state.

    A name is stale when its row is gone (deleted/disabled mid-discovery) or
    its recomputed fingerprint differs (edited mid-discovery). Malformed rows
    count as stale — dropping a result is always safe; clobbering is not.
    Servers are checked against the owner's Plugins catalog: their results
    cache under this workspace, but their config lives in the user tier.
    """
    from src.server.database.workspace import get_workspace
    from src.server.services.mcp_config import user_row_to_server_config

    user_rows: dict[str, dict[str, Any]] = {}
    if any(getattr(s, "source", None) == "user" for s in servers):
        workspace = await get_workspace(workspace_id)
        user_id = (workspace or {}).get("user_id")
        if user_id:
            from src.server.services.mcp_sources import user_tier_rows

            # A server the policy withholds, or all of them while it is
            # unknown, reads as stale: its result is dropped, never cached.
            user_rows = {
                r["name"]: r for r in await user_tier_rows(str(user_id)) or ()
            }
    stale: set[str] = set()
    for server in servers:
        row = (
            user_rows.get(server.name)
            if getattr(server, "source", None) == "user"
            else None
        )
        if row is None:
            stale.add(server.name)
            continue
        try:
            # oauth_connection_id is fingerprint-exempt, so None is fine.
            current_fp = mcp_discovery_fingerprint(user_row_to_server_config(row))
        except Exception:  # noqa: BLE001
            stale.add(server.name)
            continue
        if current_fp != mcp_discovery_fingerprint(server):
            stale.add(server.name)
    return stale


async def discover_and_cache(
    workspace_id: str,
    sandbox: Any,
    servers: list[MCPServerConfig],
) -> list[dict[str, Any]]:
    """Discover ``servers`` inside ``sandbox``, sanitize, and cache snapshots.

    Each snapshot is cached under the server's own config fingerprint
    (``mcp_discovery_fingerprint``), not the workspace config version, so it
    survives unrelated mutations. Per-server error isolation: one broken server
    yields an ``error`` row and never blocks the others. A missing/stopped
    sandbox (or one predating the discovery driver) marks every server
    ``pending``. Returns the upserted ``workspace_mcp_tool_schemas`` rows.

    Stale-result guard: discovery can take up to ~30s (stdio cold-start), so
    before caching, each server's fingerprint is recomputed from its CURRENT
    DB config; results for servers edited or deleted mid-discovery are dropped
    (a late write would otherwise purge the newer config's snapshot). A server
    that already had a good list has it replaced only while that list is still
    the stored one, which also covers a secret rotated meanwhile.
    """
    rows: list[dict[str, Any]] = []
    discover = getattr(sandbox, "discover_user_mcp_schemas", None) if sandbox else None
    if discover is None:
        stale = await _stale_server_names(workspace_id, servers)
        for server in servers:
            if server.name in stale:
                continue
            rows.append(
                await upsert_tool_schemas(
                    workspace_id, server.name, mcp_discovery_fingerprint(server),
                    status="pending",
                )
            )
        return rows

    listed = {
        (r["server_name"], r["config_hash"]): r
        for r in await get_tool_schemas(workspace_id)
        if ok_snapshot(r)
    }
    try:
        results: dict[str, dict[str, Any]] = await discover(servers)
    except Exception as exc:
        logger.warning("[MCP_DISCOVERY] sandbox discovery failed for %s: %s", workspace_id, exc)
        results = {s.name: {"status": "error", "error": str(exc), "tools": []} for s in servers}

    stale = await _stale_server_names(workspace_id, servers)
    owner = await _workspace_owner(workspace_id, servers)
    for server in servers:
        fingerprint = mcp_discovery_fingerprint(server)
        if server.name in stale:
            logger.info(
                "[MCP_DISCOVERY] dropping stale result for %s/%s "
                "(config changed or server removed mid-discovery)",
                workspace_id,
                server.name,
            )
            continue
        result = results.get(server.name) or {
            "status": "error",
            "error": "no discovery result returned",
            "tools": [],
        }
        replaces = listed.get((server.name, fingerprint))
        if result.get("status") != "ok":
            row = await upsert_tool_schemas(
                workspace_id,
                server.name,
                fingerprint,
                status="error",
                error=str(result.get("error") or "discovery failed")[:2000],
                last_probe={"probed_at": datetime.now(UTC).isoformat()},
                replaces=replaces,
            )
            if row is not None:
                rows.append(row)
            continue
        kept, skipped = sanitize_discovered_tools(result.get("tools") or [])
        row = await upsert_tool_schemas(
            workspace_id,
            server.name,
            fingerprint,
            tools=kept,
            status="ok",
            observed_meta={
                "tool_count": len(kept),
                "skipped": [list(item) for item in skipped],
                "server_info": bounded_identity(result.get("server_info")),
            },
            replaces=replaces,
        )
        if row is None:
            logger.info(
                "[MCP_DISCOVERY] dropping result for %s/%s (listed again meanwhile)",
                workspace_id, server.name,
            )
            continue
        rows.append(row)
        # A user's own server is described from the list its sandbox reported,
        # which never writes a shared description; a built-in carries its
        # author's text already.
        if owner and _is_user_server(server):
            await enqueue_if_new(
                user_id=owner, server_name=server.name, tools=kept, from_vendor=False
            )
    return rows


def _is_user_server(server: MCPServerConfig) -> bool:
    return getattr(server, "source", None) == "user"


async def _workspace_owner(workspace_id: str, servers: list[MCPServerConfig]) -> str | None:
    """Who owns the workspace, looked up only when a user's own server is
    among those discovered."""
    from src.server.database.workspace import get_workspace

    if not any(_is_user_server(s) for s in servers):
        return None
    try:
        workspace = await get_workspace(workspace_id)
    except Exception:  # noqa: BLE001 - discovery must not fail on a description
        logger.warning("[MCP_DISCOVERY] owner lookup failed for %s", workspace_id)
        return None
    user_id = (workspace or {}).get("user_id")
    return str(user_id) if user_id else None
