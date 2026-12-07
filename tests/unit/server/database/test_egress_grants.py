"""Ownership and atomicity of a machine's egress grant set.

A grant is what lets a sandbox spend someone's OAuth credential, so three
contracts matter at this layer. ``connection_id`` is *selected* under the owner
predicate rather than trusted from the caller: another user's connection must
produce no grant at all, indistinguishably from one that does not exist. The
upserts and the retirement of everything else commit together — a grant set
that committed without its retirement half is an authorization overhang the
sandbox can still spend. And because the write is a whole-set *replacement*, it
is fenced by the owner's advisory lock plus an ``mcp_config_version`` CAS: two
workers cannot be merged by row locks (their sets need not overlap), so a
resolver carrying a superseded version must replace nothing at all. That one
lock is the whole fence, because a machine has exactly one owner and every
project on it is that owner's. The scope of the upsert and of the retirement is
the computer once the workspace has one, since that is where the set's
uniqueness lives; a workspace with no computer keeps its own.
"""

from __future__ import annotations

import json
import re
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import patch

import pytest

from src.server.database.egress_grants import (
    GRANT_KIND_HEADER_MCP,
    GRANT_KIND_OAUTH_MCP,
    GrantRef,
    active_relay_grants_for_computer,
    apply_binding_to_active_header_grants,
    apply_consent_to_active_grants,
    sync_egress_grants,
)
from src.server.services.writer_guard import advisory_key

OWNER = "user-owner"
INTRUDER = "user-intruder"
CONNECTION_ID = "11111111-1111-4111-8111-111111111111"
OTHER_CONNECTION_ID = "44444444-4444-4444-8444-444444444444"
UNKNOWN_CONNECTION_ID = "33333333-3333-4333-8333-333333333333"
WORKSPACE_ID = "22222222-2222-4222-8222-222222222222"
OTHER_WORKSPACE_ID = "55555555-5555-4555-8555-555555555555"
COMPUTER_ID = "66666666-6666-4666-8666-666666666666"
OTHER_COMPUTER_ID = "77777777-7777-4777-8777-777777777777"
VERSION = 7
#: A brokerage's curated policy is finance's connector rule.
finance = pytest.mark.pack("finance")

#: The statement kinds that write a grant row.
_GRANT_WRITE_KINDS = frozenset({"adopt", "insert", "retire"})


def _statement_kind(sql: str) -> str:
    """Which statement of the sync this is, read off the SQL itself.

    The fake dispatches on this and the ordering tests assert on it, so the two
    cannot drift, and a statement no arm recognizes fails loudly instead of
    falling through to whichever branch happens to be last.
    """
    flat = re.sub(r"\s+", " ", sql).strip()
    if "pg_advisory_xact_lock" in flat:
        return "lock"
    if "live_version" in flat:
        return "version"
    if "granted_capabilities" in flat:
        return "policy"
    if flat.startswith("SELECT s.name, s.url"):
        return "header_policy"
    if flat.startswith("SELECT COALESCE(g.server_name"):
        return "relay_map"
    if flat.startswith("DELETE FROM sandbox_egress_grant_claims"):
        return "unclaim"
    if flat.startswith("INSERT INTO sandbox_egress_grant_claims"):
        return "claim"
    if flat.startswith("INSERT"):
        return "insert"
    if flat.startswith("UPDATE sandbox_egress_grants g SET computer_id"):
        return "adopt"
    if "SET status = 'revoked'" in flat:
        return "retire"
    raise AssertionError(f"unclassified statement: {flat[:90]}")


def _statement(db, kind: str) -> tuple[str, Any, int]:
    """The single statement of a kind, so no test indexes one by position."""
    matches = [s for s in db.statements if _statement_kind(s[0]) == kind]
    assert len(matches) == 1, f"expected one {kind} statement, got {len(matches)}"
    return matches[0]


class _Cursor:
    """Models the six things this SQL's correctness rests on: the INSERT rows
    come from a SELECT over the connections table (not from the parameters),
    that SELECT filters on connection status as well as owner, each grant's
    tool policy is joined on from the connection's own stored consent, the
    grant store is keyed on the scope the upsert's conflict target names, the
    retirement sweeps every active grant in that scope outside the keep list
    that no live project of the machine still holds, and the live config
    version is re-read (under the lock) rather than trusted from the
    caller."""

    def __init__(self, connections: dict[str, str]) -> None:
        self._connections = connections  # connection_id -> owning user_id
        # connection_id -> status; absent means the default, connected.
        self.statuses: dict[str, str] = {}
        # connection_id -> the address it points at, which is what decides
        # whether we curate a policy for it; absent means a server we do not.
        # The ADDRESS and not the name: a row is named by its user and may be
        # renamed or repointed, so the vendor's own host is the only identity
        # a policy may be derived from.
        self.server_urls: dict[str, str] = {}
        # connection_id -> stored granted_capabilities; absent means NULL.
        self.capabilities: dict[str, list[str] | None] = {}
        # connection_id -> the catalog row it belongs to, so the header
        # upsert's "this row is somebody's OAuth grant already" predicate has
        # something to see.
        self.connection_names: dict[str, str] = {}
        # name -> the catalog row, as ``user_mcp_servers`` holds it. Only rows
        # listed here exist; ``enabled``/``transport``/``url`` default to what
        # a live remote row says so a test only states what it changes.
        self.servers: dict[str, dict] = {}
        # (scope, kind, subject) -> row, where the scope is whatever the upsert
        # arbitrates on: the machine when the workspace has one, the workspace
        # itself when it does not; the subject is a connection id for
        # ``oauth_mcp`` and the catalog row's name for ``header_mcp``.
        self.grants: dict[tuple, dict] = {}
        self._rows: list[dict] = []
        self._row: dict | None = None
        self.rowcount = 0
        self.depth = 0  # transaction nesting at the time of the last execute
        # (sql, params, depth); params is a tuple or a dict, as bound.
        self.statements: list[tuple[str, Any, int]] = []
        self.lock_keys: list[int] = []
        self.inserted_computer_ids: list[str | None] = []
        # The workspace's own live config version; None models a deleted
        # workspace.
        self.version: int | None = VERSION
        # ``computers.mcp_config_version``. Kept on the fake with no effect on
        # the CAS, so a test can prove the gate does not consult it.
        self.computer_version: int = 0
        # The machine the workspaces run on; None models ones with no computer.
        self.computer_id: str | None = COMPUTER_ID
        # workspace_id -> the machine that one project runs on, where it is not
        # the machine above. A rebind is the only thing that moves a project, so
        # a test that models none states nothing here.
        self.workspace_computers: dict[str, str | None] = {}
        # Projects whose row is tombstoned: their claims stop sparing anything.
        self.deleted_workspaces: set[str] = set()
        # (grant_id, workspace_id): 048's membership table, which the sweep
        # spares on and the credential map offers on.
        self.claims: set[tuple[str, str]] = set()

    def _machine_of(self, workspace_id: str) -> str | None:
        return self.workspace_computers.get(workspace_id, self.computer_id)

    def _live_version(self) -> int | None:
        """``w.mcp_config_version``, whatever the machine's column says."""
        return self.version

    async def execute(self, sql: str, params: tuple | dict) -> None:
        self.statements.append((sql, params, self.depth))
        statement = _statement_kind(sql)
        flat = re.sub(r"\s+", " ", sql)
        if statement == "lock":
            self.lock_keys.append(params[0])
        elif statement == "version":
            # The one read of the machine, under the lock and in the same row as
            # the version, so the grant's label and its fence are decided
            # together.
            (queried,) = params
            self._row = (
                None
                if self.version is None
                else {
                    "live_version": self._live_version(),
                    "computer_id": self._machine_of(queried),
                }
            )
        elif statement == "policy":
            # The policy read, keyed on connection_id under the same owner
            # predicate the INSERT uses.
            wanted, owner = params
            self._rows = [
                {
                    "connection_id": connection_id,
                    "server_url": self.server_urls.get(
                        connection_id, "https://mcp.example.com/own"
                    ),
                    "granted_capabilities": self.capabilities.get(connection_id),
                    **self._joined(connection_id),
                }
                for connection_id in wanted
                if self._connections.get(connection_id) == owner
            ]
        elif statement == "header_policy":
            # The header policy read, under the same owner predicate its
            # INSERT uses.
            owner, wanted = params
            self._rows = [
                {"name": name, **self._server(name)}
                for name in wanted
                if self.servers.get(name, {}).get("user_id", OWNER) == owner
                and name in self.servers
            ]
        elif statement == "insert" and "RETURNING server_name" in flat:
            (
                _user_id,
                workspace_id,
                computer_id,
                kind,
                policy_names,
                denylists,
                allowlists,
                policy_required,
                direct_only,
                owner,
                server_names,
                revoked,
            ) = params
            self.inserted_computer_ids.append(computer_id)
            scope = (
                computer_id
                if "ON CONFLICT (computer_id, kind, connection_id, server_name)" in flat
                else workspace_id
            )
            policy = dict(
                zip(
                    policy_names,
                    zip(
                        denylists,
                        allowlists,
                        policy_required,
                        direct_only,
                        strict=True,
                    ),
                )
            )
            self._rows = []
            for name in server_names:
                server = self.servers.get(name)
                # The source SELECT, predicate for predicate: the row must
                # exist, be this user's, be live, be streamable HTTP (the one
                # transport the relay dials), have an address, and carry no
                # OAuth connection short of a revoked one.
                if server is None or server.get("user_id", OWNER) != owner:
                    continue
                row = self._server(name)
                if not row["enabled"] or row["transport"] != "http":
                    continue
                if not row["url"]:
                    continue
                if any(
                    self._connections.get(cid) == owner
                    and self.statuses.get(cid, "connected") != revoked
                    for cid, cname in self.connection_names.items()
                    if cname == name
                ):
                    continue
                grant = self.grants.setdefault(
                    (scope, kind, name),
                    {
                        "grant_id": f"grant-for-{name}",
                        "status": "revoked",
                        "workspace_id": workspace_id,
                        "computer_id": computer_id,
                    },
                )
                grant["status"] = "active"
                grant["computer_id"] = computer_id
                grant["destination_url"] = row["url"]
                (
                    grant["tool_denylist"],
                    grant["tool_allowlist"],
                    grant["policy_required"],
                    grant["tool_direct_only"],
                ) = policy.get(name, (None, None, False, None))
                self._rows.append({"server_name": name, "grant_id": grant["grant_id"]})
        elif statement == "insert":
            # The servable list is unpacked as optional on purpose: the fake
            # filters on status only while the statement actually binds one, so
            # dropping the predicate shows up as a wrong grant set rather than
            # as an unpacking error here.
            (
                _user_id,
                workspace_id,
                computer_id,
                kind,
                policy_ids,
                denylists,
                allowlists,
                policy_required,
                direct_only,
                connection_ids,
                owner,
                *rest,
            ) = params
            servable = rest[0] if rest else None
            self.inserted_computer_ids.append(computer_id)
            # Keyed on what the conflict target names rather than on a
            # parameter: the machine's triple once there is a machine, 025's
            # workspace triple when there is not.
            scope = (
                computer_id
                if "ON CONFLICT (computer_id, kind, connection_id, server_name)" in flat
                else workspace_id
            )
            policy = dict(
                zip(
                    policy_ids,
                    zip(
                        denylists,
                        allowlists,
                        policy_required,
                        direct_only,
                        strict=True,
                    ),
                )
            )
            self._rows = []
            for connection_id in connection_ids:
                # The source SELECT: no matching row ⇒ nothing is inserted for
                # that id and ON CONFLICT never fires, so it never RETURNs.
                if self._connections.get(connection_id) != owner:
                    continue
                if (
                    servable is not None
                    and self.statuses.get(connection_id, "connected") not in servable
                ):
                    continue
                row = self.grants.setdefault(
                    (scope, kind, connection_id),
                    {
                        "grant_id": f"grant-for-{connection_id}",
                        "status": "revoked",
                        "workspace_id": workspace_id,
                        "computer_id": computer_id,
                    },
                )
                row["status"] = "active"
                # ``DO UPDATE SET computer_id = EXCLUDED.computer_id`` relabels
                # the row and leaves ``workspace_id`` alone, so a row adopted
                # from another project keeps naming that project.
                row["computer_id"] = computer_id
                # LEFT JOIN: a connection the policy read did not answer for
                # lands the column defaults, not a skipped row.
                (
                    row["tool_denylist"],
                    row["tool_allowlist"],
                    row["policy_required"],
                    row["tool_direct_only"],
                ) = policy.get(connection_id, (None, None, False, None))
                self._rows.append(
                    {"connection_id": connection_id, "grant_id": row["grant_id"]}
                )
        elif statement == "unclaim":
            self.claims = {
                (gid, ws)
                for gid, ws in self.claims
                if ws != params["workspace_id"] or gid in params["granted"]
            }
        elif statement == "claim":
            self.claims |= {(gid, params["workspace_id"]) for gid in params["granted"]}
        elif statement == "relay_map":
            # The machine's credential file, built from the same claims the
            # sweep spares on: an oauth row is named by its connection, a
            # header row by itself.
            self._rows = [
                {
                    "server_name": (
                        subject
                        if kind == GRANT_KIND_HEADER_MCP
                        else self.connection_names.get(subject)
                    ),
                    "grant_id": row["grant_id"],
                }
                for (_scope, kind, subject), row in self.grants.items()
                if row["status"] == "active"
                and str(row["computer_id"] or "") == str(params["computer_id"])
                and self._live_claimants_here(row)
            ]
        elif statement == "adopt":
            # Rekeying is the adoption: the store's key is the scope the upsert
            # arbitrates on, so relabelling a row onto the machine moves it to
            # the machine's key. The statement's NOT EXISTS arm is that key
            # being taken already, and the machine's row stays the survivor.
            target_id = params["computer_id"]
            moved = 0
            for key in list(self.grants):
                _scope, kind, subject = key
                row = self.grants[key]
                if kind != params["kind"]:
                    continue
                if row["workspace_id"] != params["workspace_id"]:
                    continue
                if str(row["computer_id"] or "") == str(target_id):
                    continue
                target = (target_id, kind, subject)
                if target in self.grants:
                    continue
                row["computer_id"] = target_id
                del self.grants[key]
                self.grants[target] = row
                moved += 1
            self.rowcount = moved
        else:
            keep = params["granted"]
            self._rows = []
            stale = [
                row
                for row in self.grants.values()
                if self._in_sweep_scope(row, params)
                and row["status"] == "active"
                and row["grant_id"] not in keep
                and not self._spared_by_a_sibling(row, params["workspace_id"])
            ]
            for row in stale:
                row["status"] = "revoked"
            self.rowcount = len(stale)

    def _in_sweep_scope(self, grant: dict, params: dict) -> bool:
        """``g.computer_id = %(computer_id)s OR g.workspace_id = %(...)s``.

        Every kind, not the call's: the set being replaced belongs to the
        workspace, so a grant of another kind the refs no longer name is the
        same overhang. A project with no machine binds the first arm to NULL,
        which is what reduces the one statement's scope to its own rows.
        """
        if grant["workspace_id"] == params["workspace_id"]:
            return True
        return (
            params["computer_id"] is not None
            and grant["computer_id"] == params["computer_id"]
        )

    def _live_claimants_here(self, grant: dict, *, but: str | None = None) -> set[str]:
        """The claims join to ``workspaces``, the machine included.

        A claimant is live when its row is not tombstoned and it still runs on
        the grant's machine: a rebound project leaves a claim behind on a row
        labelled with the machine it left. The map's join is ``=`` (NULL on
        either side matches nothing); the sweep's is ``IS NOT DISTINCT FROM``
        so a project with no machine spares its own rows for itself.
        """
        holders = set()
        for gid, ws in self.claims:
            if gid != grant["grant_id"] or ws == but:
                continue
            if ws in self.deleted_workspaces:
                continue
            machine = self._machine_of(ws)
            if but is None and (machine is None or grant["computer_id"] is None):
                continue
            if str(machine) == str(grant["computer_id"]):
                holders.add(ws)
        return holders

    def _spared_by_a_sibling(self, grant: dict, workspace_id: str) -> bool:
        """The sweep's NOT EXISTS, self-exclusion included.

        The syncing workspace's stale claims are gone before the sweep runs,
        so its rows are never spared: that is both the retirement the sweep is
        for and what reaches a loser the adoption left behind on another
        machine.
        """
        return bool(self._live_claimants_here(grant, but=workspace_id))

    def _joined(self, connection_id: str) -> dict:
        """The ``user_mcp_servers`` half of the policy read's LEFT JOIN.

        A connection is always held by a catalog row, and only an ``http`` row
        can hold one, so a test that registers no row still joins onto what an
        untouched live remote row says.
        """
        row = self._server(self.connection_names.get(connection_id, ""))
        return {
            k: row[k]
            for k in ("transport", "tool_binding", "binding_preset", "order_approval")
        }

    def _server(self, name: str) -> dict:
        """One catalog row, filled out the way an untouched live remote row is."""
        stored = self.servers.get(name) or {}
        return {
            "url": stored.get("url", f"https://{name}.example.test/mcp"),
            "enabled": stored.get("enabled", True),
            "transport": stored.get("transport", "http"),
            "tool_binding": stored.get("tool_binding") or {},
            "binding_preset": stored.get("binding_preset"),
            "order_approval": stored.get("order_approval") or {},
        }

    async def fetchall(self) -> list[dict]:
        return self._rows

    async def fetchone(self) -> dict | None:
        return self._row

    def active_grant_ids(self) -> set[str]:
        return {r["grant_id"] for r in self.grants.values() if r["status"] == "active"}

    def grant_row(self, subject: str, kind: str = GRANT_KIND_OAUTH_MCP) -> dict:
        """The subject's one grant row, whichever scope arbitrated it."""
        rows = [
            row
            for (_scope, k, c), row in self.grants.items()
            if k == kind and c == subject
        ]
        assert len(rows) == 1, f"expected one grant row, got {len(rows)}"
        return rows[0]

    def grant_writes(self) -> list[tuple[str, Any, int]]:
        """Only the statements that touch grant rows, the prep reads excluded.

        The lock, the read of the version and the machine, and the policy read
        all decide what the writes may do without writing a grant row
        themselves. The adoption UPDATE does write one, so it counts.
        """
        return [
            s for s in self.statements if _statement_kind(s[0]) in _GRANT_WRITE_KINDS
        ]


@pytest.fixture
def db():
    """A connections table with two connections, both owned by OWNER."""
    cursor = _Cursor({CONNECTION_ID: OWNER, OTHER_CONNECTION_ID: OWNER})

    @asynccontextmanager
    async def _cursor_cm(**kwargs):
        yield cursor

    @asynccontextmanager
    async def _transaction():
        cursor.depth += 1
        try:
            yield
        finally:
            cursor.depth -= 1

    class _Conn:
        cursor = staticmethod(_cursor_cm)
        transaction = staticmethod(_transaction)

    @asynccontextmanager
    async def _fake_db(conn=None):
        yield conn if conn is not None else _Conn()

    with patch("src.server.database.egress_grants.get_db_connection", new=_fake_db):
        yield cursor


async def _sync(
    user_id: str,
    *connection_ids: str,
    workspace_id: str = WORKSPACE_ID,
    config_version: int = VERSION,
):
    return await _sync_refs(
        user_id,
        [
            GrantRef(GRANT_KIND_OAUTH_MCP, f"server-{c}", connection_id=c)
            for c in connection_ids
        ],
        workspace_id=workspace_id,
        config_version=config_version,
    )


async def _sync_refs(
    user_id: str,
    refs,
    *,
    workspace_id: str = WORKSPACE_ID,
    config_version: int = VERSION,
):
    return await sync_egress_grants(
        user_id=user_id,
        workspace_id=workspace_id,
        refs=list(refs),
        config_version=config_version,
    )


class TestOwnership:
    @pytest.mark.asyncio
    async def test_the_owner_gets_a_grant(self, db):
        synced = await _sync(OWNER, CONNECTION_ID)
        assert synced.grants == {
            (GRANT_KIND_OAUTH_MCP, CONNECTION_ID): f"grant-for-{CONNECTION_ID}"
        }

    @pytest.mark.asyncio
    async def test_another_users_connection_yields_no_grant(self, db):
        """The id is real, but not theirs — it must bind into no workspace."""
        synced = await _sync(INTRUDER, CONNECTION_ID)
        assert synced.grants == {}

    @pytest.mark.asyncio
    async def test_an_unknown_connection_fails_the_same_way(self, db):
        """Same empty answer as the wrong-owner case: guessing ids teaches nothing."""
        synced = await _sync(OWNER, UNKNOWN_CONNECTION_ID)
        assert synced.grants == {}

    @pytest.mark.asyncio
    async def test_one_bad_id_does_not_cost_the_others_their_grants(self, db):
        synced = await _sync(OWNER, UNKNOWN_CONNECTION_ID, CONNECTION_ID)
        assert synced.grants == {
            (GRANT_KIND_OAUTH_MCP, CONNECTION_ID): f"grant-for-{CONNECTION_ID}"
        }

    @pytest.mark.asyncio
    async def test_the_predicate_is_in_the_sql_not_the_caller(self, db):
        """Pinned structurally too — the fake can only model what the SQL says.

        Were the ownership filter to move out of the statement, every arm above
        would still pass against a differently-shaped fake.
        """
        await _sync(OWNER, CONNECTION_ID)
        sql, params, _depth = _statement(db, "insert")
        flat = re.sub(r"\s+", " ", sql)
        assert "FROM user_mcp_oauth_connections c" in flat
        assert "WHERE c.connection_id = ANY(%s::uuid[]) AND c.user_id = %s" in flat
        # The inserted connection_id AND destination_url both come from the
        # connection row (c.connection_id, c.server_url), never a parameter —
        # a caller can never steer the grant at a host the token wasn't issued
        # for. No destination_url parameter exists to pass.
        assert (
            "SELECT %s, %s::uuid, %s::uuid, %s, c.connection_id, c.server_url" in flat
        )
        # Read from the tail: the predicate's parameters are the statement's
        # last three whatever the policy join binds ahead of them.
        assert params[-3:-1] == ([CONNECTION_ID], OWNER)
        assert params[3] == GRANT_KIND_OAUTH_MCP
        # The machine the grant is scoped to is read from the workspace row
        # under the same lock as the version, never taken from the caller. NULL
        # is right for a workspace with no computer.
        assert db.inserted_computer_ids == [COMPUTER_ID]
        db.computer_id = None
        db.inserted_computer_ids.clear()
        await _sync(OWNER, CONNECTION_ID)
        assert db.inserted_computer_ids == [None]


class TestConnectionStatusFilter:
    """A grant is spendable authority, so it may only be bound to a connection
    whose credential is still servable.

    The upsert's ``DO UPDATE SET status = 'active'`` makes this load-bearing in
    both directions: without the predicate, the next resolve of a workspace
    that still names a revoked connection would *reactivate* the grant the
    disconnect just retired, and a needs_reauth connection would carry an
    active grant the frontend already renders as broken.
    """

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", ["revoked", "needs_reauth"])
    async def test_a_non_servable_connection_gets_no_grant(self, db, status):
        db.statuses[CONNECTION_ID] = status

        synced = await _sync(OWNER, CONNECTION_ID)

        assert synced.grants == {}

    @pytest.mark.asyncio
    async def test_an_ambiguous_connection_still_gets_one(self, db):
        # refresh_ambiguous is servable: the old access token keeps working
        # until it expires, so cutting the grant would break a live sandbox.
        db.statuses[CONNECTION_ID] = "refresh_ambiguous"

        synced = await _sync(OWNER, CONNECTION_ID)

        assert synced.grants == {
            (GRANT_KIND_OAUTH_MCP, CONNECTION_ID): f"grant-for-{CONNECTION_ID}"
        }

    @pytest.mark.asyncio
    async def test_a_revoked_connections_grant_is_retired_not_reactivated(self, db):
        await _sync(OWNER, CONNECTION_ID, OTHER_CONNECTION_ID)
        db.statuses[CONNECTION_ID] = "revoked"

        # The stale catalog still names it, so the resolver still asks for it.
        synced = await _sync(OWNER, CONNECTION_ID, OTHER_CONNECTION_ID)

        assert synced.grants == {
            (GRANT_KIND_OAUTH_MCP, OTHER_CONNECTION_ID): (
                f"grant-for-{OTHER_CONNECTION_ID}"
            )
        }
        assert synced.retired == 1
        assert db.active_grant_ids() == {f"grant-for-{OTHER_CONNECTION_ID}"}

    @pytest.mark.asyncio
    async def test_the_status_predicate_is_in_the_sql_with_the_owner_one(self, db):
        """Structural, like the ownership pin: both predicates guard the same
        SELECT, and the servable vocabulary rides in as a parameter."""
        await _sync(OWNER, CONNECTION_ID)

        sql, params, _depth = _statement(db, "insert")
        assert "AND c.status = ANY(%s)" in re.sub(r"\s+", " ", sql)
        assert params[-1] == ["connected", "refresh_ambiguous"]


class TestIdempotence:
    @pytest.mark.asyncio
    async def test_re_syncing_returns_the_same_grant(self, db):
        first = await _sync(OWNER, CONNECTION_ID)
        second = await _sync(OWNER, CONNECTION_ID)
        assert first.grants == second.grants
        assert second.retired == 0


class TestRetirement:
    """The retire predicate is what closes the authorization overhang: an
    active grant the resolved set no longer contains must stop being
    spendable, and the upserted set is the only thing that protects a grant."""

    @pytest.mark.asyncio
    async def test_a_dropped_server_loses_its_grant(self, db):
        await _sync(OWNER, CONNECTION_ID, OTHER_CONNECTION_ID)
        synced = await _sync(OWNER, CONNECTION_ID)

        assert synced.retired == 1
        assert db.active_grant_ids() == {f"grant-for-{CONNECTION_ID}"}

    @pytest.mark.asyncio
    async def test_an_empty_set_retires_everything_active(self, db):
        await _sync(OWNER, CONNECTION_ID, OTHER_CONNECTION_ID)
        db.statements.clear()
        synced = await _sync(OWNER)

        assert synced.grants == {}
        assert synced.retired == 2
        assert db.active_grant_ids() == set()
        # Nothing to upsert ⇒ neither the adoption nor the INSERT is issued,
        # only the sweep.
        assert [_statement_kind(s[0]) for s in db.grant_writes()] == ["retire"]

    @pytest.mark.asyncio
    async def test_a_connection_that_vanished_loses_its_grant_too(self, db):
        """Its id is still resolved, but it no longer selects a row — the keep
        list is built from what was upserted, never from what was asked for."""
        await _sync(OWNER, CONNECTION_ID)
        db._connections.pop(CONNECTION_ID)
        synced = await _sync(OWNER, CONNECTION_ID)

        assert synced.grants == {}
        assert synced.retired == 1

    @pytest.mark.asyncio
    async def test_adoption_upsert_and_retirement_commit_together(self, db):
        """All three, because a machine-scoped upsert that commits without the
        adoption that fed it, or without its sweep, leaves overhang."""
        await _sync(OWNER, CONNECTION_ID)
        assert [_statement_kind(s[0]) for s in db.grant_writes()] == [
            "adopt",
            "insert",
            "retire",
        ]
        assert [depth for _sql, _params, depth in db.grant_writes()] == [1, 1, 1]

    @pytest.mark.asyncio
    async def test_the_fence_shares_that_transaction(self, db):
        """``pg_advisory_xact_lock`` outside the transaction would release at
        once, and a version read outside it could be overtaken before the
        writes land — both must sit in the same txn as the grant writes."""
        await _sync(OWNER, CONNECTION_ID)
        assert [depth for _sql, _params, depth in db.statements] == [1] * 8


class TestConfigVersionCAS:
    """A whole-set replacement cannot be merged with a concurrent one: two
    workers' sets need not overlap, so Postgres row locks protect nothing. The
    stale worker must therefore be told to stand down entirely — otherwise its
    upsert reactivates a grant the fresh worker just revoked (``ON CONFLICT DO
    UPDATE SET status='active'``) and its retirement revokes the fresh set."""

    @pytest.mark.asyncio
    async def test_a_stale_version_replaces_nothing(self, db):
        await _sync(OWNER, CONNECTION_ID)
        before = db.active_grant_ids()
        db.statements.clear()

        # A fresh worker bumped the config and synced; this resolver still
        # carries the old version.
        db.version = VERSION + 1
        synced = await _sync(OWNER, OTHER_CONNECTION_ID, config_version=VERSION)

        assert synced is None
        # Not "wrote something harmless" — issued no grant statement at all.
        assert db.grant_writes() == []
        assert db.active_grant_ids() == before

    @pytest.mark.asyncio
    async def test_a_matching_version_proceeds(self, db):
        synced = await _sync(OWNER, CONNECTION_ID, config_version=VERSION)
        assert synced is not None
        assert synced.grants == {
            (GRANT_KIND_OAUTH_MCP, CONNECTION_ID): f"grant-for-{CONNECTION_ID}"
        }

    @pytest.mark.asyncio
    async def test_a_deleted_workspace_replaces_nothing(self, db):
        """No row ⇒ no version ⇒ no match, rather than a NULL that compares
        equal to something."""
        db.version = None
        assert await _sync(OWNER, CONNECTION_ID) is None
        assert db.grant_writes() == []

    @pytest.mark.asyncio
    async def test_the_machines_own_version_never_gates(self, db):
        """``w.mcp_config_version`` alone, because it is what the writers move.

        ``computers.mcp_config_version`` is stamped by an asset sync, so it lags
        every config write, and a refusal here withholds the sync that would
        advance it. Gating on it wedged a sole-workspace machine for good: each
        resolve read the same lagging number, refused, and blocked its own
        repair.
        """
        db.computer_version = VERSION + 1

        synced = await _sync(OWNER, CONNECTION_ID, config_version=VERSION)
        assert synced.grants == {
            (GRANT_KIND_OAUTH_MCP, CONNECTION_ID): f"grant-for-{CONNECTION_ID}"
        }

    @pytest.mark.asyncio
    async def test_the_version_read_asks_only_the_workspace(self, db):
        """No join to ``computers``: the lagging column must not be readable here.

        A join is all it takes for the next reader to fold it back into the
        comparison, which is the shape of the livelock.
        """
        await _sync(OWNER, CONNECTION_ID)

        version_sql = re.sub(r"\s+", " ", _statement(db, "version")[0]).strip()
        assert version_sql == (
            "SELECT w.mcp_config_version AS live_version, w.computer_id "
            "FROM workspaces w WHERE w.workspace_id = %s AND w.status <> 'deleted'"
        )

    @pytest.mark.asyncio
    async def test_the_version_is_re_read_under_the_lock(self, db):
        """Order is the whole fix: locking after the read would let a newer
        sync commit in between, and never re-reading would trust the caller's
        stale copy."""
        await _sync(OWNER, CONNECTION_ID)
        kinds = [_statement_kind(sql) for sql, _params, _depth in db.statements]
        # The lock is the first statement, so nothing this replacement decides
        # on is read outside the fence: the version, the machine and the
        # consent are all read under it. The policy read in particular, since
        # reading consent before the lock would let a newer sync's consent land
        # under this one's writes.
        assert kinds == [
            "lock",
            "version",
            "policy",
            "adopt",
            "insert",
            "unclaim",
            "claim",
            "retire",
        ]

    @pytest.mark.asyncio
    async def test_the_owners_lock_is_the_only_one_and_domain_separated(self, db):
        await _sync(OWNER, CONNECTION_ID)
        # One lock, the owner's, taken before anything is read. A narrowing
        # consent holds it over every workspace of the user at once, including
        # the ones being created while it runs, and it is also what orders two
        # workers replacing the same set: a machine has exactly one owner and
        # every project on it is that owner's, so two replacements that could
        # collide on a machine are two of this user's.
        assert db.lock_keys == [advisory_key("EGU", OWNER)]

        # The key is the owner's whatever the placement, so a project with no
        # machine queues with its siblings instead of taking one of its own.
        db.computer_id = None
        db.lock_keys.clear()
        await _sync(OWNER, CONNECTION_ID)
        assert db.lock_keys == [advisory_key("EGU", OWNER)]

        # Two owners converge concurrently rather than queueing.
        assert advisory_key("EGU", OWNER) != advisory_key("EGU", INTRUDER)
        # And the tag keeps this key off the per-set and per-machine domains,
        # and off the writer guard's thread and namespace keys.
        for domain in ("EG", "C", "T", "N"):
            assert advisory_key("EGU", OWNER) != advisory_key(domain, OWNER)


class TestMachineScope:
    """Whose set this is. The upsert arbitrates on the machine's triple once the
    workspace has one, and the sweep spans the same scope, so two projects on
    one computer share a credential's grant instead of each holding a row the
    other's replacement revokes. A grant made before the machine existed is
    moved onto it rather than duplicated."""

    @pytest.mark.asyncio
    async def test_two_workspaces_on_one_computer_share_one_grant(self, db):
        first = await _sync(OWNER, CONNECTION_ID)
        second = await _sync(OWNER, CONNECTION_ID, workspace_id=OTHER_WORKSPACE_ID)

        assert second.grants == first.grants
        # One row for the one credential, and the second sync leaves the first
        # project's grant alone. Were the upsert keyed per project while the
        # sweep spans the machine, each sync would revoke its sibling's row.
        assert len(db.grants) == 1
        assert second.retired == 0
        assert db.active_grant_ids() == {f"grant-for-{CONNECTION_ID}"}

    @pytest.mark.asyncio
    async def test_a_grant_made_before_the_machine_is_adopted_not_duplicated(self, db):
        db.computer_id = None
        await _sync(OWNER, CONNECTION_ID)

        db.computer_id = COMPUTER_ID
        synced = await _sync(OWNER, CONNECTION_ID)

        # The existing row is relabelled onto the machine, so the machine-keyed
        # upsert finds it. Without that move the upsert sees no conflict and
        # tries to add a second row for the same credential, which is the
        # collision 025's workspace triple still refuses.
        assert len(db.grants) == 1
        row = db.grant_row(CONNECTION_ID)
        assert row["computer_id"] == COMPUTER_ID
        assert row["status"] == "active"
        assert synced.grants == {
            (GRANT_KIND_OAUTH_MCP, CONNECTION_ID): f"grant-for-{CONNECTION_ID}"
        }
        assert synced.retired == 0
        # Scoped by the project it is moving off and the machine it moves onto,
        # both read under the lock rather than passed in.
        assert _statement(db, "adopt")[1] == {
            "computer_id": COMPUTER_ID,
            "workspace_id": WORKSPACE_ID,
            "kind": GRANT_KIND_OAUTH_MCP,
        }

    @pytest.mark.asyncio
    async def test_the_upsert_and_the_sweep_arbitrate_on_the_same_scope(self, db):
        """Structural, because the two halves are one replacement: a
        machine-scoped upsert with a project-scoped sweep leaves overhang, and a
        project-scoped upsert under the machine's lock revokes a sibling's
        grants."""
        await _sync(OWNER, CONNECTION_ID)
        insert = re.sub(r"\s+", " ", _statement(db, "insert")[0])
        assert (
            "ON CONFLICT (computer_id, kind, connection_id, server_name) "
            "WHERE computer_id IS NOT NULL" in insert
        )
        retire = re.sub(r"\s+", " ", _statement(db, "retire")[0])
        assert (
            "WHERE (g.computer_id = %(computer_id)s "
            "OR g.workspace_id = %(workspace_id)s::uuid)" in retire
        )

        # A workspace with no computer keeps 045's workspace key, and has
        # nothing to adopt onto. The sweep is the very same statement: its
        # machine arm binds to NULL, so the scope reduces to this project's own
        # rows with no second spelling of the predicate to keep in step.
        db.statements.clear()
        db.computer_id = None
        await _sync(OWNER, CONNECTION_ID)
        insert = re.sub(r"\s+", " ", _statement(db, "insert")[0])
        assert "ON CONFLICT (workspace_id, kind, connection_id, server_name)" in insert
        sql, params, _depth = _statement(db, "retire")
        assert re.sub(r"\s+", " ", sql) == retire
        assert params["computer_id"] is None
        assert [_statement_kind(s[0]) for s in db.grant_writes()] == [
            "insert",
            "retire",
        ]


class TestTheUnionOfTheMachinesProjects:
    """A machine's desired grant set is the union of what its live projects
    resolve, so one project's replacement never speaks for another's.

    Without this, a project that resolves nothing -- a fresh one, or one whose
    servers are all local -- would sweep a sibling's grant away mid-turn, and
    the sibling would only find out when its next vendor call 404s. The union
    is read from the grant table rather than recomputed: a row is there because
    some project resolved that connection, and it stays while that project is
    alive and still on this machine.
    """

    @pytest.mark.asyncio
    async def test_a_project_resolving_nothing_spares_its_siblings_grant(self, db):
        await _sync(OWNER, CONNECTION_ID, workspace_id=WORKSPACE_ID)
        held = db.grant_row(CONNECTION_ID)["grant_id"]

        synced = await _sync(OWNER, workspace_id=OTHER_WORKSPACE_ID)

        assert synced.grants == {}
        assert synced.retired == 0
        assert db.active_grant_ids() == {held}

    @pytest.mark.asyncio
    async def test_the_sweep_still_drops_what_this_project_stopped_resolving(self, db):
        """Sparing every row on the machine would make retirement impossible;
        only a SIBLING's claim spares one, and this project has none."""
        await _sync(OWNER, CONNECTION_ID, OTHER_CONNECTION_ID)

        synced = await _sync(OWNER, CONNECTION_ID)

        assert synced.retired == 1
        assert db.grant_row(OTHER_CONNECTION_ID)["status"] == "revoked"

    @pytest.mark.asyncio
    async def test_a_tombstoned_projects_grant_is_not_spared(self, db):
        """Its authorization has to end with it, or a deleted project would
        pin a credential open on the machine for good."""
        await _sync(OWNER, CONNECTION_ID, workspace_id=WORKSPACE_ID)
        db.deleted_workspaces.add(WORKSPACE_ID)

        synced = await _sync(OWNER, workspace_id=OTHER_WORKSPACE_ID)

        assert synced.retired == 1
        assert db.active_grant_ids() == set()

    @pytest.mark.asyncio
    async def test_the_union_is_the_sweeps_own_subquery(self, db):
        """Read ahead of the sweep instead, a sibling's sync could commit
        between the two and have its brand-new grant revoked by this one; in
        the statement there is no window to commit into."""
        await _sync(OWNER, CONNECTION_ID)

        sql, params, depth = _statement(db, "retire")
        assert depth == 1
        assert params["computer_id"] == COMPUTER_ID
        assert params["workspace_id"] == WORKSPACE_ID
        flat = re.sub(r"\s+", " ", sql)
        assert "NOT EXISTS ( SELECT 1 FROM sandbox_egress_grant_claims cl" in flat
        assert "JOIN workspaces w ON w.workspace_id = cl.workspace_id" in flat
        assert "cl.grant_id = g.grant_id" in flat
        assert "w.computer_id IS NOT DISTINCT FROM g.computer_id" in flat
        assert "w.status <> 'deleted'" in flat
        assert "w.workspace_id IS DISTINCT FROM %(workspace_id)s::uuid" in flat

    @pytest.mark.asyncio
    async def test_a_rebound_siblings_leftover_grant_is_not_spared(self, db):
        """A holder has to be alive AND still on this machine.

        047 moved the row's scope to ``computer_id`` and left ``workspace_id``
        as the provenance of whoever first resolved it, so a project that
        rebinds leaves rows behind whose named workspace is alive on another
        machine. They are unreachable from either sandbox, and sparing them
        keeps a credential open on a machine no live project of which asked
        for it.
        """
        await _sync(OWNER, CONNECTION_ID, workspace_id=OTHER_WORKSPACE_ID)
        assert db.grant_row(CONNECTION_ID)["computer_id"] == COMPUTER_ID

        db.workspace_computers[OTHER_WORKSPACE_ID] = OTHER_COMPUTER_ID
        synced = await _sync(OWNER, workspace_id=WORKSPACE_ID)

        assert synced.retired == 1
        assert db.active_grant_ids() == set()

    @pytest.mark.asyncio
    async def test_the_credential_map_reads_liveness_the_same_way(self, db):
        """One file per sandbox, so the map and the sweep have to agree on what
        a live grant is: a row the sweep will revoke must not be offered to a
        sandbox in between, and a row still bound in the file must not be one
        the sweep spares nowhere."""
        db.connection_names[CONNECTION_ID] = "vendor"
        await _sync(OWNER, CONNECTION_ID, workspace_id=OTHER_WORKSPACE_ID)

        assert await active_relay_grants_for_computer(COMPUTER_ID, user_id=OWNER) == {
            "vendor": f"grant-for-{CONNECTION_ID}"
        }

        db.workspace_computers[OTHER_WORKSPACE_ID] = OTHER_COMPUTER_ID
        assert await active_relay_grants_for_computer(COMPUTER_ID, user_id=OWNER) == {}

    @pytest.mark.asyncio
    async def test_a_deleted_creator_leaves_the_siblings_claim_alive(self, db):
        """047 named the first resolver only; the sibling that reuses the row
        is a claimant in its own right, so the creator's tombstone neither
        drops the row from the map nor lets a sweep revoke it."""
        db.connection_names[CONNECTION_ID] = "vendor"
        await _sync(OWNER, CONNECTION_ID, workspace_id=WORKSPACE_ID)
        held = db.grant_row(CONNECTION_ID)["grant_id"]
        await _sync(OWNER, CONNECTION_ID, workspace_id=OTHER_WORKSPACE_ID)
        assert db.claims == {(held, WORKSPACE_ID), (held, OTHER_WORKSPACE_ID)}

        db.deleted_workspaces.add(WORKSPACE_ID)

        assert await active_relay_grants_for_computer(COMPUTER_ID, user_id=OWNER) == {
            "vendor": held
        }
        synced = await _sync(OWNER, CONNECTION_ID, workspace_id=OTHER_WORKSPACE_ID)
        assert synced.retired == 0
        assert db.active_grant_ids() == {held}

        # The last claim leaving is what retires it.
        synced = await _sync(OWNER, workspace_id=OTHER_WORKSPACE_ID)
        assert synced.retired == 1
        assert (held, OTHER_WORKSPACE_ID) not in db.claims

    @pytest.mark.asyncio
    async def test_the_claims_move_in_the_grant_transaction(self, db):
        """A claim committed apart from its grant is a sweep that reads the
        wrong membership in between."""
        await _sync(OWNER, CONNECTION_ID)

        _sql, params, depth = _statement(db, "claim")
        assert depth == 1
        assert params["workspace_id"] == WORKSPACE_ID
        _sql, _params, depth = _statement(db, "unclaim")
        assert depth == 1
        await active_relay_grants_for_computer(COMPUTER_ID, user_id=OWNER)
        sql, params, _depth = _statement(db, "relay_map")
        flat = re.sub(r"\s+", " ", sql)
        assert "EXISTS ( SELECT 1 FROM sandbox_egress_grant_claims cl" in flat
        assert "w.user_id = %(user_id)s" in flat

    @pytest.mark.asyncio
    async def test_a_project_with_no_machine_sweeps_only_its_own(self, db):
        """It is its own machine, so it has nobody to share a set with: the
        machine arm of the scope is NULL rather than a match against every
        unbound grant of every user, which is what ``IS NOT DISTINCT FROM``
        would have made it."""
        db.computer_id = None
        await _sync(OWNER, CONNECTION_ID, workspace_id=OTHER_WORKSPACE_ID)
        await _sync(OWNER, OTHER_CONNECTION_ID, workspace_id=WORKSPACE_ID)
        sibling = db.grant_row(CONNECTION_ID)["grant_id"]

        synced = await _sync(OWNER, workspace_id=WORKSPACE_ID)

        assert synced.retired == 1
        assert db.active_grant_ids() == {sibling}


class TestToolPolicy:
    """What each grant is allowed to permit, and where that answer comes from.

    The counterpart of the resolver's identity tests: both halves derive the
    denial from the connection's consented ``server_url``, and if they ever
    disagree a tool is either hidden from the prompt and still callable, or
    offered to the agent and refused at the relay.
    """

    def _policy(self, db, connection_id: str = CONNECTION_ID):
        row = db.grant_row(connection_id)
        denylist = row["tool_denylist"]
        return (
            None if denylist is None else set(json.loads(denylist)),
            row["policy_required"],
        )

    @pytest.mark.asyncio
    async def test_a_server_we_curate_nothing_for_carries_no_policy(self, db):
        """NULL, not empty -- the relay reads it as "no policy", as before."""
        db.server_urls[CONNECTION_ID] = "https://mcp.example.com/own"
        await _sync(OWNER, CONNECTION_ID)
        assert self._policy(db) == (None, False)

    @finance
    @pytest.mark.asyncio
    async def test_the_vendor_comes_from_the_address_not_the_row_name(self, db):
        """A row named anything, at a broker's host, still carries its policy.

        The name is the user's to choose and to edit, so it decides nothing
        here. The address is what the token was issued for and what the relay
        dials, and it is the only identity the denial is derived from.
        """
        db.server_urls[CONNECTION_ID] = "https://mcp.moomoo.com/mcp"
        db.capabilities[CONNECTION_ID] = ["market_data"]
        await _sync(OWNER, CONNECTION_ID)
        denied, required = self._policy(db)
        assert required is True
        assert "trading_order_place" in denied
        assert "quote_stock_quote" not in denied

    @pytest.mark.asyncio
    async def test_an_address_we_do_not_ship_gets_no_vendors_denial(self, db):
        """The mirror: a reserved name pointed elsewhere is not that vendor.

        Deriving from the name gave this row moomoo's denial -- a list of tool
        names this server does not publish, which refuses nothing and passes
        everything it actually does publish.
        """
        db.server_urls[CONNECTION_ID] = "https://not-moomoo.example.test/mcp"
        db.capabilities[CONNECTION_ID] = ["market_data"]
        await _sync(OWNER, CONNECTION_ID)
        assert self._policy(db) == (None, False)

    @finance
    @pytest.mark.asyncio
    async def test_both_policy_columns_are_written(self, db):
        """The old column too, because the old code is still serving.

        A blue/green cutover runs both colours at once, and the draining one
        authorizes off ``tool_allowlist``. Writing only the denial left it
        enforcing whatever the last deploy froze there -- so a user who
        declined trading here was still refused by this colour and permitted by
        the other, for as long as the old one had a connection open.
        """
        db.server_urls[CONNECTION_ID] = "https://mcp.moomoo.com/mcp"
        db.capabilities[CONNECTION_ID] = ["market_data"]
        await _sync(OWNER, CONNECTION_ID)
        row = db.grant_row(CONNECTION_ID)
        permitted = set(json.loads(row["tool_allowlist"]))
        assert "quote_stock_quote" in permitted
        assert "trading_order_place" not in permitted

    @finance
    @pytest.mark.asyncio
    async def test_the_direct_only_set_is_the_granted_paper_trading_tools(self, db):
        """What the relay refuses a sandbox: the tools the model calls itself.

        Derived from the same consent as the denial, so declining the group
        both denies the tools everywhere and leaves nothing to bind directly.
        """
        db.server_urls[CONNECTION_ID] = "https://mcp.moomoo.com/mcp"
        db.capabilities[CONNECTION_ID] = ["market_data", "paper_trading"]
        await _sync(OWNER, CONNECTION_ID)
        direct = set(json.loads(db.grant_row(CONNECTION_ID)["tool_direct_only"]))
        assert "sim_trade_input_order" in direct
        assert "quote_stock_quote" not in direct

    @finance
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "stored",
        [
            {"tool_binding": {"sim_trade_position_list": "ptc"}},
            {"binding_preset": "ptc_only"},
        ],
    )
    async def test_a_row_sending_a_tool_to_the_sandbox_keeps_it_reachable_there(
        self, db, stored
    ):
        """Rows spell the sandbox path ``ptc`` and ``ptc_only`` until a release
        migrates them. Left unread, either word is skipped and the paper read
        falls to its group's ``direct`` default, which shuts the sandbox out."""
        db.server_urls[CONNECTION_ID] = "https://mcp.moomoo.com/mcp"
        db.capabilities[CONNECTION_ID] = ["market_data", "paper_trading"]
        db.connection_names[CONNECTION_ID] = "moomoo"
        db.servers["moomoo"] = stored
        await _sync(OWNER, CONNECTION_ID)
        direct = set(json.loads(db.grant_row(CONNECTION_ID)["tool_direct_only"]))
        assert "sim_trade_position_list" not in direct
        assert "sim_trade_input_order" in direct

    @finance
    @pytest.mark.asyncio
    async def test_a_granted_live_order_tool_is_refused_to_the_sandbox(self, db):
        """Consenting to trading grants the tools as tool calls and nothing
        else: the relay is told to refuse a sandbox caller every one of them,
        so an order cannot be placed from inside an ``execute_code``."""
        db.server_urls[CONNECTION_ID] = "https://mcp.moomoo.com/mcp"
        db.capabilities[CONNECTION_ID] = ["market_data", "account", "trading"]
        await _sync(OWNER, CONNECTION_ID)
        direct = set(json.loads(db.grant_row(CONNECTION_ID)["tool_direct_only"]))
        assert {
            "trading_order_place",
            "trading_order_cancel",
            "trading_order_confirm",
            "trading_order_replace",
        } <= direct
        assert "quote_stock_quote" not in direct

    @pytest.mark.asyncio
    async def test_no_granted_direct_group_stores_no_direct_set(self, db):
        db.server_urls[CONNECTION_ID] = "https://mcp.moomoo.com/mcp"
        db.capabilities[CONNECTION_ID] = ["market_data"]
        await _sync(OWNER, CONNECTION_ID)
        assert db.grant_row(CONNECTION_ID)["tool_direct_only"] is None

    @finance
    @pytest.mark.asyncio
    async def test_a_brokerage_with_no_recorded_consent_denies_its_curation(self, db):
        """The one state that must fail closed rather than permissive."""
        db.server_urls[CONNECTION_ID] = "https://mcp.moomoo.com/mcp"
        db.capabilities[CONNECTION_ID] = None
        await _sync(OWNER, CONNECTION_ID)
        denied, required = self._policy(db)
        assert required is True
        assert {"trading_order_place", "quote_stock_quote"} <= denied


class TestHeaderGrants:
    """The second kind: a catalog row that authenticates with its own headers.

    Which rows are *offered* here is ``grant_scope``'s answer; what this layer
    owes is that the offer is checked against the row rather than taken on
    trust, exactly as the OAuth half checks the connection. The row supplies
    the destination, and a row that is not this user's, not live, not remote or
    already somebody's OAuth grant produces nothing.
    """

    def _ref(self, name: str = "fuyao_meta") -> GrantRef:
        return GrantRef(GRANT_KIND_HEADER_MCP, name)

    @pytest.mark.asyncio
    async def test_a_live_remote_row_gets_a_grant_pinned_to_its_address(self, db):
        db.servers["fuyao_meta"] = {"url": "https://fuyao.example.test/mcp"}

        synced = await _sync_refs(OWNER, [self._ref()])

        assert synced.grants == {
            (GRANT_KIND_HEADER_MCP, "fuyao_meta"): "grant-for-fuyao_meta"
        }
        row = db.grant_row("fuyao_meta", kind=GRANT_KIND_HEADER_MCP)
        # The address comes from the row inside the INSERT, never from the
        # caller: there is no destination parameter to pass.
        assert row["destination_url"] == "https://fuyao.example.test/mcp"

    @pytest.mark.asyncio
    async def test_a_row_that_is_not_in_the_catalog_gets_nothing(self, db):
        assert (await _sync_refs(OWNER, [self._ref()])).grants == {}

    @pytest.mark.asyncio
    async def test_another_users_row_gets_nothing(self, db):
        db.servers["fuyao_meta"] = {"user_id": INTRUDER}
        assert (await _sync_refs(OWNER, [self._ref()])).grants == {}

    @pytest.mark.asyncio
    async def test_a_disabled_row_gets_nothing(self, db):
        """The upsert reactivates, so the predicate has to be in the statement.

        Without it a row switched off between the resolve and this write would
        have its previous grant flipped back to active.
        """
        db.servers["fuyao_meta"] = {"enabled": False}
        assert (await _sync_refs(OWNER, [self._ref()])).grants == {}

    @pytest.mark.asyncio
    async def test_a_stdio_row_gets_nothing(self, db):
        """There is no address for the relay to dial, so there is no grant."""
        db.servers["fuyao_meta"] = {"transport": "stdio", "url": ""}
        assert (await _sync_refs(OWNER, [self._ref()])).grants == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "status", ["connected", "refresh_ambiguous", "needs_reauth"]
    )
    async def test_a_row_with_a_connection_gets_nothing(self, db, status):
        """One row, one credential: while a connection claims the row, it is
        the grant, servable or not.

        Both kinds at once would leave the relay holding two answers for one
        address, and the second one would spend a credential the user last
        consented to somewhere else. An expired token is not a disconnect:
        the user was told the row's headers are not sent while it is
        connected, and only revoking says otherwise.
        """
        db.connection_names[CONNECTION_ID] = "fuyao_meta"
        db.statuses[CONNECTION_ID] = status
        db.servers["fuyao_meta"] = {}
        assert (await _sync_refs(OWNER, [self._ref()])).grants == {}

    @pytest.mark.asyncio
    async def test_a_revoked_connection_leaves_the_row_to_its_headers(self, db):
        db.connection_names[CONNECTION_ID] = "fuyao_meta"
        db.statuses[CONNECTION_ID] = "revoked"
        db.servers["fuyao_meta"] = {}
        assert (await _sync_refs(OWNER, [self._ref()])).grants == {
            (GRANT_KIND_HEADER_MCP, "fuyao_meta"): "grant-for-fuyao_meta"
        }

    @pytest.mark.asyncio
    async def test_the_row_decides_which_tools_the_sandbox_may_not_call(self, db):
        """The direct set is the row's own binding map, since it has no consent.

        It is what the relay refuses a sandbox caller, and it is the reason the
        policy is computed for this kind at all.
        """
        db.servers["fuyao_meta"] = {"tool_binding": {"list_markets": "direct"}}

        await _sync_refs(OWNER, [self._ref()])

        row = db.grant_row("fuyao_meta", kind=GRANT_KIND_HEADER_MCP)
        assert set(json.loads(row["tool_direct_only"])) == {"list_markets"}
        # Nothing curates this address, so there is no denial to carry.
        assert row["tool_denylist"] is None
        assert row["policy_required"] is False

    @pytest.mark.asyncio
    async def test_the_insert_carries_every_predicate_the_fake_models(self, db):
        """The fake reimplements this SELECT's predicates, so only the
        statement text can prove the SQL still spells them.

        Dropping ``s.enabled = TRUE`` from the INSERT fails nothing else here:
        the cursor would keep filtering on its own copy and every test above
        would stay green while a disabled row got its grant back.
        """
        db.servers["fuyao_meta"] = {}
        await _sync_refs(OWNER, [self._ref()])

        insert = next(
            sql
            for sql, _params, _depth in db.grant_writes()
            if sql.lstrip().startswith("INSERT") and "kind, server_name" in sql
        )
        for predicate in (
            "s.enabled = TRUE",
            "s.transport = 'http'",
            "COALESCE(s.url, '') <> ''",
            "NOT EXISTS",
            "c.status <> %s",
        ):
            assert predicate in insert

    @pytest.mark.asyncio
    async def test_retirement_sweeps_both_kinds_together(self, db):
        """The set being replaced is the workspace's, not one kind's.

        A sweep scoped to the kind being written would leave the other kind's
        grants active for a workspace that no longer resolves them, which is
        the overhang the whole-set replacement exists to close.
        """
        db.servers["fuyao_meta"] = {}
        await _sync_refs(
            OWNER,
            [
                self._ref(),
                GrantRef(
                    GRANT_KIND_OAUTH_MCP, "server-conn", connection_id=CONNECTION_ID
                ),
            ],
        )
        assert db.active_grant_ids() == {
            "grant-for-fuyao_meta",
            f"grant-for-{CONNECTION_ID}",
        }

        synced = await _sync_refs(OWNER, [self._ref()])

        assert synced.retired == 1
        assert db.active_grant_ids() == {"grant-for-fuyao_meta"}


class TestApplyConsentToActiveGrants:
    """Narrowing consent has to bite when the user confirms it.

    A reconnect writes the new keys onto the connection, but the relay reads
    the grant. Leaving the grants to a later resolve meant a user who
    reconnected specifically to switch trading *off* kept an agent that could
    place orders until something happened to re-sync -- and indefinitely if
    that failed, since the failure is a log line.
    """

    @staticmethod
    def _db(server_url: str | None, capabilities: list[str] | None):
        statements: list[tuple[str, tuple, int]] = []
        depth = [0]

        class _C:
            rowcount = 1

            def __init__(self):
                self._rows: list[dict] = []
                self._last = ""

            async def execute(self, sql, params=None):
                statements.append((sql, params, depth[0]))
                self._last = sql

            async def fetchall(self):
                return self._rows

            async def fetchone(self):
                # The owner is read first, only to name the lock; the consent is
                # re-read afterwards, under it.
                if "SELECT user_id" in getattr(self, "_last", ""):
                    return {"user_id": OWNER}
                return {
                    "server_url": server_url,
                    "granted_capabilities": capabilities,
                }

        @asynccontextmanager
        async def _cursor_cm(**kwargs):
            yield _C()

        @asynccontextmanager
        async def _transaction():
            depth[0] += 1
            try:
                yield
            finally:
                depth[0] -= 1

        class _Conn:
            cursor = staticmethod(_cursor_cm)
            transaction = staticmethod(_transaction)

        @asynccontextmanager
        async def _fake_db(conn=None):
            yield _Conn()

        return _fake_db, statements

    async def _run(self, server_url, capabilities, **kwargs):
        fake, statements = self._db(server_url, capabilities, **kwargs)
        with patch("src.server.database.egress_grants.get_db_connection", new=fake):
            await apply_consent_to_active_grants(CONNECTION_ID)
        return statements

    async def _apply(self, server_url, capabilities):
        statements = await self._run(server_url, capabilities)
        update = next(s for s in statements if s[0].lstrip().startswith("UPDATE"))
        denylist, allowlist, required, direct_only, connection_id = update[1]
        assert connection_id == CONNECTION_ID
        assert (direct_only is None) or set(json.loads(direct_only)) <= (
            set(json.loads(allowlist)) if allowlist else set()
        )
        assert "status = 'active'" in update[0]
        # Both columns, for the reason the sync writes both: the other blue/green
        # colour authorizes off the allowlist, and a narrowing that never
        # reached it is a narrowing that half the fleet ignores.
        permitted = None if allowlist is None else set(json.loads(allowlist))
        denied = None if denylist is None else set(json.loads(denylist))
        assert (permitted is None) == (denied is None)
        return denied, required, permitted

    @pytest.mark.asyncio
    async def test_it_bounds_how_long_it_will_wait_for_the_lock(self):
        """This runs in the OAuth callback, behind a lock its own syncs take.

        Unbounded, a wedged grant sync holds the user's connect open for as long
        as it stays wedged. Bounded, Postgres raises inside the transaction,
        which rolls back and releases whatever was taken, and the callback reads
        that like any other failure to settle consent: it revokes the grants
        rather than leaving them carrying a policy nobody confirmed.
        """
        statements = await self._run("https://mcp.moomoo.com/mcp", ["market_data"])
        bound = next(s for s in statements if "lock_timeout" in s[0])
        locks = [s for s in statements if "pg_advisory_xact_lock" in s[0]]
        # Inside the transaction (SET LOCAL is scoped to it) and before the wait
        # it is meant to bound.
        assert bound[2] > 0
        assert statements.index(bound) < statements.index(locks[0])

    @pytest.mark.asyncio
    async def test_it_fences_the_workspaces_that_do_not_exist_yet(self):
        """The sync it races may be in a workspace no query here can name.

        Enumerating the owner's workspaces and locking each fenced only the rows
        that existed when the SELECT ran. A workspace being created alongside
        this connect holds no grant, appears in no enumeration, and its first
        sync is precisely the writer that has read the old consent and not yet
        committed -- so it was free to write the wider policy after the
        narrowing landed, with no version bump left to correct it. One lock over
        the user covers the workspaces and the ones still arriving alike.
        """
        statements = await self._run("https://mcp.moomoo.com/mcp", ["market_data"])
        assert not any("FROM workspaces" in s[0] for s in statements)
        locks = [s for s in statements if "pg_advisory_xact_lock" in s[0]]
        assert [s[1][0] for s in locks] == [advisory_key("EGU", OWNER)]
        # Re-read under the lock, never carried in from the query that named it.
        consent = next(
            s for s in statements if "granted_capabilities" in s[0] and "SELECT" in s[0]
        )
        assert statements.index(consent) > statements.index(locks[-1])

    @finance
    @pytest.mark.asyncio
    async def test_it_writes_the_consent_the_connection_now_records(self):
        denied, required, permitted = await self._apply(
            "https://mcp.moomoo.com/mcp", ["market_data"]
        )
        assert required is True
        assert "trading_order_place" in denied
        assert "quote_stock_quote" not in denied
        assert "trading_order_place" not in permitted

    @finance
    @pytest.mark.asyncio
    async def test_widening_clears_what_the_previous_consent_denied(self):
        """Idempotent in both directions, which is what makes it unconditional.

        A grant carrying the old narrower denial would keep refusing the group
        the user just granted, so the same write has to be able to shrink the
        list as well as grow it.
        """
        denied, required, permitted = await self._apply(
            "https://mcp.moomoo.com/mcp",
            ["market_data", "watchlists", "account", "rehearsal", "trading"],
        )
        assert required is True
        assert "trading_order_place" not in denied
        assert "trading_order_place" in permitted

    @pytest.mark.asyncio
    async def test_a_server_we_curate_nothing_for_is_left_with_no_policy(self):
        assert await self._apply("https://mcp.example.com/own", None) == (
            None,
            False,
            None,
        )

    @pytest.mark.asyncio
    async def test_it_takes_the_syncs_own_lock_before_it_reads(self):
        """Otherwise the sync it races writes the pre-narrowing policy back.

        ``sync_egress_grants`` reads the connection's consent inside its
        transaction and writes the grant from it. Interleaved, this update lands
        between those two and the sync's upsert overwrites it -- and no version
        bump can save it, because the sync CASed successfully before any of this
        started. The lock is what makes the two orders the only two possible.
        """
        statements = await self._run("https://mcp.moomoo.com/mcp", ["market_data"])
        locks = [s for s in statements if "pg_advisory_xact_lock" in s[0]]
        assert [s[1][0] for s in locks] == [advisory_key("EGU", OWNER)]
        # Held, not merely taken: a lock released before the write fences
        # nothing, and transaction-scoped is the only way to hold one here.
        update = next(s for s in statements if s[0].lstrip().startswith("UPDATE"))
        assert all(s[2] > 0 for s in locks)
        assert update[2] > 0
        assert statements.index(update) > statements.index(locks[-1])


HEADER_SERVER = "fund_desk"


class TestApplyBindingToActiveHeaderGrants:
    """The header half of the same contract, keyed by the row instead.

    ``apply_consent_to_active_grants`` matches on ``connection_id``, so it
    reaches no grant of a row that authenticates with its own headers. A
    binding change still has to bite at once: the relay reads the grant, so a
    tool moved onto the direct path stayed callable from a sandbox already
    holding one until some later sync happened to run.
    """

    @staticmethod
    def _db(row: dict | None):
        statements: list[tuple[str, tuple, int]] = []
        depth = [0]

        class _C:
            rowcount = 1

            async def execute(self, sql, params=None):
                statements.append((sql, params, depth[0]))

            async def fetchone(self):
                return row

        @asynccontextmanager
        async def _cursor_cm(**kwargs):
            yield _C()

        @asynccontextmanager
        async def _transaction():
            depth[0] += 1
            try:
                yield
            finally:
                depth[0] -= 1

        class _Conn:
            cursor = staticmethod(_cursor_cm)
            transaction = staticmethod(_transaction)

        @asynccontextmanager
        async def _fake_db(conn=None):
            yield _Conn()

        return _fake_db, statements

    async def _run(self, row: dict | None):
        fake, statements = self._db(row)
        with patch("src.server.database.egress_grants.get_db_connection", new=fake):
            count = await apply_binding_to_active_header_grants(OWNER, HEADER_SERVER)
        return count, statements

    @staticmethod
    def _row(**over):
        row = {
            "url": "https://mcp.example.com/own",
            "transport": "http",
            "tool_binding": {"desk_quote": "direct"},
            "binding_preset": None,
            "order_approval": None,
        }
        row.update(over)
        return row

    @pytest.mark.asyncio
    async def test_it_writes_the_direct_set_the_row_now_records(self):
        count, statements = await self._run(self._row())
        update = next(s for s in statements if s[0].lstrip().startswith("UPDATE"))
        _, _, _, direct_only, user_id, kind, name = update[1]
        assert count == 1
        assert json.loads(direct_only) == ["desk_quote"]
        # Keyed the way a header grant is: the owner, the kind and the row's
        # name, never a connection.
        assert (user_id, kind, name) == (OWNER, GRANT_KIND_HEADER_MCP, HEADER_SERVER)
        assert "status = 'active'" in update[0]

    @pytest.mark.asyncio
    async def test_a_tool_moved_off_the_direct_path_stops_being_excluded(self):
        """Idempotent in both directions, or the sandbox stays shut out."""
        _, statements = await self._run(self._row(tool_binding={"desk_quote": "ptc"}))
        update = next(s for s in statements if s[0].lstrip().startswith("UPDATE"))
        assert update[1][3] is None

    @pytest.mark.asyncio
    async def test_it_takes_the_owners_lock_and_holds_it_over_the_write(self):
        _, statements = await self._run(self._row())
        locks = [s for s in statements if "pg_advisory_xact_lock" in s[0]]
        assert [s[1][0] for s in locks] == [advisory_key("EGU", OWNER)]
        update = next(s for s in statements if s[0].lstrip().startswith("UPDATE"))
        assert all(s[2] > 0 for s in locks)
        assert statements.index(update) > statements.index(locks[-1])

    @pytest.mark.asyncio
    async def test_a_row_that_is_gone_writes_nothing(self):
        count, statements = await self._run(None)
        assert count == 0
        assert not any(s[0].lstrip().startswith("UPDATE") for s in statements)
