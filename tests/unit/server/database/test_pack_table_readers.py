"""The base readers that a running pack's tables join: the MCP catalog, every
wakeup read, and the fold of a former Home. Each asks the running packs, on
its own cursor, so a deployment that does not run finance names none of its
tables, which it may not have."""

from __future__ import annotations

import re
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import pytest

from src.packs import Pack, PackError, ServerPart
from src.server.database import home_fold, mcp_servers
from src.server.database.wakeups import cancel, contract, read

#: Every table only finance creates.
FINANCE_TABLES = re.compile(
    r"\b(trading_permissions|trading_plans|trading_permission_events|order_attempts|chart_annotations"
    r"|watchlists|watchlist_items|user_portfolios|market_insights|market_watch_targets)\b"
)

T0 = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
WAKEUP_ID = "11111111-1111-1111-1111-111111111111"
THREAD_ID = "22222222-2222-2222-2222-222222222222"
ATTEMPT = {"attempt_id": "33333333-3333-3333-3333-333333333333", "status": "submitted"}


class _Cursor:
    def __init__(self, db):
        self.db = db
        self.rows: list = []
        self.rowcount = 0

    async def execute(self, sql, params=None):
        self.db.statements.append((sql, self))
        self.rows = self.db.answer(sql)
        self.rowcount = len(self.rows) or 1

    async def fetchone(self):
        return self.rows[0] if self.rows else None

    async def fetchall(self):
        return list(self.rows)


class _Db:
    """One connection: what each statement was, on which cursor, inside
    which transaction."""

    def __init__(self, answer):
        self.answer = answer
        self.statements: list = []

    @asynccontextmanager
    async def cursor(self, **_):
        yield _Cursor(self)

    @asynccontextmanager
    async def transaction(self):
        self.statements.append(("BEGIN", None))
        yield
        self.statements.append(("COMMIT", None))

    def sql(self) -> list[str]:
        return [sql for sql, _ in self.statements]

    def naming_finance(self) -> list[str]:
        return [sql for sql in self.sql() if FINANCE_TABLES.search(sql)]


@pytest.fixture
def db(monkeypatch):
    """``db(answer)`` routes every base reader here; ``answer`` gives a
    statement's rows."""

    def _db(answer) -> _Db:
        made = _Db(answer)

        @asynccontextmanager
        async def _connection(conn=None):
            yield made

        for module in (mcp_servers, read, cancel, home_fold):
            monkeypatch.setattr(module, "get_db_connection", _connection)
        return made

    return _db


# ---------------------------------------------------------------------------
# The MCP catalog
# ---------------------------------------------------------------------------


def _catalog_answer(sql):
    if "FROM user_mcp_servers s" in sql:
        return [
            {
                "user_mcp_server_id": uuid.UUID(int=1), "user_id": "u1", "name": "alpaca",
                "transport": "http", "command": None, "args": [], "url": "https://x",
                "env": {}, "headers": {}, "description": "", "instruction": "",
                "tool_exposure_mode": "summary", "discovery_uses_secrets": False,
                "enabled": True, "enabled_in_new_workspaces": True, "tool_binding": {},
                "binding_preset": None, "order_approval": {"live": True},
                "probe_kicked_at": None, "created_at": T0, "updated_at": T0,
                "plugin_id": None, "plugin_server_key": None, "plugin_name": None,
                "plugin_enabled": None,
            }
        ]
    if "FROM trading_permissions" in sql:
        return [{"level": "autonomous", "paper_level": None, "agreement_version": 2, "rationale_rule": "required", "paper_rationale_rule": None}]
    if "RETURNING user_mcp_server_id" in sql:
        return [{"user_mcp_server_id": uuid.UUID(int=1)}]
    return []


@pytest.mark.asyncio
async def test_a_catalog_row_carries_the_owners_trading_permission_where_finance_runs(
    db, deploy
):
    """Read once for the user's rows, on the catalog read's own cursor, and
    placed where the joined columns stood, so a reader sees the same row."""
    deploy("finance")
    conn = db(_catalog_answer)

    (row,) = await mcp_servers.list_catalog_servers("u1")

    catalog, permission = conn.statements
    assert "FROM trading_permissions" in permission[0] and catalog[1] is permission[1]
    keys = list(row)
    assert keys[keys.index("order_approval") + 1 : keys.index("probe_kicked_at")] == [
        "trading_level",
        "trading_agreement_version",
        "trading_paper_level",
        "trading_rationale_rule",
        "trading_paper_rationale_rule",
    ]
    assert (row["trading_level"], row["trading_agreement_version"]) == ("autonomous", 2)


@pytest.mark.asyncio
async def test_a_catalog_read_names_no_finance_table_where_finance_does_not_run(db, deploy):
    deploy()
    conn = db(_catalog_answer)

    (row,) = await mcp_servers.list_catalog_servers("u1")
    assert await mcp_servers.get_catalog_server("u1", "alpaca", for_update=True)
    assert await mcp_servers.set_catalog_server_enabled("u1", "alpaca", True)

    assert conn.naming_finance() == []
    assert "trading_level" not in row


@pytest.mark.asyncio
async def test_a_pack_adding_a_field_the_catalog_row_has_is_refused(db, deploy):
    async def _fields(cur, user_id):
        return {"name": "shadowed"}

    deploy("probe", on_disk=[Pack(name="probe", server=ServerPart(mcp_row_fields=_fields))])
    db(_catalog_answer)

    with pytest.raises(PackError, match="'probe' adds the MCP catalog field 'name'"):
        await mcp_servers.list_catalog_servers("u1")


# ---------------------------------------------------------------------------
# Wakeups
# ---------------------------------------------------------------------------


def _wakeup_answer(sql):
    if "SELECT o.hook_outbox_id" in sql:
        return []
    row = {name: None for name in contract._COLUMN_NAMES}
    row.update(
        wakeup_id=WAKEUP_ID, short_id="ab12", conversation_thread_id=THREAD_ID,
        kind="order", status="armed", last_fired_seq=0, delivered_seq=0,
        attempt_id=ATTEMPT["attempt_id"], created_at=T0, updated_at=T0,
    )
    if "UPDATE wakeups" in sql:
        return [{**row, "status": "cancelled", "cancelled_by": "user"}]
    if "wakeups w" not in sql:
        return []
    if "AS attempt" in sql:
        row["attempt"] = ATTEMPT
    if "AS now" in sql:
        row["now"] = T0
    return [row]


async def _every_read() -> list:
    return [
        await read.get_wakeup(WAKEUP_ID),
        await read.get_thread_wakeup(THREAD_ID, "ab12"),
        *(await read.list_pending(THREAD_ID)),
        *(await cancel.user_cancels(THREAD_ID)),
        *(o.row for o in await cancel.cancel_wakeups(THREAD_ID, None, by="user")),
    ]


@pytest.mark.asyncio
async def test_an_order_wakeup_carries_its_attempt_where_finance_runs(db, deploy):
    """A cancel's row is the UPDATE's, which cannot join: it keeps what the
    read added."""
    deploy("finance")
    db(_wakeup_answer)

    rows = await _every_read()

    assert [row["attempt"] for row in rows] == [ATTEMPT] * 5
    assert rows[-1]["status"] == "cancelled"


@pytest.mark.asyncio
async def test_a_wakeup_read_names_no_finance_table_where_finance_does_not_run(db, deploy):
    """An order row left from a run of finance lists without its attempt."""
    deploy()
    conn = db(_wakeup_answer)

    rows = await _every_read()
    await read.list_thread_wakeups(THREAD_ID, ended_since=T0)

    assert conn.naming_finance() == []
    assert ["attempt" in row for row in rows] == [False] * 5


# ---------------------------------------------------------------------------
# Folding a former Home
# ---------------------------------------------------------------------------


def _fold_answer(sql):
    if "AS found" in sql:
        return [{"found": True}]
    if "FROM workspaces" in sql and "FOR UPDATE" in sql:
        return [{"workspace_id": "former"}]
    if "AS busy" in sql:
        return [{"busy": False}]
    if "AS taken" in sql:
        return [{"chart_id": "c", "annotation_id": "a", "taken": ["a"]}]
    return []


@pytest.mark.asyncio
async def test_finance_folds_its_chart_layers_in_the_folds_transaction(db, deploy):
    """On the fold's cursor: the colliding layer renamed before the records
    merge, which moves the comments whose marks the rename points, and the
    layers moved after the server's own rows."""
    deploy("finance")
    conn = db(_fold_answer)

    assert await home_fold.fold_former_homes("u1", "home") == ["former"]

    sql = conn.sql()
    first = lambda text: next(i for i, s in enumerate(sql) if s and text in s)  # noqa: E731
    assert first("SET annotation_id") < first("SET anchor = jsonb_set") < first("FOR UPDATE OF o, h")
    assert first("UPDATE share_links SET workspace_id") < first("UPDATE chart_annotations a")
    assert first("UPDATE chart_annotations a") < first("SET status = 'deleted'")
    inside = conn.statements[sql.index("BEGIN") + 1 : sql.index("COMMIT")]
    assert len({id(cur) for _, cur in inside}) == 1
    assert sql.index("COMMIT") == len(sql) - 1


@pytest.mark.asyncio
async def test_a_fold_names_no_finance_table_where_finance_does_not_run(db, deploy):
    deploy()
    conn = db(_fold_answer)

    assert await home_fold.fold_former_homes("u1", "home") == ["former"]

    assert conn.naming_finance() == []


def test_every_pack_on_disk_accounts_for_its_own_tables_and_none_of_the_servers(deploy):
    """The schema holds every pack's tables whether or not it runs, so the
    fold's accounting (``tests/integration/test_home_fold_db.py``) reads
    every pack on disk; the server's own lists name no finance table."""
    deploy()
    base = set(home_fold.MOVES) | set(home_fold.STAYS)
    by_pack = {
        name: set(fold.moves) | set(fold.stays) for name, fold in home_fold.pack_folds()
    }

    assert by_pack["finance"] == {"chart_annotations", "order_attempts", "trading_plans"}
    assert home_fold.running_folds() == ()
    assert not any(FINANCE_TABLES.search(table) for table in base)
    assert all(not (tables & base) for tables in by_pack.values())
