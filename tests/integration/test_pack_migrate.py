"""A pack's own migration chain against real PostgreSQL.

The fixture pack ``notebook`` (``tests/unit/migrations/pack_fixture.py``)
sits in a temp pack root: its first revision creates a table with a foreign
key to ``users(user_id)``, its second adds a column. The runner brings the
base chain to head and the pack's to its own, recorded in
``alembic_version_notebook``; the documented rollbacks take the column and
then the table away; a pack revision requiring a base revision past the base
chain's head is refused before anything of it is written. The server's boot
check reads the states the runner leaves, and a run waiting for the lock finds
the session holding it. A pack's lineage hook is asked on the real database:
a refusal moves no chain, and a hook that writes, commits or rolls back to
write, or waits on a lock is stopped and reported, as a downgrade's hook that
rolls back to write is. A move holding the runner's lock upgrades under it,
while another session waits.

Runs against the database ``TEST_DB_*`` names, and leaves it as it found it
but for the base chain, which it brings to head.
"""

from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager

import psycopg
import pytest

from src.packs import migrate
from src.packs.migrate import (
    LOCK_KEY,
    MigrateError,
    Postgres,
    lock_holders,
    pack_chain,
    pack_lineage,
)
from src.server.services import pack_migrations
from src.server.services.pack_migrations import PackMigrationsBehind, check_pack_migrations
from tests.unit.migrations import pack_fixture

pytestmark = pytest.mark.integration


def _uri() -> str:
    host = os.getenv("TEST_DB_HOST", "localhost")
    port = os.getenv("TEST_DB_PORT", "5432")
    name = os.getenv("TEST_DB_NAME", "langalpha_test")
    user = os.getenv("TEST_DB_USER", "postgres")
    password = os.getenv("TEST_DB_PASSWORD", "postgres")
    sslmode = os.getenv("TEST_DB_SSLMODE", "prefer")
    return f"postgresql://{user}:{password}@{host}:{port}/{name}?sslmode={sslmode}"


def _columns(conn, table: str) -> set[str]:
    rows = conn.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_name = %s", (table,)
    ).fetchall()
    return {row[0] for row in rows}


def _references(conn, table: str) -> set[str]:
    rows = conn.execute(
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
        " WHERE conrelid = to_regclass(%s) AND contype = 'f'",
        (table,),
    ).fetchall()
    return {row[0] for row in rows}


def _regclass(conn, name: str):
    return conn.execute("SELECT to_regclass(%s)", (name,)).fetchone()[0]


def test_a_packs_chain_goes_up_and_back_down(tmp_path):
    uri = _uri()
    chain = pack_chain(pack_fixture.NAME, pack_fixture.write_pack(tmp_path / "root"))
    db = Postgres(uri.replace("postgresql://", "postgresql+psycopg://", 1))
    try:
        migrate.upgrade(db, (chain,))
        with psycopg.connect(uri, autocommit=True) as conn:
            assert "pinned" in _columns(conn, "notebook_entries")
            assert _references(conn, "notebook_entries") == {
                "FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE"
            }
        assert db.applied(chain) == ("0002",)
        assert migrate.current(db, (chain,))[-1] == "notebook 0002 0002"
        assert migrate.unknown(db, (chain,)) == []

        migrate.downgrade(db, chain, "0001", (chain,))
        with psycopg.connect(uri, autocommit=True) as conn:
            assert "pinned" not in _columns(conn, "notebook_entries")
        migrate.downgrade(db, chain, "base", (chain,))
        with psycopg.connect(uri, autocommit=True) as conn:
            assert _regclass(conn, "notebook_entries") is None
        assert db.applied(chain) == ()

        past = pack_chain(
            "pastpack",
            pack_fixture.write_pack(tmp_path / "past", name="pastpack", requires_base="999"),
        )
        with pytest.raises(MigrateError, match="requires base revision 999"):
            migrate.upgrade(db, (past,), base=False)
        with psycopg.connect(uri, autocommit=True) as conn:
            assert _regclass(conn, "alembic_version_pastpack") is None
    finally:
        with psycopg.connect(uri, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS notebook_entries")
            conn.execute("DROP TABLE IF EXISTS alembic_version_notebook")
            conn.execute("DROP TABLE IF EXISTS alembic_version_pastpack")


class _OnePool:
    """What the boot check asks of the server's pool, over one connection
    per ask."""

    def __init__(self, uri: str) -> None:
        self.uri = uri

    @asynccontextmanager
    async def connection(self):
        conn = await psycopg.AsyncConnection.connect(self.uri, autocommit=True)
        try:
            yield conn
        finally:
            await conn.close()


def _check(uri: str, chain) -> list[str]:
    """Runs the boot check and returns what it warned. Read on the check's
    own logger: the chains' Alembic logging setup replaces the root's
    handlers and disables every logger it does not name."""
    logger = logging.getLogger(pack_migrations.__name__)
    warned: list[str] = []
    handler = logging.Handler(logging.WARNING)
    handler.emit = lambda record: warned.append(record.getMessage())
    level, disabled = logger.level, logger.disabled
    logger.setLevel(logging.WARNING)
    logger.disabled = False
    logger.addHandler(handler)
    try:
        asyncio.run(check_pack_migrations(_OnePool(uri), (chain,)))
    finally:
        logger.removeHandler(handler)
        logger.setLevel(level)
        logger.disabled = disabled
    return warned


def test_the_boot_check_reads_where_a_real_chain_stands(tmp_path, monkeypatch):
    """The check's two reads against Postgres, at the states the runner
    leaves: recorded at head starts quietly, behind refuses, and tables with
    no record warn only where every revision adopts."""
    uri = _uri()
    monkeypatch.setattr("src.packs.pack_tables", lambda: {pack_fixture.NAME: pack_fixture.TABLES})
    chain = pack_chain(pack_fixture.NAME, pack_fixture.write_pack(tmp_path / "root"))
    adopting = pack_chain(
        pack_fixture.NAME,
        pack_fixture.write_pack(
            tmp_path / "adopting",
            revisions=tuple(
                text.replace("\nrequires_base", "\nadopts_existing = True\nrequires_base")
                for text in (pack_fixture.FIRST, pack_fixture.SECOND)
            ),
        ),
    )
    assert adopting.files().adopts == {"0001": True, "0002": True}
    db = Postgres(uri.replace("postgresql://", "postgresql+psycopg://", 1))
    try:
        migrate.upgrade(db, (chain,))
        assert db.applied(chain) == ("0002",)
        assert _check(uri, chain) == []

        migrate.downgrade(db, chain, "0001", (chain,))
        with pytest.raises(PackMigrationsBehind, match="at 0001 with its head at 0002"):
            _check(uri, chain)

        migrate.upgrade(db, (chain,), base=False)
        with psycopg.connect(uri, autocommit=True) as conn:
            conn.execute("DROP TABLE alembic_version_notebook")
            assert _regclass(conn, "notebook_entries") is not None
        with pytest.raises(PackMigrationsBehind, match="at no revision"):
            _check(uri, chain)
        warned = _check(uri, adopting)
        assert len(warned) == 1
        assert warned[0].startswith(
            "the pack 'notebook' has its tables and no revision in alembic_version_notebook"
        )
    finally:
        with psycopg.connect(uri, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS notebook_entries")
            conn.execute("DROP TABLE IF EXISTS alembic_version_notebook")


def test_a_waiting_run_names_the_session_holding_the_lock():
    """The holder read decodes the advisory lock's bigint key as Postgres
    shows it in ``pg_locks``, so it finds the session that took it."""
    uri = _uri()
    db = Postgres(uri.replace("postgresql://", "postgresql+psycopg://", 1))
    with psycopg.connect(uri, autocommit=True, application_name="pack-migrate-holder") as holder:
        holder.execute("SELECT pg_advisory_lock(hashtextextended(%s, 0))", (LOCK_KEY,))
        try:
            with db._engine.connect() as conn:
                assert lock_holders(conn) == [(holder.info.backend_pid, "pack-migrate-holder")]
        finally:
            holder.execute("SELECT pg_advisory_unlock(hashtextextended(%s, 0))", (LOCK_KEY,))
    with db._engine.connect() as conn:
        assert lock_holders(conn) == []


def _lineage(root, name: str, body: str):
    folder = root / name
    (folder / "migrations").mkdir(parents=True)
    (folder / "pack.py").write_text("raise RuntimeError('the pack was imported')\n")
    (folder / "migrations" / "lineage.py").write_text(
        "from sqlalchemy import text\n\n\ndef upgrade_refusal(bind):\n" + body
    )
    return pack_lineage(name, folder)


def test_a_lineage_hook_is_asked_read_only_before_any_chain_moves(tmp_path, monkeypatch):
    uri = _uri()
    monkeypatch.setattr(migrate, "LINEAGE_LOCK_TIMEOUT", "1s")
    chain = pack_chain(pack_fixture.NAME, pack_fixture.write_pack(tmp_path / "root"))
    db = Postgres(uri.replace("postgresql://", "postgresql+psycopg://", 1))
    hooks = tmp_path / "hooks"
    refusing = _lineage(
        hooks, "vline",
        '    marker = bind.execute(text("SELECT to_regclass(\'lineage_marker\')")).scalar()\n'
        '    return None if marker is None else "the vline line built this database"\n',
    )
    writes = _lineage(hooks, "wline", '    bind.execute(text("CREATE TABLE lineage_written (id int)"))\n')
    commits = _lineage(
        hooks, "cline",
        '    bind.commit()\n'
        '    bind.execute(text("CREATE TABLE lineage_written (id int)"))\n'
        '    bind.commit()\n',
    )
    rolls_back = _lineage(
        hooks, "bline",
        '    bind.rollback()\n'
        '    bind.execute(text("CREATE TABLE lineage_written (id int)"))\n'
        '    bind.commit()\n',
    )
    waits = _lineage(hooks, "lline", '    bind.execute(text("SELECT count(*) FROM lineage_marker")).scalar()\n')
    with psycopg.connect(uri, autocommit=True) as conn:
        conn.execute("CREATE TABLE lineage_marker (line text)")
        before = conn.execute("SELECT to_regclass('alembic_version') IS NOT NULL").fetchone()[0]
        base_at = conn.execute("SELECT version_num FROM alembic_version").fetchall() if before else None
    try:
        with pytest.raises(MigrateError, match="the pack 'vline' refuses: the vline line built"):
            migrate.upgrade(db, (chain,), lineages=(refusing,))
        for hook, why in (
            (writes, "cannot execute CREATE TABLE in a read-only transaction"),
            (commits, "cannot execute CREATE TABLE in a read-only transaction"),
            (rolls_back, "cannot execute CREATE TABLE in a read-only transaction"),
        ):
            with pytest.raises(MigrateError, match=f"the pack '{hook.name}' could not be asked.*{why}"):
                migrate.upgrade(db, (chain,), lineages=(hook,))
        with psycopg.connect(uri) as holder:
            holder.execute("LOCK TABLE lineage_marker IN ACCESS EXCLUSIVE MODE")
            with pytest.raises(MigrateError, match="the pack 'lline' could not be asked.*lock timeout"):
                migrate.upgrade(db, (chain,), lineages=(waits,))
            holder.rollback()
        with psycopg.connect(uri, autocommit=True) as conn:
            assert _regclass(conn, "alembic_version_notebook") is None
            assert _regclass(conn, "notebook_entries") is None
            assert _regclass(conn, "lineage_written") is None
            after = conn.execute("SELECT version_num FROM alembic_version").fetchall() if before else None
            assert after == base_at
    finally:
        with psycopg.connect(uri, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS lineage_marker")
            conn.execute("DROP TABLE IF EXISTS lineage_written")


_ROLLS_BACK_TO_WRITE = '''

def downgrade_refusal(bind):
    from sqlalchemy import text

    bind.rollback()
    bind.execute(text("CREATE TABLE lineage_written (id int)"))
    bind.commit()
    return None
'''


def test_a_downgrade_hook_that_rolls_back_to_write_is_stopped(tmp_path):
    uri = _uri()
    first = pack_fixture.FIRST.replace("\n\ndef upgrade()", _ROLLS_BACK_TO_WRITE + "\n\ndef upgrade()")
    chain = pack_chain(
        pack_fixture.NAME, pack_fixture.write_pack(tmp_path / "root", revisions=(first,))
    )
    db = Postgres(uri.replace("postgresql://", "postgresql+psycopg://", 1))
    try:
        migrate.upgrade(db, (chain,), lineages=())
        with pytest.raises(
            MigrateError,
            match="revision 0001 could not be asked.*cannot execute CREATE TABLE in a read-only",
        ):
            migrate.downgrade(db, chain, "base", (chain,))
        with psycopg.connect(uri, autocommit=True) as conn:
            assert _regclass(conn, "lineage_written") is None
            assert _regclass(conn, "notebook_entries") is not None
        assert db.applied(chain) == ("0001",)
    finally:
        with psycopg.connect(uri, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS lineage_written")
            conn.execute("DROP TABLE IF EXISTS notebook_entries")
            conn.execute("DROP TABLE IF EXISTS alembic_version_notebook")


def test_a_move_upgrades_under_the_lock_it_holds_while_another_session_waits(tmp_path):
    uri = _uri()
    url = uri.replace("postgresql://", "postgresql+psycopg://", 1)
    chain = pack_chain(pack_fixture.NAME, pack_fixture.write_pack(tmp_path / "root"))
    take = "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))"
    try:
        with psycopg.connect(uri, autocommit=True) as other:
            with migrate.migration_lock(url):
                migrate.upgrade(Postgres(url), (chain,), lineages=())
                assert other.execute(take, (LOCK_KEY,)).fetchone()[0] is False
            assert other.execute(take, (LOCK_KEY,)).fetchone()[0] is True
            other.execute("SELECT pg_advisory_unlock(hashtextextended(%s, 0))", (LOCK_KEY,))
        assert Postgres(url).applied(chain) == ("0002",)
    finally:
        with psycopg.connect(uri, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS notebook_entries")
            conn.execute("DROP TABLE IF EXISTS alembic_version_notebook")
