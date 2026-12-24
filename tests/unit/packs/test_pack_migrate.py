"""``python -m src.packs.migrate``, with the database faked at its one seam."""

from __future__ import annotations

from contextlib import contextmanager

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.exc import InternalError, OperationalError, ProgrammingError

import src.packs as packs
from src.config import pack_roots
from src.config.pack_roots import DEFAULT_ROOT
from src.packs import PackError, migrate
from src.packs.migrate import BASE_CHAIN, MigrateError, pack_chain
from src.server.contracts.pack_schema import BASE_CUT
from tests.unit.migrations import pack_fixture

BASE_HEAD = BASE_CHAIN.head()


def _below_the_cut() -> str:
    """The base revision just below the fixture's ``requires_base``."""
    order = BASE_CHAIN.order()
    return order[order.index(BASE_CUT) - 1]


class FakeDb:
    """Version tables in memory; an upgrade records the chain's head."""

    def __init__(self, tables=None, fail_on=None, refusing=None, lineage_refusing=None):
        self.tables = dict(tables or {})
        self.calls = []
        self.fail_on = fail_on
        #: (chain name, revision) -> the words its downgrade_refusal returns.
        self.refusing = dict(refusing or {})
        self.asked = []
        #: pack name -> the words its upgrade_refusal returns.
        self.lineage_refusing = dict(lineage_refusing or {})
        self.lineages_asked = []
        self.held = False
        self.released = 0

    def applied(self, chain):
        return self.tables.get(chain.version_table)

    def upgrade(self, chain, target):
        assert self.held, "a chain ran outside the lock"
        self.calls.append(("upgrade", chain.name, target))
        if chain.name == self.fail_on:
            raise RuntimeError(f"{chain.name} failed")
        self.tables[chain.version_table] = (chain.head(),)

    def downgrade(self, chain, target):
        assert self.held
        self.calls.append(("downgrade", chain.name, target))
        self.tables[chain.version_table] = () if target == "base" else (target,)

    def refusals(self, chain, revisions):
        assert self.held, "a downgrade was asked about outside the lock"
        self.asked.append((chain.name, tuple(revisions)))
        return [
            (rev, self.refusing[(chain.name, rev)])
            for rev in revisions
            if (chain.name, rev) in self.refusing
        ]

    def lineage_refusals(self, lineages):
        assert self.held, "a pack's lineage was asked outside the lock"
        assert not self.calls, "a pack's lineage was asked after a chain moved"
        self.lineages_asked.append(tuple(lineage.name for lineage in lineages))
        return [
            (lineage.name, self.lineage_refusing[lineage.name])
            for lineage in lineages
            if lineage.name in self.lineage_refusing
        ]

    @contextmanager
    def lock(self):
        self.held = True
        try:
            yield
        finally:
            self.held = False
            self.released += 1


@pytest.fixture
def notebook(tmp_path):
    return pack_chain(pack_fixture.NAME, pack_fixture.write_pack(tmp_path / "root"))


def _named(tmp_path, name):
    folder = pack_fixture.write_pack(tmp_path / name, name=name)
    return pack_chain(name, folder)


def test_upgrade_runs_the_base_and_then_each_pack_by_name(tmp_path):
    zeta, alpha = _named(tmp_path, "zeta"), _named(tmp_path, "alpha")
    db = FakeDb()
    migrate.upgrade(db, (zeta, alpha), lineages=())
    assert db.calls == [
        ("upgrade", "base", "head"),
        ("upgrade", "alpha", "head"),
        ("upgrade", "zeta", "head"),
    ]
    assert db.released == 1


def test_a_pack_on_disk_that_does_not_run_is_migrated(tmp_path, monkeypatch, capsys):
    pack_fixture.write_pack(tmp_path)
    monkeypatch.setattr(pack_roots, "pack_roots", lambda: (DEFAULT_ROOT, tmp_path))
    monkeypatch.setattr(packs, "get_packs", lambda: ())
    packs.load_packs.cache_clear()
    try:
        assert pack_fixture.NAME in [chain.name for chain in migrate.pack_chains()]
        db = FakeDb()
        assert migrate.main(["upgrade"], connect=lambda: db) == 0
        assert ("upgrade", pack_fixture.NAME, "head") in db.calls
    finally:
        packs.load_packs.cache_clear()


def test_a_pack_revision_needing_a_newer_base_is_refused_before_it_runs(notebook, capsys):
    older = _below_the_cut()
    db = FakeDb({"alembic_version": (older,)})
    assert migrate.main(["upgrade", "notebook"], connect=lambda: db, packs=(notebook,)) == 1
    assert db.calls == []
    assert db.released == 1
    err = capsys.readouterr().err
    assert (
        f"the pack 'notebook' revision 0001 requires the base chain at {BASE_CUT} or later, "
        f"and the database's is at {older}"
    ) in err


def test_a_requirement_past_the_base_head_is_refused(tmp_path):
    chain = pack_chain(
        pack_fixture.NAME, pack_fixture.write_pack(tmp_path, requires_base="999")
    )
    db = FakeDb()
    with pytest.raises(MigrateError, match="requires base revision 999, which this build's base"):
        migrate.upgrade(db, (chain,), lineages=())
    assert db.calls == [("upgrade", "base", "head")]


def test_a_pending_revision_with_no_requirement_is_refused(tmp_path):
    chain = pack_chain(
        pack_fixture.NAME, pack_fixture.write_pack(tmp_path, requires_base=None)
    )
    db = FakeDb()
    with pytest.raises(MigrateError, match=r"revision 0001 sets no requires_base.*requires_base = "):
        migrate.upgrade(db, (chain,), lineages=())
    assert db.calls == [("upgrade", "base", "head")]


def test_only_pending_revisions_are_held_to_their_requirement(notebook):
    db = FakeDb({"alembic_version": ("156",), "alembic_version_notebook": ("0002",)})
    migrate.upgrade(db, (notebook,), base=False, lineages=())
    assert db.calls == [("upgrade", "notebook", "head")]


def test_the_lock_is_released_when_a_chain_fails(notebook):
    db = FakeDb(fail_on="notebook")
    with pytest.raises(RuntimeError, match="notebook failed"):
        migrate.upgrade(db, (notebook,), lineages=())
    assert db.released == 1 and not db.held


def test_unknown_exits_3_and_prints_each_revision_this_build_does_not_know(notebook, capsys):
    db = FakeDb({"alembic_version": ("999",), "alembic_version_notebook": ("0009",)})
    assert migrate.main(["unknown"], connect=lambda: db, packs=(notebook,)) == 3
    assert capsys.readouterr().out.splitlines() == ["base 999", "notebook 0009"]


def test_unknown_exits_0_with_no_version_table_at_all(notebook, capsys):
    db = FakeDb()
    assert migrate.main(["unknown"], connect=lambda: db, packs=(notebook,)) == 0
    assert capsys.readouterr().out == ""
    assert db.tables == {}


def test_a_database_out_of_reach_exits_1(notebook, capsys):
    class Unreachable(FakeDb):
        def applied(self, chain):
            raise OperationalError("SELECT 1", {}, Exception("connection refused"))

    for command in (["unknown"], ["current"], ["upgrade"]):
        assert migrate.main(command, connect=Unreachable, packs=(notebook,)) == 1
    assert "connection refused" in capsys.readouterr().err


def test_current_prints_each_chain(notebook, capsys):
    db = FakeDb({"alembic_version": (BASE_HEAD,), "alembic_version_notebook": ("0001",)})
    assert migrate.main(["current"], connect=lambda: db, packs=(notebook,)) == 0
    assert capsys.readouterr().out.splitlines() == [
        f"base {BASE_HEAD} {BASE_HEAD}",
        "notebook 0001 0002",
    ]


def test_a_base_downgrade_below_an_applied_requirement_is_refused(notebook, capsys):
    older = _below_the_cut()
    db = FakeDb({"alembic_version": (BASE_HEAD,), "alembic_version_notebook": ("0002",)})
    assert migrate.main(["downgrade", "base", older], connect=lambda: db, packs=(notebook,)) == 1
    assert db.calls == [] and db.released == 1
    assert (
        f"the pack 'notebook' revision 0001 is applied and requires the base chain at {BASE_CUT}"
        in capsys.readouterr().err
    )


def test_a_base_downgrade_goes_once_the_pack_is_down(notebook):
    older = _below_the_cut()
    db = FakeDb({"alembic_version": (BASE_HEAD,), "alembic_version_notebook": ("0002",)})
    assert migrate.main(["downgrade", "notebook", "base"], connect=lambda: db, packs=(notebook,)) == 0
    assert migrate.main(["downgrade", "base", older], connect=lambda: db, packs=(notebook,)) == 0
    assert db.calls == [("downgrade", "notebook", "base"), ("downgrade", "base", older)]


def test_a_downgrade_names_a_revision_of_its_chain(notebook, capsys):
    db = FakeDb()
    assert migrate.main(["downgrade", "notebook", "-1"], connect=lambda: db, packs=(notebook,)) == 1
    assert migrate.main(["downgrade", "nopack", "base"], connect=lambda: db, packs=(notebook,)) == 1
    assert db.calls == []


def _base_below(revision: str, steps: int) -> str:
    order = BASE_CHAIN.order()
    return order[order.index(revision) - steps]


def test_a_downgrade_a_revision_in_range_refuses_is_refused_before_any_step(capsys):
    """A revision above the refusing one may commit its downgrade as it goes
    (an autocommit block), and the refusal would then leave the database
    recorded where it was with that revision's schema undone."""
    target = _base_below(BASE_HEAD, 3)
    refusing = _base_below(BASE_HEAD, 2)
    db = FakeDb(
        {"alembic_version": (BASE_HEAD,)},
        refusing={("base", refusing): "rows a pack wrote"},
    )
    assert migrate.main(["downgrade", "base", target], connect=lambda: db, packs=()) == 1
    assert db.calls == [] and db.released == 1
    assert db.tables["alembic_version"] == (BASE_HEAD,)
    # Every revision the downgrade takes down is asked, in the order it would run.
    assert db.asked == [
        ("base", (BASE_HEAD, _base_below(BASE_HEAD, 1), refusing)),
    ]
    err = capsys.readouterr().err
    assert f"the 'base' chain cannot go down to {target}, and nothing was changed:" in err
    assert f"\n  {refusing} refuses: rows a pack wrote" in err


def test_every_refusing_revision_in_range_is_named_at_once(capsys):
    top, lower = BASE_HEAD, _base_below(BASE_HEAD, 2)
    db = FakeDb(
        {"alembic_version": (BASE_HEAD,)},
        refusing={("base", top): "first", ("base", lower): "second"},
    )
    target = _base_below(BASE_HEAD, 4)
    assert migrate.main(["downgrade", "base", target], connect=lambda: db, packs=()) == 1
    err = capsys.readouterr().err
    assert err.index(f"{top} refuses: first") < err.index(f"{lower} refuses: second")


def test_a_refusal_below_the_target_does_not_stop_the_downgrade():
    target = _base_below(BASE_HEAD, 2)
    db = FakeDb({"alembic_version": (BASE_HEAD,)}, refusing={("base", target): "not reached"})
    migrate.downgrade(db, BASE_CHAIN, target, ())
    assert db.calls == [("downgrade", "base", target)]
    assert db.asked == [("base", (BASE_HEAD, _base_below(BASE_HEAD, 1)))]


def test_a_pack_chain_downgrade_asks_its_own_revisions(notebook, capsys):
    db = FakeDb(
        {"alembic_version": (BASE_HEAD,), "alembic_version_notebook": ("0002",)},
        refusing={("notebook", "0001"): "entries are kept"},
    )
    assert migrate.main(["downgrade", "notebook", "base"], connect=lambda: db, packs=(notebook,)) == 1
    assert db.asked == [("notebook", ("0002", "0001"))]
    assert db.calls == []
    assert "0001 refuses: entries are kept" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("applied", "target", "asked"),
    [
        (None, "base", ()),
        ((), "base", ()),
        (("0001",), "0001", ()),
        (("0001",), "0002", ()),
        (("0009",), "base", ()),
        (("0002",), "base", ("0002", "0001")),
    ],
)
def test_what_a_downgrade_takes_down(notebook, applied, target, asked):
    tables = {} if applied is None else {"alembic_version_notebook": applied}
    assert tuple(migrate._going_down(FakeDb(tables), notebook, target)) == asked


class _ReadConn:
    """A connection that answers 158's count and records what is sent."""

    def __init__(self, outside, fails=None):
        self.outside = outside
        self.fails = fails
        self.sent = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.sent.append("close")

    def execute(self, statement, params=None):
        text = " ".join(str(statement).split())
        self.sent.append(text)
        if self.fails is not None and text.startswith("SELECT"):
            raise self.fails(text, {}, Exception("relation \"wakeups\" does not exist"))
        return self

    def one(self):
        return self.outside

    def scalar(self):
        return self.outside

    def rollback(self):
        self.sent.append("rollback")

    def commit(self):
        self.sent.append("commit")


def test_the_database_asks_each_revision_read_only_and_changes_nothing(monkeypatch):
    conn = _ReadConn((0, 2, 0))
    db = migrate.Postgres("postgresql+psycopg://u:p@localhost/d")
    monkeypatch.setattr(db, "_engine", type("E", (), {"connect": lambda _self: conn})())

    refused = db.refusals(BASE_CHAIN, ["160", "159", "158"])

    [(revision, words)] = refused
    assert revision == "158"
    assert "2 automations row(s) whose trigger_type is not one of" in words
    # The session's read-only default is committed before a hook has the
    # connection, so a hook's own rollback cannot undo it.
    assert conn.sent[:3] == [
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
        "commit",
        "SET TRANSACTION READ ONLY",
    ]
    assert conn.sent[3].startswith("SELECT (SELECT count(*) FROM wakeups")
    assert conn.sent[4:] == ["rollback", "close"]
    # Nothing but the counts was sent: no lock, no write.
    assert len(conn.sent) == 6


def test_revision_writes_the_next_file_with_its_rollback_note(tmp_path, monkeypatch, capsys):
    folder = pack_fixture.write_pack(tmp_path)
    monkeypatch.setattr(pack_roots, "pack_roots", lambda: (DEFAULT_ROOT, tmp_path))
    assert migrate.main(["revision", "notebook", "-m", "entries keep a title"]) == 0
    written = folder / "migrations/versions/0003_entries_keep_a_title.py"
    assert capsys.readouterr().out.splitlines()[-1] == str(written)
    text = written.read_text()
    assert "Rollback: ``python -m src.packs.migrate downgrade notebook 0002``" in text
    assert 'revision = "0003"' in text and 'down_revision = "0002"' in text
    assert f'requires_base = "{BASE_HEAD}"' in text
    assert pack_chain("notebook", folder).head() == "0003"


@pytest.mark.parametrize("host", ["[::1]", "db.example.com", "127.0.0.1"])
def test_every_connection_reads_the_host_as_the_url_carries_it(monkeypatch, host):
    for name, value in {
        "DB_HOST": host, "DB_PORT": "5433", "DB_NAME": "n", "DB_USER": "u@x", "DB_PASSWORD": "p%w",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("DB_SSLMODE", raising=False)
    monkeypatch.delenv("DB_SSLROOTCERT", raising=False)
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    url = migrate.database_url()
    _, params = create_engine(url).dialect.create_connect_args(make_url(url))
    assert params["host"] == host.strip("[]")
    assert (params["port"], params["dbname"], params["user"], params["password"]) == (
        5433, "n", "u@x", "p%w",
    )
    assert params["sslmode"] == "prefer"
    named = migrate.Postgres(url).url
    _, named_params = create_engine(named).dialect.create_connect_args(make_url(named))
    params.pop("context"), named_params.pop("context")
    assert named_params == {**params, "application_name": "langalpha-migrate"}
    # A URL that names its own application keeps it.
    assert migrate.Postgres(f"{url}&application_name=mine").url == f"{url}&application_name=mine"


def test_a_pack_chain_records_itself_apart_from_the_base(notebook):
    config = notebook.config("postgresql+psycopg://u:p%25@h/d")
    assert config.get_main_option("version_table") == "alembic_version_notebook"
    assert config.get_main_option("sqlalchemy.url") == "postgresql+psycopg://u:p%25@h/d"
    assert BASE_CHAIN.config().get_main_option("version_table") is None


# --- the pack's tables and its chain come together ------------------------------------


def _load(tmp_path, monkeypatch, name, pack_py, *, chain):
    """Loads the pack ``name``, a name of its own per test, since a pack's
    module stays imported; ``chain`` None writes no ``migrations/versions``,
    False an empty one, True one with a revision."""
    folder = tmp_path / name
    folder.mkdir()
    (folder / "__init__.py").write_text("")
    (folder / "pack.py").write_text(pack_py.replace("NAME", name))
    if chain is not None:
        (folder / "migrations" / "versions").mkdir(parents=True)
    if chain:
        (folder / "migrations" / "versions" / "0001_rows.py").write_text('revision = "0001"\n')
    monkeypatch.setattr(packs, "__path__", [*packs.__path__, str(tmp_path)])
    return packs._load_pack(name, folder)


_WITH_TABLES = (
    "from src.packs import Pack, ServerPart\n"
    'PACK = Pack(name="NAME", server=ServerPart(tables=("loose_rows",)))\n'
)


def test_a_chain_with_no_tables_named_is_refused(tmp_path, monkeypatch):
    with pytest.raises(PackError, match="holds the pack's migrations, and .* names no tables"):
        _load(
            tmp_path, monkeypatch, "loose_chain", 'from src.packs import Pack\nPACK = Pack(name="NAME")\n',
            chain=True,
        )


def test_tables_with_no_chain_are_refused(tmp_path, monkeypatch):
    with pytest.raises(PackError, match="names the tables loose_rows, and the pack has no"):
        _load(tmp_path, monkeypatch, "loose_tables", _WITH_TABLES, chain=None)


def test_a_versions_folder_with_no_revision_is_no_chain(tmp_path, monkeypatch):
    with pytest.raises(PackError, match="names the tables loose_rows, and the pack has no revision in"):
        _load(tmp_path, monkeypatch, "loose_empty", _WITH_TABLES, chain=False)
    # Nor does it count as a chain to migrate.
    assert pack_chain("loose_empty", tmp_path / "loose_empty") is None
    # An empty folder beside no tables loads as a pack with no chain.
    assert _load(tmp_path, monkeypatch, "loose_none", 'from src.packs import Pack\nPACK = Pack(name="NAME")\n', chain=False).server is None


def test_a_pack_with_tables_and_its_chain_loads(tmp_path, monkeypatch):
    assert _load(tmp_path, monkeypatch, "loose_both", _WITH_TABLES, chain=True).server.tables == ("loose_rows",)


def test_two_packs_naming_one_table_clash(deploy):
    from src.packs import Pack, ServerPart

    a = Pack(name="a", server=ServerPart(tables=("rows",)))
    b = Pack(name="b", server=ServerPart(tables=("rows",)))
    with pytest.raises(PackError, match="the packs 'a' and 'b' both declare the table 'rows'"):
        deploy("a", on_disk=(a, b))


class _LockConn:
    """A lock session that answers by statement and records what is sent."""

    def __init__(self, takes, *, version=160000, unlock_fails=False, holders=((4242, "langalpha-migrate", "t0"),), session=(1, "t1")):
        self.takes = iter(takes)
        self.version = version
        self.unlock_fails = unlock_fails
        self.holders = list(holders)
        self.session = session
        self.sent = []
        self.options = {}

    def execution_options(self, **options):
        self.options.update(options)
        return self

    def execute(self, statement, params=None):
        text = " ".join(str(statement).split())
        self.sent.append(text)
        if text.startswith("SHOW server_version_num"):
            return _Result(str(self.version))
        if "pg_try_advisory_lock" in text:
            return _Result(next(self.takes))
        if "pg_advisory_unlock" in text and self.unlock_fails:
            raise OperationalError(text, {}, Exception("terminating connection"))
        if "FROM pg_locks" in text:
            return iter(self.holders)
        if "pg_backend_pid()" in text:
            return _Result(self.session)
        return _Result(None)

    def close(self):
        self.sent.append("close")


class _Result:
    def __init__(self, value):
        self.value = value

    def scalar(self):
        return self.value

    def one(self):
        return self.value


def _postgres(monkeypatch, conn):
    db = migrate.Postgres("postgresql+psycopg://u:p@localhost/d")
    monkeypatch.setattr(db, "_engine", type("E", (), {"connect": lambda _self: conn})())
    monkeypatch.setattr(migrate, "LOCK_POLL_SECONDS", 0)
    return db


def test_one_of_the_servers_own_parts_naming_tables_is_refused(monkeypatch):
    from src.packs import Pack, ServerPart
    from src.server import builtin

    monkeypatch.setattr(
        builtin, "BUILTIN", (*builtin.BUILTIN, Pack(name="server.tides", server=ServerPart(tables=("tides",))))
    )
    with pytest.raises(
        PackError, match="the part 'server.tides' names the tables tides; the server's own tables"
    ):
        builtin.check_clashes()


def test_pack_tables_answers_the_packs_alone(deploy, monkeypatch):
    from src.packs import Pack, ServerPart
    from src.server import builtin

    harbour = Pack(name="harbour", server=ServerPart(tables=("berths",)))
    quay = Pack(name="quay", server=ServerPart(tables=("bollards",)))
    deploy("harbour", on_disk=(harbour, quay))
    monkeypatch.setattr(
        builtin, "BUILTIN", (Pack(name="server.tides", server=ServerPart(tables=("tides",))),)
    )
    assert dict(packs.pack_tables()) == {"harbour": ("berths",), "quay": ("bollards",)}


def test_a_run_waiting_for_the_lock_polls_and_never_blocks_in_a_statement(monkeypatch, capsys):
    """A statement blocked on the lock holds a snapshot, which a CREATE INDEX
    CONCURRENTLY in the run holding it waits for: each run would wait on the
    other, and Postgres reports no deadlock across two connections."""
    conn = _LockConn([False, False, True])
    with _postgres(monkeypatch, conn).lock():
        pass
    assert conn.options == {"isolation_level": "AUTOCOMMIT"}
    assert not any("pg_advisory_lock(" in s for s in conn.sent)
    assert [s.split("(")[0].split(" FROM")[0] for s in conn.sent] == [
        "SHOW server_version_num",
        "SET idle_session_timeout = 0",
        "SELECT pg_try_advisory_lock",
        "SELECT l.pid, a.application_name, a.backend_start",
        "SELECT pg_try_advisory_lock",
        "SELECT pg_try_advisory_lock",
        "SELECT pid, backend_start",
        "SELECT pg_advisory_unlock",
        "close",
    ]
    assert (
        "waiting for another migration run to finish: advisory lock 'langalpha.migrate' "
        "is held by pid 4242 (langalpha-migrate)"
    ) in capsys.readouterr().err


def test_a_long_wait_names_the_holder_again_every_report_period(monkeypatch, capsys):
    clock = iter(range(0, 1000, 10))
    monkeypatch.setattr(migrate.time, "monotonic", lambda: next(clock))
    conn = _LockConn([False] * 7 + [True], holders=((7, None, "t0"),))
    with _postgres(monkeypatch, conn).lock():
        pass
    told = capsys.readouterr().err.count("is held by pid 7 (no application name)")
    # A clock ten seconds on at every read, over seven polls: the run says
    # so at the first and then once thirty seconds have passed, twice more.
    assert told == 3


def test_a_run_inside_a_lock_this_thread_holds_runs_under_it(monkeypatch):
    """A pack's command moving a database holds the lock and then upgrades:
    the inner run finds its own thread's session holding the lock, runs
    under it and leaves it held, rather than waiting on itself forever."""
    outer = _LockConn([True], session=(41, "t41"))
    inner = _LockConn([False], holders=((41, "langalpha-migrate", "t41"),))
    with _postgres(monkeypatch, outer).lock():
        with _postgres(monkeypatch, inner).lock():
            pass
        assert migrate._held_here() == {(41, "t41")}
    assert migrate._held_here() == set()
    assert not any("unlock" in s for s in inner.sent)
    assert inner.sent[-1] == "close"
    assert any("pg_advisory_unlock" in s for s in outer.sent)


def test_a_lock_held_by_a_session_of_another_thread_or_database_is_waited_for(monkeypatch, capsys):
    """The holder matches only on a session this thread opened: one with the
    same pid that started at another time, the same pid on another server
    or database, or this process's other thread, is another run."""
    outer = _LockConn([True], session=(41, "t41"))
    other = _LockConn([False, True], holders=((41, "langalpha-migrate", "another start"),))
    with _postgres(monkeypatch, outer).lock():
        with _postgres(monkeypatch, other).lock():
            pass
    assert any("pg_advisory_unlock" in s for s in other.sent)
    assert "held by pid 41 (langalpha-migrate)" in capsys.readouterr().err

    import threading

    seen = []
    with _postgres(monkeypatch, _LockConn([True], session=(41, "t41"))).lock():
        thread = threading.Thread(target=lambda: seen.append(migrate._held_here()))
        thread.start()
        thread.join()
    assert seen == [set()]


def test_a_forked_child_and_another_task_hold_nothing(monkeypatch):
    """The record of a held lock belongs to the flow of control that took
    it: a child forked inside the block inherits the record but is another
    process, and a task already running on the same event loop never had
    it, so each waits as another run would."""
    import asyncio
    from unittest.mock import patch

    seen = {}

    async def run():
        held = asyncio.Event()
        looked = asyncio.Event()

        async def bystander():
            await held.wait()
            seen["task"] = migrate._held_here()
            looked.set()

        task = asyncio.create_task(bystander())
        with _postgres(monkeypatch, _LockConn([True], session=(41, "t41"))).lock():
            assert migrate._held_here() == {(41, "t41")}
            held.set()
            await looked.wait()
            with patch.object(migrate.os, "getpid", return_value=99999):
                seen["child"] = migrate._held_here()
        await task

    asyncio.run(run())
    assert seen == {"task": set(), "child": set()}


def test_the_lock_is_let_go_and_forgotten_when_the_block_raises(monkeypatch):
    conn = _LockConn([True], session=(41, "t41"))
    with pytest.raises(RuntimeError, match="the move failed"):
        with _postgres(monkeypatch, conn).lock():
            raise RuntimeError("the move failed")
    assert migrate._held_here() == set()
    assert any("pg_advisory_unlock" in s for s in conn.sent)


def test_a_server_before_14_keeps_its_idle_session_setting(monkeypatch):
    conn = _LockConn([True], version=130011)
    with _postgres(monkeypatch, conn).lock():
        pass
    assert not any("idle_session_timeout" in s for s in conn.sent)


def test_an_unlock_failing_after_the_run_leaves_its_result_standing(monkeypatch, capsys):
    conn = _LockConn([True], unlock_fails=True)
    with _postgres(monkeypatch, conn).lock():
        pass
    assert conn.sent[-1] == "close"
    assert "the advisory lock was not released" in capsys.readouterr().err

    # A run that failed keeps its own error, not the unlock's.
    conn = _LockConn([True], unlock_fails=True)
    with pytest.raises(RuntimeError, match="the chain failed"):
        with _postgres(monkeypatch, conn).lock():
            raise RuntimeError("the chain failed")


def _moves(monkeypatch):
    """Alembic's two commands recorded, so a chain's move is seen and not made."""
    from alembic import command

    moved = []
    monkeypatch.setattr(command, "upgrade", lambda config, target: moved.append(("upgrade", target)))
    monkeypatch.setattr(command, "downgrade", lambda config, target: moved.append(("downgrade", target)))
    return moved


def test_a_chain_moves_while_the_lock_session_is_the_one_that_took_it(monkeypatch):
    moved = _moves(monkeypatch)
    db = _postgres(monkeypatch, _LockConn([True], session=(41, "t41")))
    with db.lock():
        db.upgrade(migrate.BASE_CHAIN, "head")
        db.downgrade(migrate.BASE_CHAIN, "-1")
    assert moved == [("upgrade", "head"), ("downgrade", "-1")]


@pytest.mark.parametrize("move", ["upgrade", "downgrade"])
def test_no_chain_moves_once_the_lock_session_has_ended(monkeypatch, move):
    """The chains run on connections of their own, so a run that lost its
    lock session would move one beside the run that took the lock after it."""
    moved = _moves(monkeypatch)
    conn = _LockConn([True], session=(41, "t41"))
    db = _postgres(monkeypatch, conn)
    with db.lock():
        # The connection came back as another session, which holds no lock.
        conn.session = (58, "t58")
        with pytest.raises(migrate.MigrateError, match="the session holding this run's lock ended"):
            getattr(db, move)(migrate.BASE_CHAIN, "head")
    assert moved == []
    # Nothing to release: the lock went with the session that took it.
    assert not any("pg_advisory_unlock" in s for s in conn.sent)
    assert conn.sent[-1] == "close"


def test_a_lock_session_found_ended_is_not_asked_again(monkeypatch):
    """A connection that failed takes no statement until it is closed, so
    asking it again, or unlocking on it, would raise in place of the refusal."""
    from sqlalchemy.exc import PendingRollbackError

    moved = _moves(monkeypatch)
    conn = _LockConn([True], session=(41, "t41"))
    db = _postgres(monkeypatch, conn)
    asked = iter([OperationalError("SELECT", {}, Exception("server closed the connection"))])

    def gone(statement, params=None):
        raise next(asked, PendingRollbackError("Can't reconnect until invalid transaction is rolled back"))

    with pytest.raises(migrate.MigrateError, match="server closed the connection"):
        with db.lock():
            monkeypatch.setattr(conn, "execute", gone)
            with pytest.raises(migrate.MigrateError, match="server closed the connection"):
                db.upgrade(migrate.BASE_CHAIN, "head")
            db.downgrade(migrate.BASE_CHAIN, "-1")
    assert moved == [] and migrate._held_here() == set()


def test_a_lock_is_taken_afresh_after_a_run_that_lost_one(monkeypatch):
    moved = _moves(monkeypatch)
    conn = _LockConn([True], session=(41, "t41"))
    db = _postgres(monkeypatch, conn)
    with pytest.raises(migrate.MigrateError):
        with db.lock():
            conn.session = (58, "t58")
            db.upgrade(migrate.BASE_CHAIN, "head")
    again = _LockConn([True], session=(73, "t73"))
    monkeypatch.setattr(db, "_engine", type("E", (), {"connect": lambda _self: again})())
    with db.lock():
        db.upgrade(migrate.BASE_CHAIN, "head")
    assert moved == [("upgrade", "head")]
    assert any("pg_advisory_unlock" in s for s in again.sent)


def test_a_chain_moved_outside_a_run_asks_no_lock_session(monkeypatch):
    moved = _moves(monkeypatch)
    conn = _LockConn([True])
    _postgres(monkeypatch, conn).upgrade(migrate.BASE_CHAIN, "head")
    assert moved == [("upgrade", "head")] and conn.sent == []


def test_a_run_whose_unlock_fails_exits_0(monkeypatch, capsys):
    conn = _LockConn([True], unlock_fails=True)
    db = _postgres(monkeypatch, conn)
    monkeypatch.setattr(db, "applied", lambda chain: None)
    monkeypatch.setattr(db, "upgrade", lambda chain, target: None)
    assert migrate.main(["upgrade", "--base-only"], connect=lambda: db, lineages=()) == 0


# --- packs found only where a command needs them ---------------------------------


@pytest.fixture
def broken_roots(monkeypatch, tmp_path):
    """A config.yaml whose pack_roots names a folder that is not there."""
    monkeypatch.setattr(pack_roots, "pack_roots", lambda: (DEFAULT_ROOT, tmp_path / "gone"))


@pytest.mark.parametrize(
    "command",
    [
        ["upgrade"],
        ["upgrade", "--base-only"],
        ["upgrade", "notebook"],
        ["downgrade", "base", BASE_CUT],
        ["current"],
        ["unknown"],
    ],
)
def test_a_command_that_needs_the_packs_refuses_when_they_cannot_be_found(
    broken_roots, capsys, command
):
    db = FakeDb()
    assert migrate.main(command, connect=lambda: db) == 1
    assert db.calls == []
    err = capsys.readouterr().err
    assert err.startswith("migrate: the packs on disk could not be found: config.yaml's pack_roots")


def test_a_config_that_fails_validation_is_the_runs_refusal(monkeypatch, capsys):
    from src.config.models import InfrastructureConfig

    def invalid():
        InfrastructureConfig(workflow_timeout="not a number")
        raise AssertionError("the config validated")

    monkeypatch.setattr(pack_roots, "pack_roots", invalid)
    assert migrate.main(["current"], connect=FakeDb) == 1
    assert capsys.readouterr().err.startswith("migrate: the packs on disk could not be found: ")

    monkeypatch.setattr(pack_roots, "pack_roots", lambda: pack_roots.roots_listed({"pack_roots": "x"}))
    assert migrate.main(["unknown"], connect=FakeDb) == 1
    assert "pack_roots is a list of folders" in capsys.readouterr().err


# --- a pack's version table ----------------------------------------------------------


def test_a_pack_name_too_long_for_its_version_table_is_refused(tmp_path):
    longest = "p" * 47
    assert pack_chain(longest, pack_fixture.write_pack(tmp_path, name=longest)).version_table == (
        f"alembic_version_{longest}"
    )
    with pytest.raises(MigrateError, match="longer than the 63 bytes of a name Postgres keeps"):
        pack_chain(longest + "q", pack_fixture.write_pack(tmp_path, name=longest + "q"))


@pytest.mark.parametrize(
    ("table", "url", "runs"),
    [
        ("alembic_version_notebook", "postgresql+psycopg://u@h/d", True),
        ("alembic_version_" + "p" * 47, "postgresql+psycopg://u@h/d", True),
        ("alembic_version_" + "p" * 48, "postgresql+psycopg://u@h/d", False),
        ("alembic_version", "postgresql+psycopg://u@h/d", False),
        ("alembic_version_", "postgresql+psycopg://u@h/d", False),
        ("alembic_version_Notebook", "postgresql+psycopg://u@h/d", False),
        ('alembic_version_x"; DROP', "postgresql+psycopg://u@h/d", False),
        ("alembic_version_notebook", "driver://user:pass@localhost/dbname", False),
        ("alembic_version_notebook", "", False),
    ],
)
def test_the_packs_environment_runs_only_as_the_runner_sets_it(table, url, runs):
    assert (migrate.env_refusal(table, url) is None) is runs


@pytest.mark.parametrize(
    ("table", "runs"),
    [("alembic_version_notebook", True), ("alembic_version", False), ("alembic_version_" + "p" * 48, False)],
)
def test_the_packs_environment_refuses_before_it_connects(monkeypatch, table, runs):
    """``env.py`` run as Alembic runs it, with a context that records rather
    than connects: a refused table stops it before anything is configured."""
    import contextlib
    import runpy
    from types import SimpleNamespace

    import alembic

    from src.packs.migrate import PACK_ENV

    options = {"version_table": table, "sqlalchemy.url": "postgresql+psycopg://u@h/d"}
    configured = []
    context = SimpleNamespace(
        config=SimpleNamespace(get_main_option=options.get, config_file_name=None),
        is_offline_mode=lambda: True,
        configure=lambda **kw: configured.append(kw["version_table"]),
        begin_transaction=contextlib.nullcontext,
        run_migrations=lambda: None,
    )
    monkeypatch.setattr(alembic, "context", context)
    if runs:
        runpy.run_path(str(PACK_ENV / "env.py"))
        assert configured == [table]
    else:
        with pytest.raises(RuntimeError, match="runs through python -m src.packs.migrate"):
            runpy.run_path(str(PACK_ENV / "env.py"))
        assert configured == []


@pytest.mark.parametrize("error", [ProgrammingError, InternalError])
@pytest.mark.parametrize(("applied", "first_hook"), [("175", "158"), ("176", "176")])
def test_a_refusal_that_fails_is_the_runs_refusal_naming_its_revision(
    monkeypatch, capsys, error, applied, first_hook
):
    """A hook naming what is gone fails as it is planned, and one that writes
    fails on the read-only transaction; either is told, not a traceback."""
    conn = _ReadConn((0, 0, 0), fails=error)
    db = migrate.Postgres("postgresql+psycopg://u:p@localhost/d")
    monkeypatch.setattr(db, "_engine", type("E", (), {"connect": lambda _self: conn})())
    monkeypatch.setattr(migrate, "Postgres", lambda url: db)
    monkeypatch.setattr(migrate, "database_url", lambda: "postgresql+psycopg://u:p@localhost/d")
    monkeypatch.setattr(db, "applied", lambda chain: (applied,))
    monkeypatch.setattr(db, "lock", contextmanager(lambda: (yield)))
    downgraded = []
    monkeypatch.setattr(db, "downgrade", lambda chain, target: downgraded.append(target))

    assert migrate.main(["downgrade", "base", "157"], packs=()) == 1

    err = capsys.readouterr().err
    assert f"the 'base' chain's revision {first_hook} could not be asked whether it can go down" in err
    assert "nothing was changed" in err and 'relation "wakeups" does not exist' in err
    assert downgraded == []
    assert conn.sent[-2:] == ["rollback", "close"]


# --- a pack's lineage, asked before an upgrade moves any chain ------------------------


_REFUSES = '''\
from sqlalchemy import text


def upgrade_refusal(bind):
    return bind.execute(text("SELECT line FROM line_marker")).scalar()
'''


def _lineage(root, name, source=_REFUSES, *, pack_py="raise RuntimeError('the pack was imported')\n"):
    """A pack folder in ``root`` holding ``migrations/lineage.py`` and a
    ``pack.py`` that fails if anything imports it."""
    folder = root / name
    (folder / "migrations").mkdir(parents=True)
    (folder / "pack.py").write_text(pack_py)
    (folder / "migrations" / "lineage.py").write_text(source)
    return migrate.pack_lineage(name, folder)


@pytest.mark.parametrize(
    "command", [["upgrade"], ["upgrade", "--base-only"], ["upgrade", "notebook"]]
)
def test_a_refusing_lineage_stops_every_upgrade_before_any_chain_moves(
    notebook, tmp_path, capsys, command
):
    vline = _lineage(tmp_path, "vline")
    db = FakeDb(
        {"alembic_version": (_below_the_cut(),)},
        lineage_refusing={"vline": "the vline line built this database"},
    )
    assert migrate.main(command, connect=lambda: db, packs=(notebook,), lineages=(vline,)) == 1
    assert db.calls == [] and db.released == 1
    assert db.tables == {"alembic_version": (_below_the_cut(),)}
    assert db.lineages_asked == [("vline",)]
    err = capsys.readouterr().err
    assert (
        "this database is not upgraded as it stands, and nothing was changed:\n"
        "  the pack 'vline' refuses: the vline line built this database"
    ) in err


def test_every_refusing_lineage_is_named_at_once_by_pack(tmp_path, capsys):
    root = tmp_path / "root"
    lineages = (_lineage(root, "wline"), _lineage(root, "vline"), _lineage(root, "xline"))
    db = FakeDb(lineage_refusing={"wline": "second", "vline": "first"})
    assert migrate.main(["upgrade"], connect=lambda: db, packs=(), lineages=lineages) == 1
    assert db.lineages_asked == [("vline", "wline", "xline")]
    err = capsys.readouterr().err
    assert err.index("the pack 'vline' refuses: first") < err.index("the pack 'wline' refuses: second")
    assert "xline" not in err


def test_a_lineage_that_finds_nothing_lets_the_upgrade_through(notebook, tmp_path):
    db = FakeDb()
    lineages = (_lineage(tmp_path, "vline"),)
    assert migrate.main(["upgrade"], connect=lambda: db, packs=(notebook,), lineages=lineages) == 0
    assert db.lineages_asked == [("vline",)]
    assert db.calls == [("upgrade", "base", "head"), ("upgrade", "notebook", "head")]


def test_the_base_chain_alone_moves_once_every_lineage_is_asked(notebook, tmp_path):
    db = FakeDb()
    lineages = (_lineage(tmp_path, "vline"),)
    assert migrate.main(
        ["upgrade", "--base-only"], connect=lambda: db, packs=(notebook,), lineages=lineages
    ) == 0
    assert db.lineages_asked == [("vline",)]
    assert db.calls == [("upgrade", "base", "head")]


@pytest.mark.parametrize(
    "command",
    [["downgrade", "notebook", "0001"], ["current"], ["unknown"]],
)
def test_only_an_upgrade_asks_a_lineage(notebook, tmp_path, command):
    db = FakeDb(
        {"alembic_version": (BASE_HEAD,), "alembic_version_notebook": ("0002",)},
        lineage_refusing={"vline": "never asked"},
    )
    lineages = (_lineage(tmp_path, "vline"),)
    assert migrate.main(command, connect=lambda: db, packs=(notebook,), lineages=lineages) == 0
    assert db.lineages_asked == []


@pytest.mark.parametrize(
    ("source", "words"),
    [
        ("def upgrade_refusal(bind:\n", "could not be loaded"),
        ("from not_an_installed_module import LINE\n", "No module named 'not_an_installed_module'"),
        ("UPGRADE_REFUSAL = 'not a function'\n", "defines no upgrade_refusal(bind)"),
    ],
)
def test_a_lineage_that_cannot_be_asked_refuses_before_the_database_is_touched(
    tmp_path, capsys, source, words
):
    lineages = (_lineage(tmp_path, "vline", source),)
    db = FakeDb()
    assert migrate.main(["upgrade"], connect=lambda: db, packs=(), lineages=lineages) == 1
    assert db.calls == [] and db.released == 0
    err = capsys.readouterr().err
    assert "the lineage file of the pack 'vline'" in err and words in err
    assert "nothing was changed" in err


def test_lineages_are_found_on_disk_without_importing_a_pack(tmp_path, monkeypatch):
    """The ``pack.py`` beside each lineage file raises when imported, as a
    pack whose runtime imports fail where the runner runs would."""
    _lineage(tmp_path, "vline")
    pack_fixture.write_pack(tmp_path)  # a chain and no lineage
    (tmp_path / "plain").mkdir()
    (tmp_path / "plain" / "pack.py").write_text("raise RuntimeError('imported')\n")
    (tmp_path / "plain" / "migrations").mkdir()  # the folder, and no lineage file
    monkeypatch.setattr(pack_roots, "pack_roots", lambda: (DEFAULT_ROOT, tmp_path))

    # A pack this repository ships may bring a lineage file of its own, so
    # only the packs written here are counted.
    here = {"vline", "notebook", "plain"}
    found = [lineage.name for lineage in migrate.pack_lineages() if lineage.name in here]
    assert found == ["vline"]
    db = FakeDb({"alembic_version": (BASE_HEAD,)})
    assert migrate.main(["upgrade", "notebook"], connect=lambda: db) == 0
    [asked] = db.lineages_asked
    assert [name for name in asked if name in here] == ["vline"]
    assert db.calls == [("upgrade", "notebook", "head")]


def test_the_database_asks_each_lineage_read_only_and_changes_nothing(tmp_path, monkeypatch):
    """Every transaction on the asking session is read-only, so a hook that
    commits and writes again still fails; and a statement queued behind a
    lock gives up rather than hold every container's start."""
    conn = _ReadConn("the vline line built this database")
    db = migrate.Postgres("postgresql+psycopg://u:p@localhost/d")
    monkeypatch.setattr(db, "_engine", type("E", (), {"connect": lambda _self: conn})())
    lineages = (_lineage(tmp_path, "vline"), _lineage(tmp_path, "wline"))

    assert db.lineage_refusals(lineages) == [
        ("vline", "the vline line built this database"),
        ("wline", "the vline line built this database"),
    ]
    assert conn.sent == [
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
        f"SET lock_timeout = '{migrate.LINEAGE_LOCK_TIMEOUT}'",
        "commit",
        "SET TRANSACTION READ ONLY",
        "SELECT line FROM line_marker",
        "SELECT line FROM line_marker",
        "rollback",
        "close",
    ]


@pytest.mark.parametrize(
    ("answer", "words"),
    [
        (None, None),
        ("refused", "refused"),
        ("", "answered '', which is neither None nor words saying why it refuses"),
        ("  ", "answered '  ', which is neither None nor words"),
        (0, "answered 0, which is neither None nor words"),
        (False, "answered False, which is neither None nor words"),
        (("a", 1), "answered ('a', 1), which is neither None nor words"),
    ],
)
def test_a_hook_answers_none_or_words_and_anything_else_refuses(tmp_path, monkeypatch, answer, words):
    conn = _ReadConn(answer)
    db = migrate.Postgres("postgresql+psycopg://u:p@localhost/d")
    monkeypatch.setattr(db, "_engine", type("E", (), {"connect": lambda _self: conn})())
    found = db.lineage_refusals((_lineage(tmp_path, "vline"),))
    if words is None:
        assert found == []
    else:
        [(name, said)] = found
        assert name == "vline" and said.startswith(words)


def test_a_hook_raising_anything_is_the_runs_refusal_naming_its_pack(tmp_path, monkeypatch, capsys):
    conn = _ReadConn(None)
    db = migrate.Postgres("postgresql+psycopg://u:p@localhost/d")
    monkeypatch.setattr(db, "_engine", type("E", (), {"connect": lambda _self: conn})())
    monkeypatch.setattr(db, "lock", contextmanager(lambda: (yield)))
    lineages = (
        _lineage(tmp_path, "vline", "def upgrade_refusal(bind):\n    return bind.no_such_method()\n"),
    )
    assert migrate.main(["upgrade"], connect=lambda: db, packs=(), lineages=lineages) == 1
    err = capsys.readouterr().err
    assert "the pack 'vline' could not be asked whether this database may be upgraded" in err
    assert "nothing was changed: AttributeError:" in err and "no_such_method" in err
    assert conn.sent[-2:] == ["rollback", "close"]


def test_an_upgrade_given_no_lineages_asks_every_pack_on_disk(notebook, tmp_path, monkeypatch):
    vline = _lineage(tmp_path, "vline")
    monkeypatch.setattr(migrate, "pack_lineages", lambda: (vline,))
    db = FakeDb(lineage_refusing={"vline": "refused"})
    with pytest.raises(MigrateError, match="the pack 'vline' refuses: refused"):
        migrate.upgrade(db, (notebook,))
    assert db.calls == []


@pytest.mark.parametrize("error", [ProgrammingError, InternalError])
def test_a_lineage_that_fails_is_the_runs_refusal_naming_its_pack(tmp_path, monkeypatch, capsys, error):
    """A hook naming what is not there fails as it is planned, and one that
    writes fails on the read-only transaction; either is told, not a
    traceback, and no chain moves."""
    conn = _ReadConn(None, fails=error)
    db = migrate.Postgres("postgresql+psycopg://u:p@localhost/d")
    monkeypatch.setattr(db, "_engine", type("E", (), {"connect": lambda _self: conn})())
    monkeypatch.setattr(db, "lock", contextmanager(lambda: (yield)))
    upgraded = []
    monkeypatch.setattr(db, "upgrade", lambda chain, target: upgraded.append(chain.name))
    lineages = (_lineage(tmp_path, "vline"),)

    assert migrate.main(["upgrade"], connect=lambda: db, packs=(), lineages=lineages) == 1

    err = capsys.readouterr().err
    assert "the pack 'vline' could not be asked whether this database may be upgraded" in err
    assert "nothing was changed" in err
    assert upgraded == []
    assert conn.sent[-2:] == ["rollback", "close"]


# --- a chain ahead of this build -------------------------------------------------


def test_a_pack_chain_this_build_cannot_place_refuses_before_the_base_chain_moves(notebook, capsys):
    db = FakeDb({"alembic_version": ("001",), "alembic_version_notebook": ("garbled",)})

    assert migrate.main(["upgrade"], connect=lambda: db, packs=(notebook,), lineages=()) == 1

    assert db.calls == []
    assert db.tables["alembic_version"] == ("001",)
    assert "alembic_version_notebook is at garbled" in capsys.readouterr().err


@pytest.mark.parametrize("form", [["upgrade"], ["upgrade", "--base-only"], ["upgrade", "notebook"]])
def test_a_chain_numbered_past_this_builds_head_is_left_as_it_is(notebook, capsys, form):
    later = str(int(BASE_HEAD) + 1).zfill(len(BASE_HEAD))
    db = FakeDb({"alembic_version": (later,), "alembic_version_notebook": ("0009",)})

    assert migrate.main(form, connect=lambda: db, packs=(notebook,), lineages=()) == 0

    assert db.calls == []
    err = capsys.readouterr().err
    if form[-1] != "notebook":
        assert f"NOTHING MIGRATED for the 'base' chain: the database is at {later} and this build's head is {BASE_HEAD}" in err
    if form[-1] != "--base-only":
        assert "NOTHING MIGRATED for the 'notebook' chain: the database is at 0009 and this build's head is 0002" in err


@pytest.mark.parametrize("marker", ["a1b2c3", "0" + BASE_HEAD, "106", "\u00b2"])
def test_a_base_revision_neither_known_nor_numbered_later_is_refused(capsys, marker):
    db = FakeDb({"alembic_version": (marker,)})

    assert migrate.main(["upgrade", "--base-only"], connect=lambda: db, lineages=()) == 1

    assert db.calls == []
    assert f"alembic_version is at {marker}, a revision this build's 'base' chain neither has" in (
        capsys.readouterr().err
    )


def test_a_pack_behind_on_a_base_ahead_of_this_build_is_upgraded(notebook):
    later = str(int(BASE_HEAD) + 1).zfill(len(BASE_HEAD))
    db = FakeDb({"alembic_version": (later,)})
    migrate.upgrade(db, (notebook,), base=False, lineages=())
    assert db.calls == [("upgrade", "notebook", "head")]


def test_a_lineage_refusal_comes_before_a_chain_ahead_is_read(tmp_path):
    db = FakeDb({"alembic_version": ("999",)}, lineage_refusing={"vline": "another line built this"})
    with pytest.raises(MigrateError, match="the pack 'vline' refuses: another line built this"):
        migrate.upgrade(db, (), lineages=(_lineage(tmp_path, "vline"),))
    assert db.calls == []


@pytest.mark.parametrize(
    ("applied", "order", "state"),
    [
        (None, ("0001", "0002"), migrate.UNRECORDED),
        ((), ("0001", "0002"), migrate.UNRECORDED),
        (("0002",), ("0001", "0002"), migrate.AT_HEAD),
        (("0001",), ("0001", "0002"), migrate.BEHIND),
        (("0003",), ("0001", "0002"), migrate.AHEAD),
        (("0001", "0002"), ("0001", "0002"), migrate.SEVERAL),
        (("003",), ("0001", "0002"), migrate.UNKNOWN),
        (("0004",), ("0001", "0003", "0002"), migrate.UNKNOWN),  # not numbered: nothing reads as later
        (("0003",), ("0001", "x2"), migrate.UNKNOWN),
    ],
)
def test_where_a_chain_stands(applied, order, state):
    assert migrate.standing(applied, order[-1], width=4, order=order).state == state
