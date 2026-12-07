"""The start refuses a pack on disk behind its migration chain."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

import pytest

from src.packs.migrate import pack_chain, pack_chains, read_chain
from src.server.services import pack_migrations
from src.server.services.pack_migrations import (
    PackMigrationsBehind,
    check_pack_migrations,
    judge,
)
from tests.unit.migrations import pack_fixture

ORDER = ("0001", "0002")
TABLES = ("notebook_entries",)


@pytest.fixture
def notebook(tmp_path):
    return pack_chain(pack_fixture.NAME, pack_fixture.write_pack(tmp_path))


def _judge(chain, applied, adopts=(), present=()):
    return judge(chain, applied, ORDER, {rev: rev in adopts for rev in ORDER}, TABLES, present)


def test_a_chain_at_its_head_starts(notebook):
    assert _judge(notebook, ("0002",)).outcome == "ok"


def test_a_chain_behind_its_head_refuses_naming_the_command(notebook):
    verdict = _judge(notebook, ("0001",))
    assert verdict.outcome == "refuse"
    assert verdict.message == (
        "the pack 'notebook' is behind its migration chain, at 0001 with its head at "
        "0002; run python -m src.packs.migrate upgrade"
    )
    assert _judge(notebook, ()).outcome == "refuse"


def test_an_applied_revision_this_build_does_not_know_warns_and_starts(notebook):
    verdict = _judge(notebook, ("0007",))
    assert verdict.outcome == "warn"
    assert "at revision 0007 of its migration chain, which this build does not have" in (
        verdict.message
    )


def test_an_unrecorded_chain_whose_tables_exist_warns_where_every_revision_adopts(notebook):
    verdict = _judge(notebook, None, adopts=ORDER, present=TABLES)
    assert verdict.outcome == "warn"
    assert "python -m src.packs.migrate upgrade" in verdict.message
    # Anything less is behind.
    assert _judge(notebook, None, adopts=ORDER, present=()).outcome == "refuse"
    assert _judge(notebook, None, adopts=("0001",), present=TABLES).outcome == "refuse"
    assert _judge(notebook, None).outcome == "refuse"


def test_an_empty_version_table_is_judged_as_an_absent_one(notebook):
    """``downgrade <pack> base`` empties the table and leaves an adopting
    chain's tables, so the start after it warns as it would with no table."""
    assert _judge(notebook, (), adopts=ORDER, present=TABLES).outcome == "warn"
    assert _judge(notebook, (), adopts=ORDER, present=()).outcome == "refuse"
    assert _judge(notebook, ()).outcome == "refuse"


def test_a_version_table_recording_two_revisions_refuses(notebook):
    verdict = _judge(notebook, ("0001", "0002"))
    assert verdict.outcome == "refuse"
    assert "alembic_version_notebook records more than one revision (0001, 0002)" in (
        verdict.message
    )
    assert _judge(notebook, ("0002", "0007")).outcome == "refuse"


class _Cursor:
    def __init__(self, version_tables, tables):
        self.version_tables = version_tables
        self.tables = tables
        self.rows = []
        self.statements = []

    async def execute(self, query, params=()):
        text = query if isinstance(query, str) else query.as_string(None)
        self.statements.append(text)
        if "to_regclass(%s)" in text:
            self.rows = [{"present": params[0] in self.version_tables}]
        elif text.startswith("SELECT version_num"):
            table = text.split("FROM ")[1].strip('"')
            self.rows = [{"version_num": rev} for rev in self.version_tables[table]]
        else:
            self.rows = [{"name": name} for name in params[0] if name in self.tables]

    async def fetchone(self):
        return self.rows[0]

    async def fetchall(self):
        return self.rows


class _Pool:
    def __init__(self, cursor):
        self.cursor_ = cursor

    @asynccontextmanager
    async def connection(self):
        pool = self

        class _Conn:
            @asynccontextmanager
            async def cursor(self, row_factory=None):
                yield pool.cursor_

        yield _Conn()


@pytest.fixture
def declared(monkeypatch):
    monkeypatch.setattr("src.packs.pack_tables", lambda: {"notebook": TABLES})


@pytest.mark.asyncio
async def test_the_check_refuses_a_pack_behind_its_head(notebook, declared):
    cursor = _Cursor({"alembic_version_notebook": ("0001",)}, set())
    with pytest.raises(PackMigrationsBehind, match="at 0001 with its head at 0002"):
        await check_pack_migrations(_Pool(cursor), (notebook,))
    assert not any(s.lstrip().upper().startswith(("INSERT", "UPDATE", "CREATE")) for s in cursor.statements)


@pytest.mark.asyncio
async def test_the_check_starts_a_pack_at_its_head(notebook, declared):
    cursor = _Cursor({"alembic_version_notebook": ("0002",)}, set())
    await check_pack_migrations(_Pool(cursor), (notebook,))


@pytest.mark.asyncio
async def test_the_check_refuses_a_pack_never_migrated(notebook, declared):
    with pytest.raises(PackMigrationsBehind, match="at no revision"):
        await check_pack_migrations(_Pool(_Cursor({}, set())), (notebook,))


@pytest.mark.asyncio
async def test_the_check_warns_on_an_unknown_revision(notebook, declared, caplog):
    cursor = _Cursor({"alembic_version_notebook": ("0009",)}, set())
    with caplog.at_level(logging.WARNING, logger=pack_migrations.__name__):
        await check_pack_migrations(_Pool(cursor), (notebook,))
    assert "at revision 0009" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("version_tables", [{}, {"alembic_version_finance": ()}])
async def test_the_check_runs_against_finance_as_it_is_on_disk(caplog, version_tables):
    """Finance's 0001 adopts: a database built by ``alembic upgrade head``
    alone holds its tables and no record, and one stepped down to base an
    empty record; either starts with a warning."""
    from src.packs import pack_tables
    from src.packs.migrate import pack_chains

    chains = [chain for chain in pack_chains() if chain.name == "finance"]
    if not chains:
        pytest.skip("finance keeps no chain on disk")
    cursor = _Cursor(version_tables, set(pack_tables()["finance"]))
    with caplog.at_level(logging.WARNING, logger=pack_migrations.__name__):
        await check_pack_migrations(_Pool(cursor), chains)
    assert "the pack 'finance' has its tables and no revision in alembic_version_finance" in (
        caplog.text
    )
    # Without its tables the same database is behind.
    with pytest.raises(PackMigrationsBehind, match="the pack 'finance' is behind"):
        await check_pack_migrations(_Pool(_Cursor(version_tables, set())), chains)


@pytest.mark.asyncio
async def test_the_check_refuses_a_version_table_recording_two_revisions(notebook, declared):
    cursor = _Cursor({"alembic_version_notebook": ("0001", "0002")}, set())
    with pytest.raises(PackMigrationsBehind, match="records more than one revision"):
        await check_pack_migrations(_Pool(cursor), (notebook,))


@pytest.mark.asyncio
async def test_the_check_refuses_a_chain_that_is_not_one_line(tmp_path, declared):
    from src.packs.migrate import MigrateError

    folder = pack_fixture.write_pack(tmp_path)
    second = folder / "migrations/versions/0002_step.py"
    second.write_text(second.read_text().replace('down_revision = "0001"', "down_revision = None"))
    with pytest.raises(MigrateError, match="is not one line of revisions: 2 revisions follow none"):
        await check_pack_migrations(_Pool(_Cursor({}, set())), (pack_chain("notebook", folder),))


# --- the base chain ------------------------------------------------------------------


def test_the_base_head_the_start_holds_to_is_the_chains_head():
    """The image that serves may carry no ``migrations/``, so the start reads
    the head from the code; a new base revision moves it here too."""
    from src.packs.migrate import BASE_CHAIN

    assert pack_migrations.BASE_HEAD == BASE_CHAIN.head(), (
        f"set BASE_HEAD in src/server/services/pack_migrations.py to {BASE_CHAIN.head()!r}"
    )


def test_base_revisions_are_numbers_rising_along_the_chain():
    """What lets the start tell a revision it lacks as behind or ahead."""
    from src.packs.migrate import BASE_CHAIN

    order = BASE_CHAIN.order()
    assert all(revision.isdigit() for revision in order), order
    assert [int(r) for r in order] == sorted({int(r) for r in order})


@pytest.mark.parametrize(
    ("applied", "outcome", "words"),
    [
        (("160",), "ok", ""),
        (("157",), "refuse", "behind, at 157 with its head at 160; run python -m src.packs.migrate upgrade"),
        (None, "refuse", "behind, at no revision with its head at 160; run python -m src.packs.migrate upgrade"),
        ((), "refuse", "at no revision"),
        (("161",), "warn", "at revision 161, which this build does not have: a later build"),
        (("1000",), "warn", "at revision 1000"),
        # Neither the base's nor numbered after its head: another line's, or
        # a hand edit, which the upgrade refuses too.
        (("a1b2c3",), "refuse", "at revision a1b2c3, which this build neither has nor numbers after its head 160"),
        (("0161",), "refuse", "neither has nor numbers after its head"),
        # A digit str.isdigit takes and int() does not read.
        (("\u00b2",), "refuse", "at revision \u00b2"),
        (("159", "160"), "refuse", "alembic_version records more than one revision (159, 160)"),
    ],
)
def test_the_base_chain_is_refused_only_behind_its_head(applied, outcome, words):
    """A database ahead of the build is served: an older build keeps serving
    on a newer schema while a deploy cuts over. Ahead is a revision numbered
    after the head; any other the build does not have is refused."""
    verdict = pack_migrations.judge_base(applied, head="160")
    assert verdict.outcome == outcome
    assert words in verdict.message


@pytest.mark.asyncio
async def test_the_base_check_refuses_a_database_behind_and_writes_nothing():
    head = pack_migrations.BASE_HEAD
    behind = str(int(head) - 1).zfill(len(head))
    cursor = _Cursor({"alembic_version": (behind,)}, set())
    with pytest.raises(
        pack_migrations.BaseMigrationsBehind,
        match=f"at {behind} with its head at {head}; run python -m src.packs.migrate upgrade",
    ):
        await pack_migrations.check_base_migration(_Pool(cursor))
    assert all(s.lstrip().upper().startswith("SELECT") for s in cursor.statements)


@pytest.mark.asyncio
async def test_the_base_check_refuses_a_database_never_migrated():
    with pytest.raises(pack_migrations.BaseMigrationsBehind, match="at no revision"):
        await pack_migrations.check_base_migration(_Pool(_Cursor({}, set())))


@pytest.mark.asyncio
async def test_the_base_check_starts_at_the_head_and_warns_ahead_of_it(caplog):
    head = pack_migrations.BASE_HEAD
    await pack_migrations.check_base_migration(_Pool(_Cursor({"alembic_version": (head,)}, set())))
    ahead = str(int(head) + 1)
    with caplog.at_level(logging.WARNING, logger=pack_migrations.__name__):
        await pack_migrations.check_base_migration(
            _Pool(_Cursor({"alembic_version": (ahead,)}, set()))
        )
    assert f"at revision {ahead}, which this build does not have" in caplog.text


@pytest.mark.asyncio
async def test_the_start_checks_the_base_chain_before_the_packs(monkeypatch):
    """The base check comes first, and its refusal stops the start before
    the packs are read: its command brings their chains up too."""
    ran = []

    async def base(pool):
        ran.append("base")
        if pool == "behind":
            raise pack_migrations.BaseMigrationsBehind("behind")

    async def packs(pool):
        ran.append("packs")

    monkeypatch.setattr(pack_migrations, "check_base_migration", base)
    monkeypatch.setattr(pack_migrations, "check_pack_migrations", packs)
    await pack_migrations.check_migrations("current")
    assert ran == ["base", "packs"]

    ran.clear()
    with pytest.raises(pack_migrations.BaseMigrationsBehind):
        await pack_migrations.check_migrations("behind")
    assert ran == ["base"]


def test_the_start_runs_the_checks():
    """The lifespan is not run here: what precedes the checks in it (the
    agent's setup, the pools) would each need a stand-in."""
    import inspect

    from src.server.app import lifespan

    assert "await check_migrations(conv_pool)" in inspect.getsource(lifespan)


def test_the_check_loads_neither_alembic_nor_sqlalchemy():
    """The check runs on every worker at every start, and the server imports
    neither otherwise: each costs a worker memory and start time."""
    import subprocess
    import sys
    from pathlib import Path

    script = """
import asyncio, sys
from tests.unit.packs.test_pack_migrations_boot import _Cursor, _Pool
from src.packs import pack_tables
from src.packs.migrate import pack_chains
from src.server.services.pack_migrations import BASE_HEAD, check_base_migration, check_pack_migrations

chains = pack_chains()
assert chains, "no pack on disk keeps a chain"
tables = {table for names in pack_tables().values() for table in names}
asyncio.run(check_base_migration(_Pool(_Cursor({"alembic_version": (BASE_HEAD,)}, set()))))
asyncio.run(check_pack_migrations(_Pool(_Cursor({}, tables)), chains))
print(sorted(name for name in ("alembic", "sqlalchemy") if name in sys.modules))
"""
    done = subprocess.run(
        [sys.executable, "-c", script],
        cwd=Path(__file__).resolve().parents[3],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip().splitlines()[-1] == "[]"


# --- the chain as its files spell it -------------------------------------------------


def _alembic_view(chain):
    return (
        tuple(chain.order()),
        chain.head(),
        {rev: getattr(chain.module(rev), "adopts_existing", False) is True for rev in chain.order()},
    )


def test_the_files_read_as_alembic_reads_every_pack_on_disk_and_the_fixture(tmp_path):
    adopting = pack_fixture.FIRST.replace(
        'requires_base = "{requires_base}"', 'requires_base = "{requires_base}"\nadopts_existing = True'
    )
    chains = [
        *pack_chains(),
        pack_chain("notebook", pack_fixture.write_pack(tmp_path / "plain")),
        pack_chain(
            "notebook",
            pack_fixture.write_pack(tmp_path / "adopts", revisions=(adopting, pack_fixture.SECOND)),
        ),
    ]
    for chain in chains:
        files = chain.files()
        assert (files.order, files.head, dict(files.adopts)) == _alembic_view(chain), chain
    assert chains[-1].files().adopts == {"0001": True, "0002": False}


def _write(versions, name, text):
    versions.mkdir(parents=True, exist_ok=True)
    (versions / name).write_text(text)


@pytest.mark.parametrize(
    ("files", "why"),
    [
        (
            {"0001_a.py": 'revision = "0001"\ndown_revision = None\n',
             "0002_b.py": 'revision = "0002"\ndown_revision = "0001"\n',
             "0003_c.py": 'revision = "0003"\ndown_revision = "0001"\n'},
            "0002 and 0003 both follow 0001",
        ),
        (
            {"0001_a.py": 'revision = "0001"\ndown_revision = None\n',
             "0003_c.py": 'revision = "0003"\ndown_revision = "0002"\n'},
            "0003 follows 0002, which is not there",
        ),
        (
            {"0001_a.py": 'revision = "0001"\ndown_revision = None\n',
             "0002_b.py": 'revision = "0002"\ndown_revision = None\n'},
            "2 revisions follow none",
        ),
        (
            {"0001_a.py": 'revision = "0001"\ndown_revision = None\n',
             "0002_b.py": 'revision = "0002"\ndown_revision = "0003"\n',
             "0003_c.py": 'revision = "0003"\ndown_revision = "0002"\n'},
            "0002, 0003 follow one another in a loop",
        ),
        (
            {"0001_a.py": 'revision = "0001"\ndown_revision = ("0000", "0002")\n'},
            "sets its down_revision to",
        ),
        ({"0001_a.py": "down_revision = None\n"}, "sets no revision as a string"),
        ({"0001_a.py": 'revision = "0001"\ndown_revision = None\nadopts_existing = bool(1)\n'},
         "sets adopts_existing to something other than True or False"),
    ],
)
def test_a_chain_the_files_cannot_make_one_line_is_refused(tmp_path, files, why):
    from src.packs.migrate import MigrateError

    versions = tmp_path / "versions"
    for name, text in files.items():
        _write(versions, name, text)
    with pytest.raises(MigrateError, match=why):
        read_chain(versions)


def test_the_files_alembic_skips_are_skipped(tmp_path):
    versions = tmp_path / "versions"
    _write(versions, "0001_a.py", 'revision: str = "0001"\ndown_revision: str | None = None\n')
    _write(versions, "__init__.py", 'revision = "x"\n')
    _write(versions, ".#0001_a.py", 'revision = "y"\n')
    _write(versions, "notes.txt", 'revision = "z"\n')
    assert read_chain(versions).order == ("0001",)
