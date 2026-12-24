"""``python -m src.packs.migrate``: the base's migration chain, then each pack's.

A pack keeps its tables' chain in its own folder, ``migrations/versions``,
recorded in a version table of its own, ``alembic_version_<pack>``, so a pack
adds a table without taking the base chain's next number and a build that
leaves a pack out never meets a revision it cannot find. Every pack on disk
with a chain is migrated, running or not: the readers that ask every pack on
disk expect its tables. A pack's ``pack.py`` is never imported here, so a
chain runs where the pack's own imports would not.

Subcommands::

    upgrade                   base chain to head, then each pack by name to its head
    upgrade --base-only       the base chain alone
    upgrade <pack>            one pack's chain
    downgrade base <rev>      the base chain to <rev>
    downgrade <pack> <rev>    one pack's chain to <rev> (``base`` for none)
    current                   <chain> <applied revision or -> <head>, a line per chain
    unknown                   applied revisions this build's chains do not know; exits 3 on one
    revision <pack> -m TEXT   writes the pack's next revision file

``alembic upgrade head`` moves the base chain alone. Every command that
writes holds one Postgres advisory lock for its whole pass, so two containers
starting at once run one after the other. Every form of ``upgrade`` first
asks each pack on disk that ships ``migrations/lineage.py`` whether the
database may be upgraded at all (``UPGRADE_REFUSAL``), then leaves a chain
the server's start reads as ahead of this build as it is (``standing``).
"""

from __future__ import annotations

import argparse
import ast
import importlib.util
import os
import re
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from types import ModuleType
from typing import Protocol

from src.config.pack_roots import REPOSITORY

#: The base chain's name on the command line and in ``current``'s lines.
BASE = "base"

#: The key every run's advisory lock is taken on, through
#: ``hashtextextended(key, 0)`` like the server's other named locks.
LOCK_KEY = "langalpha.migrate"

#: How long a run waiting for the lock sleeps between asking for it.
LOCK_POLL_SECONDS = 1.0

#: How often a run waiting for the lock says who holds it.
LOCK_REPORT_SECONDS = 30.0

#: TCP keepalives on the run's own connections. The session holding the lock
#: is quiet for as long as the chains take, and a quiet connection is what a
#: load balancer or a NAT in front of the database drops.
_KEEPALIVE = {"keepalives": 1, "keepalives_idle": 30, "keepalives_interval": 10, "keepalives_count": 3}

#: What every connection the runner opens calls itself, so a run is told
#: apart from the server's own sessions in ``pg_stat_activity``.
APPLICATION_NAME = "langalpha-migrate"

#: The one Alembic environment every pack's chain runs in.
PACK_ENV = Path(__file__).resolve().parent / "migrations_env"

_INI = REPOSITORY / "alembic.ini"

#: What a revision whose downgrade can refuse defines beside ``downgrade``:
#: a function that takes a SQLAlchemy connection, only reads, and returns
#: why the database cannot go below the revision, or None. The runner asks every revision a
#: downgrade would take down before any of them runs, since a revision that
#: commits as it goes (an autocommit block) cannot be rolled back by a later
#: one's refusal; the revision's own ``downgrade`` asks again. It is asked
#: before the revisions above it go down, so it reads only what stands both
#: at its own revision and at every later one.
DOWNGRADE_REFUSAL = "downgrade_refusal"

#: The file in a pack's ``migrations/`` folder that holds ``UPGRADE_REFUSAL``.
LINEAGE_FILE = "lineage.py"

#: What a pack's ``LINEAGE_FILE`` defines: a function that takes a SQLAlchemy
#: connection, only reads, and returns why this database must not be
#: upgraded as it stands, or None. A database another line of the product
#: built can carry a base version marker whose revision means something else
#: here; an upgrade would trust it, skip what never ran, and commit part of
#: its work before failing. The base cannot tell such a database apart, and
#: the pack of the line that built it can, so the runner asks every pack on
#: disk that ships the file, in a read-only transaction, before any chain
#: moves.
UPGRADE_REFUSAL = "upgrade_refusal"

#: How long a statement of a lineage hook waits for a lock before the run
#: gives up asking: a hook queued behind another session's lock would hold
#: the run's advisory lock, and with it every container's start.
LINEAGE_LOCK_TIMEOUT = "10s"

#: A version table a pack's chain may record itself in: Postgres keeps 63
#: bytes of a name and cuts the rest, so two longer names could share a table.
_VERSION_TABLE = re.compile(r"alembic_version_[a-z][a-z0-9_]*")
_NAME_BYTES = 63

#: The files Alembic reads as revisions, by its own rule.
_REVISION_FILE = re.compile(r"(?!\.\#|__init__)(.*\.py)$")


class MigrateError(RuntimeError):
    """A run refused, with words an operator acts on."""


def _say(text: str) -> None:
    print(f"migrate: {text}", file=sys.stderr, flush=True)


@dataclass(frozen=True)
class Chain:
    """One linear migration chain and the table that records it."""

    name: str
    version_table: str
    #: The chain's revision files; None for the base, whose are under its
    #: script location.
    versions: Path | None = None

    @property
    def is_base(self) -> bool:
        return self.versions is None

    @property
    def width(self) -> int:
        """The digits the chain's revision ids are written with, at least:
        the base's ``001`` up, a pack's ``0001`` up as ``revision`` writes
        them."""
        return BASE_WIDTH if self.is_base else PACK_WIDTH

    def config(self, url: str | None = None):
        """The Alembic config that runs the chain, against ``url`` where
        given. A pack's runs in ``PACK_ENV`` with its own version table, and
        reads ``alembic.ini`` only for its logging, which is absent from an
        image that ships no base chain."""
        from alembic.config import Config

        if self.versions is None:
            config = Config(str(_INI))
            config.set_main_option("script_location", str(REPOSITORY / "migrations"))
        else:
            config = Config(str(_INI)) if _INI.is_file() else Config()
            config.set_main_option("script_location", str(PACK_ENV))
            config.set_main_option("path_separator", "os")
            config.set_main_option("version_locations", str(self.versions))
            config.set_main_option("version_table", self.version_table)
        if url is not None:
            config.set_main_option("sqlalchemy.url", url.replace("%", "%%"))
        return config

    def script(self):
        return _script(self)

    def order(self) -> list[str]:
        """The chain's revisions, first to head."""
        return [script.revision for script in reversed(list(self.script().walk_revisions()))]

    def head(self) -> str | None:
        return self.script().get_current_head()

    def module(self, revision: str) -> ModuleType:
        return self.script().get_revision(revision).module

    def files(self) -> ChainFiles:
        """The pack chain's revisions as its files spell them, read without
        Alembic (``read_chain``)."""
        if self.versions is None:
            raise MigrateError("the base chain is read through Alembic")
        return read_chain(self.versions)


@cache
def _script(chain: Chain):
    """The chain's revisions as read from disk, once per process: a build's
    files do not change under it."""
    from alembic.script import ScriptDirectory

    return ScriptDirectory.from_config(chain.config())


BASE_CHAIN = Chain(name=BASE, version_table="alembic_version")


# --- where a chain stands --------------------------------------------------------

#: The fewest digits a revision id of the base chain, and of a pack's, is
#: written with; a later number may take more (``1000`` after ``999``).
BASE_WIDTH = 3
PACK_WIDTH = 4

UNRECORDED = "unrecorded"
AT_HEAD = "head"
BEHIND = "behind"
AHEAD = "ahead"
UNKNOWN = "unknown"
SEVERAL = "several"


@dataclass(frozen=True)
class Standing:
    """Where a version table says its chain stands against this build:
    ``UNRECORDED`` (no table, or an empty one), ``AT_HEAD``, ``BEHIND``,
    ``AHEAD``, ``UNKNOWN`` (a revision neither this build's nor numbered
    after its head) or ``SEVERAL`` (more than one row)."""

    state: str
    at: str | None = None


def _number(revision: str, width: int) -> int | None:
    """``revision`` as its chain numbers it, or None where it is not written
    as a number of that chain: digits alone, zero-padded to ``width``."""
    if not (revision.isascii() and revision.isdigit()):
        return None
    number = int(revision)
    return number if f"{number:0{width}d}" == revision else None


def _numbered(order: Sequence[str], width: int) -> bool:
    """Whether the chain is numbered, each revision a higher number than the
    one before, which is what lets a number this build does not have read as
    later than its head."""
    numbers = [_number(revision, width) for revision in order]
    return all(n is not None for n in numbers) and all(a < b for a, b in zip(numbers, numbers[1:]))


def standing(
    applied: Sequence[str] | None,
    head: str,
    *,
    width: int,
    order: Sequence[str] | None = None,
) -> Standing:
    """Where the chain stands whose version table holds ``applied`` (None
    when absent), against this build's ``head``. The runner and the server's
    start both read it here, so an upgrade leaves as it is exactly what the
    start serves as ahead, and refuses what the start refuses.

    ``order`` is the chain's revisions first to head where they are at hand.
    The start has none for the base chain, whose files an image that serves
    need not carry, and reads its numbers alone. A revision ahead is one
    numbered after the head in a chain that is numbered: the build cannot
    read a later revision's file, so its number is all there is to go on,
    and another line of the product that numbers on past this head reads as
    ahead too; telling those apart is a pack lineage file's job."""
    if not applied:
        return Standing(UNRECORDED)
    if len(applied) > 1:
        return Standing(SEVERAL)
    at = applied[0]
    if at == head:
        return Standing(AT_HEAD, at)
    if order is not None and at in order:
        return Standing(BEHIND, at)
    number, head_number = _number(at, width), _number(head, width)
    if (order is None or _numbered(order, width)) and number is not None and head_number is not None:
        if number > head_number:
            return Standing(AHEAD, at)
        if order is None and number < head_number:
            return Standing(BEHIND, at)
    return Standing(UNKNOWN, at)


def version_table(name: str) -> str:
    """The table the pack ``name``'s chain records itself in."""
    table = f"alembic_version_{name}"
    if not _VERSION_TABLE.fullmatch(table):
        raise MigrateError(
            f"the pack {name!r} keeps a migration chain, and its name is not an "
            f"identifier in lower case to name {table} by"
        )
    if len(table.encode()) > _NAME_BYTES:
        raise MigrateError(
            f"the pack {name!r} keeps a migration chain recorded in {table}, longer than "
            f"the {_NAME_BYTES} bytes of a name Postgres keeps, so two such packs could "
            f"share one table; a pack with a chain has a name of at most "
            f"{_NAME_BYTES - len('alembic_version_')} characters"
        )
    return table


def env_refusal(table: str, url: str) -> str | None:
    """Why the packs' Alembic environment refuses to run with ``table`` and
    ``url``, or None. Only the runner names a pack's version table and the
    database, so anything else is a chain run some other way, which would
    record a pack's revisions where no pack's chain reads them."""
    if (
        _VERSION_TABLE.fullmatch(table)
        and len(table.encode()) <= _NAME_BYTES
        and url
        and not url.startswith("driver://")
    ):
        return None
    return (
        "a pack's migration chain runs through python -m src.packs.migrate, "
        "which names its version table and database"
    )


def revision_files(versions: Path) -> list[Path]:
    """The revision files in ``versions``, as Alembic finds them."""
    if not versions.is_dir():
        return []
    return sorted(
        path for path in versions.iterdir() if path.is_file() and _REVISION_FILE.match(path.name)
    )


def pack_chain(name: str, folder: Path) -> Chain | None:
    """The chain of the pack in ``folder``, or None where it keeps none: no
    ``migrations/versions``, or one with no revision in it."""
    versions = folder / "migrations" / "versions"
    if not revision_files(versions):
        return None
    return Chain(name=name, version_table=version_table(name), versions=versions)


def pack_chains() -> tuple[Chain, ...]:
    """Every pack on disk that keeps a chain, by name, found as the server
    finds packs and without importing one."""
    from src.packs import _folders

    found = (pack_chain(name, folder) for name, folder in sorted(_folders().items()))
    return tuple(chain for chain in found if chain is not None)


@dataclass(frozen=True)
class Lineage:
    """A pack's ``migrations/lineage.py``, whose ``UPGRADE_REFUSAL`` the
    runner asks before an upgrade moves any chain."""

    name: str
    path: Path

    def hook(self) -> Callable[[object], str | None]:
        return _lineage_hook(self)


@cache
def _lineage_hook(lineage: Lineage) -> Callable[[object], str | None]:
    """The file's ``UPGRADE_REFUSAL``, loaded by its path as a revision is,
    so the pack's package and its imports are never loaded. A file that
    cannot be loaded, or defines no hook, refuses the run: an upgrade the
    pack could not be asked about is one it may have refused."""
    from src.config.pack_roots import shown

    where = f"the lineage file of the pack {lineage.name!r}, {shown(lineage.path)},"
    spec = importlib.util.spec_from_file_location(
        f"langalpha_pack_lineage_{lineage.name}", lineage.path
    )
    module = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(module)
    except Exception as e:
        raise MigrateError(
            f"{where} could not be loaded, so the pack could not be asked whether this "
            f"database may be upgraded, and nothing was changed: {type(e).__name__}: {e}"
        ) from e
    ask = getattr(module, UPGRADE_REFUSAL, None)
    if not callable(ask):
        raise MigrateError(
            f"{where} defines no {UPGRADE_REFUSAL}(bind), so the pack could not be asked "
            f"whether this database may be upgraded, and nothing was changed"
        )
    return ask


def pack_lineage(name: str, folder: Path) -> Lineage | None:
    """The lineage file of the pack in ``folder``, or None where it ships
    none. A pack with no chain of its own may ship one: what line built a
    database is not a question of the pack's tables."""
    path = folder / "migrations" / LINEAGE_FILE
    return Lineage(name=name, path=path) if path.is_file() else None


def pack_lineages() -> tuple[Lineage, ...]:
    """Every pack on disk that ships a lineage file, by name, found as
    ``pack_chains`` finds chains."""
    from src.packs import _folders

    found = (pack_lineage(name, folder) for name, folder in sorted(_folders().items()))
    return tuple(lineage for lineage in found if lineage is not None)


# --- a chain read from its files -----------------------------------------------


@dataclass(frozen=True)
class ChainFiles:
    """A pack chain's revisions first to head, with each one's
    ``adopts_existing``."""

    order: tuple[str, ...]
    adopts: Mapping[str, bool]

    @property
    def head(self) -> str | None:
        return self.order[-1] if self.order else None


_READ = ("revision", "down_revision", "adopts_existing")
_UNREADABLE = object()


def _assignments(path: Path) -> dict[str, object]:
    """The module-level values of ``_READ`` a revision file assigns, as
    written; ``_UNREADABLE`` for one that is not a literal."""
    values: dict[str, object] = {}
    for node in ast.parse(path.read_bytes(), filename=str(path)).body:
        if isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            targets, value = [node.target], node.value
        else:
            continue
        for target in targets:
            if isinstance(target, ast.Name) and target.id in _READ:
                try:
                    values[target.id] = ast.literal_eval(value)
                except (ValueError, TypeError):
                    values[target.id] = _UNREADABLE
    return values


def read_chain(versions: Path) -> ChainFiles:
    """The chain in ``versions`` from its files' text, importing no revision
    and no Alembic, for a process that only reads where a chain stands. A
    chain that is not one line of revisions is refused, as the runner
    refuses it."""
    from src.config.pack_roots import shown

    down_of: dict[str, str | None] = {}
    adopts: dict[str, bool] = {}
    for path in revision_files(versions):
        values = _assignments(path)
        revision, down = values.get("revision"), values.get("down_revision")
        adopting = values.get("adopts_existing", False)
        if not isinstance(revision, str):
            raise MigrateError(f"{shown(path)} sets no revision as a string")
        if down is not None and not isinstance(down, str):
            raise MigrateError(
                f"{shown(path)} sets its down_revision to {down!r}, where a pack's "
                f"chain is linear and each revision follows one other or none"
            )
        if not isinstance(adopting, bool):
            raise MigrateError(f"{shown(path)} sets adopts_existing to something other than True or False")
        if revision in down_of:
            raise MigrateError(f"{shown(versions)} holds the revision {revision} twice")
        down_of[revision] = down
        adopts[revision] = adopting

    def refuse(why: str) -> MigrateError:
        return MigrateError(f"{shown(versions)} is not one line of revisions: {why}")

    if not down_of:
        return ChainFiles(order=(), adopts={})
    firsts = sorted(rev for rev, down in down_of.items() if down is None)
    if len(firsts) != 1:
        raise refuse(
            f"{len(firsts)} revisions follow none ({', '.join(firsts)})" if firsts
            else "every revision follows another, so none is first"
        )
    next_of: dict[str, str] = {}
    for revision, down in sorted(down_of.items()):
        if down is None:
            continue
        if down not in down_of:
            raise refuse(f"{revision} follows {down}, which is not there")
        if down in next_of:
            raise refuse(f"{next_of[down]} and {revision} both follow {down}")
        next_of[down] = revision
    order = [firsts[0]]
    while order[-1] in next_of:
        order.append(next_of[order[-1]])
    if len(order) != len(down_of):
        stray = sorted(set(down_of) - set(order))
        raise refuse(f"{', '.join(stray)} follow one another in a loop, apart from {order[0]}")
    return ChainFiles(order=tuple(order), adopts=adopts)


# --- the database --------------------------------------------------------------


class Database(Protocol):
    """What the runner asks of the database, the one seam its tests fake."""

    def applied(self, chain: Chain) -> tuple[str, ...] | None:
        """The revisions the chain's version table holds; None when the
        table does not exist. Creates nothing."""

    def upgrade(self, chain: Chain, target: str) -> None: ...

    def downgrade(self, chain: Chain, target: str) -> None: ...

    def refusals(self, chain: Chain, revisions: Sequence[str]) -> list[tuple[str, str]]:
        """Each of ``revisions`` whose ``downgrade_refusal`` says it cannot
        go down, with its words, asked in a read-only transaction."""

    def lineage_refusals(self, lineages: Sequence[Lineage]) -> list[tuple[str, str]]:
        """Each pack of ``lineages`` whose ``upgrade_refusal`` says this
        database must not be upgraded, with its words, asked in a read-only
        transaction."""

    def lock(self) -> AbstractContextManager[None]:
        """Holds the run's advisory lock until exit, however it exits."""


def _judged(words: object) -> str | None:
    """A refusal hook's answer as the runner takes it: None for nothing
    found, words for a refusal. Anything else is a hook off its contract,
    and an answer the runner cannot read refuses rather than lets the run
    through."""
    if words is None:
        return None
    if isinstance(words, str) and words.strip():
        return words
    return f"answered {words!r}, which is neither None nor words saying why it refuses"


def _failure(error: Exception) -> str:
    from sqlalchemy.exc import DBAPIError

    if isinstance(error, DBAPIError):
        return str(error.orig or error)
    return f"{type(error).__name__}: {error}"


class Postgres:
    """The database at a SQLAlchemy URL, the chains run through Alembic."""

    def __init__(self, url: str) -> None:
        from sqlalchemy import create_engine
        from sqlalchemy.pool import NullPool

        self.url = _named(url)
        self._engine = create_engine(self.url, poolclass=NullPool, connect_args=dict(_KEEPALIVE))
        #: The connection holding the run's lock and the session it took it
        #: in, while this object holds it.
        self._lock_conn = None
        self._lock_session: tuple[object, ...] | None = None
        #: Why that session is known to have ended, once it is.
        self._lock_lost: str | None = None

    def applied(self, chain: Chain) -> tuple[str, ...] | None:
        from sqlalchemy import text

        with self._engine.connect() as conn:
            if conn.execute(text("SELECT to_regclass(:t)"), {"t": chain.version_table}).scalar() is None:
                return None
            rows = conn.execute(text(f'SELECT version_num FROM "{chain.version_table}"'))
            return tuple(sorted(row[0] for row in rows))

    def upgrade(self, chain: Chain, target: str) -> None:
        from alembic import command

        self._refuse_a_lost_lock(chain)
        command.upgrade(chain.config(self.url), target)

    def downgrade(self, chain: Chain, target: str) -> None:
        from alembic import command

        self._refuse_a_lost_lock(chain)
        command.downgrade(chain.config(self.url), target)

    def _refuse_a_lost_lock(self, chain: Chain) -> None:
        """Stops a run whose lock went with its session. The chains move on
        connections of their own, so they would carry on without it while
        another container's run took the lock and moved the same chain."""
        from sqlalchemy import text
        from sqlalchemy.exc import SQLAlchemyError

        if self._lock_conn is None:
            return
        if self._lock_lost is None:
            try:
                # Asked who it is, not only whether it answers: a connection
                # that dropped can come back as a new session, without the
                # lock.
                now = tuple(self._lock_conn.execute(text(_SESSION)).one())
            except SQLAlchemyError as e:
                self._lock_lost = _failure(e)
            else:
                if now != self._lock_session:
                    self._lock_lost = "its connection is now another session"
        if self._lock_lost is not None:
            raise MigrateError(
                f"the session holding this run's lock ended, so another run may have started; "
                f"stopped before the {chain.name!r} chain moved. Run it again: {self._lock_lost}"
            )

    @contextmanager
    def _read_only(self, *, lock_timeout: str | None = None) -> Iterator[object]:
        """A connection on which every transaction is read-only, rolled back
        however it exits, so a hook that writes fails rather than writes,
        even after ending its transaction to open another. The session
        settings are committed before a hook has the connection: Postgres
        undoes a session ``SET`` when the transaction it ran in rolls back.
        They end with the connection, which the pool never keeps."""
        from sqlalchemy import text

        with self._engine.connect() as conn:
            conn.execute(text("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY"))
            if lock_timeout is not None:
                conn.execute(text(f"SET lock_timeout = '{lock_timeout}'"))
            conn.commit()
            conn.execute(text("SET TRANSACTION READ ONLY"))
            try:
                yield conn
            finally:
                conn.rollback()

    def refusals(self, chain: Chain, revisions: Sequence[str]) -> list[tuple[str, str]]:
        found = []
        with self._read_only() as conn:
            for revision in revisions:
                ask = getattr(chain.module(revision), DOWNGRADE_REFUSAL, None)
                if not callable(ask):
                    continue
                try:
                    words = ask(conn)
                except Exception as e:
                    # A failed statement leaves the transaction aborted, so
                    # no later revision could be asked either.
                    raise MigrateError(
                        f"the {chain.name!r} chain's revision {revision} could not be "
                        f"asked whether it can go down, and nothing was changed: {_failure(e)}"
                    ) from e
                if (refusal := _judged(words)) is not None:
                    found.append((revision, refusal))
        return found

    def lineage_refusals(self, lineages: Sequence[Lineage]) -> list[tuple[str, str]]:
        found = []
        # Unlike a downgrade, which an operator runs and watches, this is
        # asked at every container's start while the others wait on the
        # run's lock, so a hook queued behind a lock must end.
        with self._read_only(lock_timeout=LINEAGE_LOCK_TIMEOUT) as conn:
            for lineage in lineages:
                ask = lineage.hook()
                try:
                    words = ask(conn)
                except Exception as e:
                    raise MigrateError(
                        f"the pack {lineage.name!r} could not be asked whether this "
                        f"database may be upgraded, and nothing was changed: {_failure(e)}"
                    ) from e
                if (refusal := _judged(words)) is not None:
                    found.append((lineage.name, refusal))
        return found

    @contextmanager
    def lock(self) -> Iterator[None]:
        from sqlalchemy import text
        from sqlalchemy.exc import DBAPIError, SQLAlchemyError

        conn = self._engine.connect().execution_options(isolation_level="AUTOCOMMIT")
        try:
            # The session sits idle while the chains run on connections of
            # their own, and a server timeout ending it would free the lock
            # mid-run. Postgres before 14 has no such timeout to turn off.
            if int(conn.execute(text("SHOW server_version_num")).scalar()) >= 140000:
                conn.execute(text("SET idle_session_timeout = 0"))
            key = {"k": LOCK_KEY}
            take = text("SELECT pg_try_advisory_lock(hashtextextended(:k, 0))")
            if not conn.execute(take, key).scalar():
                held = _held_here()
                if held and held & _holding_sessions(conn):
                    # A session this thread opened holds it: an enclosing
                    # run, such as a pack's command moving the database
                    # before it upgrades, which would wait on this one
                    # forever. The enclosing run lets it go.
                    yield
                    return
                # Polled, never waited on in one statement: a statement
                # waiting holds a snapshot, and a CREATE INDEX CONCURRENTLY in
                # the run holding the lock waits for every older snapshot, so
                # each run would wait on the other with no deadlock reported.
                told = None
                while True:
                    if told is None or time.monotonic() - told >= LOCK_REPORT_SECONDS:
                        _say(_waiting_words(lock_holders(conn)))
                        told = time.monotonic()
                    time.sleep(LOCK_POLL_SECONDS)
                    if conn.execute(take, key).scalar():
                        break
            session = (os.getpid(), *conn.execute(text(_SESSION)).one())
            _HELD.set(_HELD.get() | {session})
            self._lock_conn, self._lock_session = conn, session[1:]
            try:
                yield
            finally:
                lost, self._lock_lost = self._lock_lost, None
                self._lock_conn = self._lock_session = None
                _HELD.set(_HELD.get() - {session})
                # A session already found ended holds nothing to release, and
                # its connection takes no statement until it is closed.
                if lost is None:
                    try:
                        conn.execute(text("SELECT pg_advisory_unlock(hashtextextended(:k, 0))"), key)
                    except DBAPIError as e:
                        # The lock is a session's, so it went with the
                        # session; what the run did stands.
                        _say(f"warning: the advisory lock was not released, its session having ended: {e.orig or e}")
        finally:
            try:
                conn.close()
            except SQLAlchemyError:
                pass


#: Who holds the run's advisory lock. A lock on one bigint key shows in
#: ``pg_locks`` as its high 32 bits in ``classid``, its low 32 bits in
#: ``objid`` and 1 in ``objsubid``, in the database it was taken in.
_HOLDERS = """
    SELECT l.pid, a.application_name, a.backend_start
    FROM pg_locks AS l
    JOIN pg_stat_activity AS a ON a.pid = l.pid,
         (SELECT hashtextextended(:k, 0) AS key) AS k
    WHERE l.locktype = 'advisory'
      AND l.granted
      AND l.objsubid = 1
      AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
      AND l.classid::bigint = (k.key >> 32) & 4294967295
      AND l.objid::bigint = k.key & 4294967295
    ORDER BY l.pid
"""


def lock_holders(conn) -> list[tuple[int, str | None]]:
    """The pid and application name of each session holding the run's
    advisory lock, read on the SQLAlchemy connection ``conn``."""
    from sqlalchemy import text

    return [(pid, name) for pid, name, _ in conn.execute(text(_HOLDERS), {"k": LOCK_KEY})]


#: One session told apart from every other the server has had: a pid is
#: reused once its session ends, its start time with it is not.
_SESSION = "SELECT pid, backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()"

#: The sessions holding the run's lock that this flow of control opened, each
#: with the process that opened it. A context variable, so another thread and
#: another task on one event loop each start with none and wait like another
#: process; a forked child inherits the record, which is why it names the
#: process.
_HELD: ContextVar[frozenset[tuple[int, object, object]]] = ContextVar(
    "migrate_lock_sessions", default=frozenset()
)


def _held_here() -> set[tuple[object, object]]:
    me = os.getpid()
    return {(pid, start) for owner, pid, start in _HELD.get() if owner == me}


def _holding_sessions(conn) -> set[tuple[object, object]]:
    """The sessions holding the run's lock in ``conn``'s database."""
    from sqlalchemy import text

    return {(pid, start) for pid, _, start in conn.execute(text(_HOLDERS), {"k": LOCK_KEY})}


def _waiting_words(holders: Sequence[tuple[int, str | None]]) -> str:
    held = (
        ", ".join(f"pid {pid} ({name or 'no application name'})" for pid, name in holders)
        if holders
        else "a session that cannot be read"
    )
    return f"waiting for another migration run to finish: advisory lock {LOCK_KEY!r} is held by {held}"


def _named(url: str) -> str:
    """``url`` with the runner's ``application_name``, unless it names one;
    the chains' Alembic environments connect at the URL they are handed, so
    every connection of a run carries it."""
    from urllib.parse import parse_qs, urlsplit

    query = urlsplit(url).query
    if "application_name" in parse_qs(query):
        return url
    return f"{url}{'&' if query else '?'}application_name={APPLICATION_NAME}"


def _database_module() -> ModuleType:
    """``migrations/database_url.py``, loaded by its path as the base
    chain's ``env.py`` loads it, so both build one URL."""
    spec = importlib.util.spec_from_file_location(
        "migrations_database_url", REPOSITORY / "migrations" / "database_url.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def database_url() -> str:
    """The URL the ``DB_*`` variables and the repository's ``.env`` name, as
    ``alembic upgrade head`` reads them."""
    module = _database_module()
    module.load_environment()
    return module.database_url()


@contextmanager
def migration_lock(url: str | None = None) -> Iterator[str]:
    """Holds the runner's advisory lock until exit, at ``url`` or the
    database the runner reads, and yields that database's URL. A pack's
    command that moves a database another line built holds it for its whole
    pass, ``run_upgrade`` included, so a run starting meanwhile waits rather
    than finds a database half moved."""
    db = Postgres(url if url is not None else database_url())
    with db.lock():
        yield db.url


def run_upgrade(url: str | None = None) -> None:
    """Every chain to its head, as ``python -m src.packs.migrate upgrade``
    runs them, at ``url`` or the database the runner reads: every pack's
    lineage file asked first, then the base chain and each pack's by name,
    refusing as it does with ``MigrateError``. Inside ``migration_lock`` on
    the same database and thread it runs under the lock already held."""
    upgrade(
        Postgres(url if url is not None else database_url()),
        _on_disk(None, pack_chains),
        lineages=_on_disk(None, pack_lineages),
    )


# --- the commands --------------------------------------------------------------


def _one(applied: tuple[str, ...] | None, chain: Chain) -> str | None:
    if not applied:
        return None
    if len(applied) > 1:
        raise MigrateError(
            f"{chain.version_table} holds {', '.join(applied)}; a chain here is linear "
            f"and records one revision"
        )
    return applied[0]


def _refuse_unmet_requirements(db: Database, chain: Chain) -> None:
    """Refuses the chain's pending revisions where one needs a base revision
    the database is not at or past, before any of them runs."""
    order = chain.order()
    current = _one(db.applied(chain), chain)  # one this build has: _ahead read it first
    pending = order[order.index(current) + 1 :] if current is not None else order
    needs = []
    for revision in pending:
        required = getattr(chain.module(revision), "requires_base", None)
        if required is None:
            raise MigrateError(
                f"the pack {chain.name!r} revision {revision} sets no requires_base; add "
                f'requires_base = "<a base revision>" to it'
            )
        needs.append((revision, required))
    if not needs:
        return
    base_order = BASE_CHAIN.order()
    base_at = _one(db.applied(BASE_CHAIN), BASE_CHAIN)
    for revision, required in needs:
        if required not in base_order:
            raise MigrateError(
                f"the pack {chain.name!r} revision {revision} requires base revision "
                f"{required}, which this build's base chain does not have"
            )
        if base_at is None or (
            base_at in base_order and base_order.index(base_at) < base_order.index(required)
        ):
            raise MigrateError(
                f"the pack {chain.name!r} revision {revision} requires the base chain at "
                f"{required} or later, and the database's is at {base_at or 'no revision'}; "
                f"python -m src.packs.migrate upgrade brings the base chain up first"
            )
        # A base chain ahead of this build is past every revision it has.
        if base_at not in base_order and _standing(db, BASE_CHAIN).state != AHEAD:
            raise MigrateError(
                f"the pack {chain.name!r} revision {revision} requires base revision "
                f"{required}, and the database's base chain is at {base_at}, which this "
                f"build does not have"
            )


def _standing(db: Database, chain: Chain) -> Standing:
    return standing(db.applied(chain), chain.head(), width=chain.width, order=chain.order())


def _ahead(db: Database, chain: Chain) -> bool:
    """Whether the chain is ahead of this build, said in one line, which the
    run then leaves as it is. Refuses a revision this build neither has nor
    numbers after its head, and a version table of several rows."""
    found = _standing(db, chain)
    if found.state == AHEAD:
        _say(
            f"NOTHING MIGRATED for the {chain.name!r} chain: the database is at {found.at} "
            f"and this build's head is {chain.head()}; a later build migrated it"
        )
        return True
    if found.state == SEVERAL:
        _one(db.applied(chain), chain)  # refuses, naming the rows
    if found.state == UNKNOWN:
        raise MigrateError(
            f"{chain.version_table} is at {found.at}, a revision this build's {chain.name!r} "
            f"chain neither has nor numbers after its head {chain.head()}, so nothing "
            f"was changed"
        )
    return False


def _refuse_where_a_lineage_refuses(db: Database, lineages: Sequence[Lineage]) -> None:
    if not lineages:
        return
    refused = db.lineage_refusals(sorted(lineages, key=lambda lineage: lineage.name))
    if refused:
        raise MigrateError(
            "this database is not upgraded as it stands, and nothing was changed:"
            + "".join(f"\n  the pack {name!r} refuses: {words}" for name, words in refused)
        )


def upgrade(
    db: Database,
    packs: Sequence[Chain],
    *,
    base: bool = True,
    lineages: Sequence[Lineage] | None = None,
) -> None:
    """The base chain to its head (unless ``base`` is False), then each of
    ``packs`` by name to its head, under the run's lock. Refused before any
    chain moves where a pack's lineage file refuses the database
    (``UPGRADE_REFUSAL``), whichever chains the run would move: ``lineages``
    where given, else every pack's on disk, so a caller that names none still
    asks them. A chain ahead of this build (``standing``) is left as it is,
    with a line saying so. Where each chain stands is read before any moves,
    so a chain at a revision this build cannot place refuses the run with
    every chain as it was."""
    if lineages is None:
        lineages = pack_lineages()
    for lineage in lineages:
        lineage.hook()
    with db.lock():
        _refuse_where_a_lineage_refuses(db, lineages)
        chains = ([BASE_CHAIN] if base else []) + sorted(packs, key=lambda chain: chain.name)
        moving = [chain for chain in chains if not _ahead(db, chain)]
        for chain in moving:
            if chain is not BASE_CHAIN:
                _refuse_unmet_requirements(db, chain)
            db.upgrade(chain, "head")


def _refuse_base_below_requirements(db: Database, target: str, packs: Sequence[Chain]) -> None:
    base_order = BASE_CHAIN.order()
    floor = base_order.index(target) if target != BASE else -1
    for chain in sorted(packs, key=lambda chain: chain.name):
        current = _one(db.applied(chain), chain)
        if current is None:
            continue
        order = chain.order()
        if current not in order:
            raise MigrateError(
                f"{chain.version_table} is at {current}, which this build's chain does not "
                f"have, so what it requires of the base chain cannot be read"
            )
        for revision in order[: order.index(current) + 1]:
            required = getattr(chain.module(revision), "requires_base", None)
            if required in base_order and base_order.index(required) > floor:
                below = chain.script().get_revision(revision).down_revision or BASE
                raise MigrateError(
                    f"the pack {chain.name!r} revision {revision} is applied and requires the "
                    f"base chain at {required}, below which {target} goes; take the pack "
                    f"down first: python -m src.packs.migrate downgrade {chain.name} {below}"
                )


def _going_down(db: Database, chain: Chain, target: str) -> list[str]:
    """The revisions a downgrade of ``chain`` to ``target`` takes down, in
    the order they run; none where the chain is at or below ``target``, or
    at a revision this build does not have, which Alembic refuses itself."""
    order = chain.order()
    current = _one(db.applied(chain), chain)
    if current is None or current not in order:
        return []
    floor = order.index(target) if target != BASE else -1
    return list(reversed(order[floor + 1 : order.index(current) + 1]))


def _refuse_where_a_revision_refuses(db: Database, chain: Chain, target: str) -> None:
    refused = db.refusals(chain, _going_down(db, chain, target))
    if refused:
        raise MigrateError(
            f"the {chain.name!r} chain cannot go down to {target}, and nothing was "
            f"changed:"
            + "".join(f"\n  {revision} refuses: {words}" for revision, words in refused)
        )


def downgrade(db: Database, chain: Chain, target: str, packs: Sequence[Chain]) -> None:
    """``chain`` to ``target``, a revision of it or ``base``, under the run's
    lock. Refused before any revision runs where one it would take down
    refuses (``DOWNGRADE_REFUSAL``), or where the base chain would go below
    what an applied pack revision requires."""
    if target != BASE and target not in chain.order():
        raise MigrateError(
            f"{target!r} is not a revision of the {chain.name!r} chain; name one of its "
            f"revisions, or base for none"
        )
    with db.lock():
        if chain.is_base:
            _refuse_base_below_requirements(db, target, packs)
        _refuse_where_a_revision_refuses(db, chain, target)
        db.downgrade(chain, target)


def current(db: Database, packs: Sequence[Chain]) -> list[str]:
    lines = []
    for chain in (BASE_CHAIN, *sorted(packs, key=lambda chain: chain.name)):
        applied = db.applied(chain)
        lines.append(f"{chain.name} {','.join(applied) if applied else '-'} {chain.head() or '-'}")
    return lines


def unknown(db: Database, packs: Sequence[Chain]) -> list[str]:
    """Each applied revision a chain on disk does not know, as
    ``<chain> <revision>``. A version table of a pack not on disk is not
    read: nothing in this build runs it."""
    lines = []
    for chain in (BASE_CHAIN, *sorted(packs, key=lambda chain: chain.name)):
        known = set(chain.order())
        lines += [f"{chain.name} {rev}" for rev in db.applied(chain) or () if rev not in known]
    return lines


def _slug(words: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", words.lower()).strip("_")[:40] or "revision"


def new_revision(name: str, folder: Path, message: str) -> Path:
    """Writes the pack's next revision from the shared template, numbered
    after its head and requiring the base chain's head, and returns it."""
    versions = folder / "migrations" / "versions"
    versions.mkdir(parents=True, exist_ok=True)
    chain = Chain(name=name, version_table=version_table(name), versions=versions)
    order = chain.order()
    revision = f"{len(order) + 1:04d}"
    path = versions / f"{revision}_{_slug(message)}.py"
    if path.exists():
        raise MigrateError(f"{path} exists")
    chain.script().generate_revision(
        revision,
        message,
        head=order[-1] if order else "base",
        version_path=str(versions),
        file_template=f"%(rev)s_{_slug(message)}",
        pack=name,
        requires_base=BASE_CHAIN.head(),
    )
    _script.cache_clear()
    return path


# --- the command line ----------------------------------------------------------


def _pack(name: str, packs: Sequence[Chain]) -> Chain:
    for chain in packs:
        if chain.name == name:
            return chain
    raise MigrateError(
        f"no pack on disk named {name!r} keeps a migration chain; "
        f"the packs that do: {', '.join(chain.name for chain in packs) or 'none'}"
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m src.packs.migrate", description=__doc__.split("\n", 1)[0]
    )
    commands = parser.add_subparsers(dest="command", required=True)
    up = commands.add_parser("upgrade", help="the base chain, then each pack's, to head")
    up.add_argument("pack", nargs="?", help="one pack's chain alone")
    up.add_argument("--base-only", action="store_true", help="the base chain alone")
    down = commands.add_parser("downgrade", help="one chain to a named revision")
    down.add_argument("chain", help="base, or a pack's name")
    down.add_argument("revision", help="a revision of that chain, or base for none")
    commands.add_parser("current", help="each chain's applied revision and head")
    commands.add_parser("unknown", help="applied revisions this build does not know")
    rev = commands.add_parser("revision", help="write a pack's next revision file")
    rev.add_argument("pack")
    rev.add_argument("-m", "--message", required=True)
    return parser


def _on_disk(given: Sequence | None, find: Callable[[], tuple]) -> tuple:
    """``given`` where it is, else what ``find`` reads off the packs on disk,
    found through ``config.yaml``, whose faults become the run's refusal
    rather than a traceback."""
    if given is not None:
        return tuple(given)
    import yaml
    from pydantic import ValidationError

    from src.config.pack_roots import PackRootsError
    from src.packs import PackError

    try:
        return find()
    except (PackError, PackRootsError, ValidationError, yaml.YAMLError) as e:
        raise MigrateError(f"the packs on disk could not be found: {e}") from e


def main(
    argv: Sequence[str] | None = None,
    *,
    connect: Callable[[], Database] | None = None,
    packs: Sequence[Chain] | None = None,
    lineages: Sequence[Lineage] | None = None,
) -> int:
    """Runs one command; 0 done, 3 for ``unknown`` finding a revision, 1 for
    a refusal or failure, its words on stderr. ``packs`` and ``lineages``
    stand in for the chains and lineage files on disk. Every ``upgrade``
    needs the packs on disk, even ``--base-only``, since each one's lineage
    file is asked first, so a run whose packs cannot be found is refused
    rather than moving a database no pack was asked about."""
    from alembic.util import CommandError
    from sqlalchemy.exc import OperationalError

    args = _parser().parse_args(argv)
    try:
        if args.command == "revision":
            from src.packs import _folders

            folders = _folders()
            if args.pack not in folders:
                raise MigrateError(f"no pack on disk is named {args.pack!r}")
            print(new_revision(args.pack, folders[args.pack], args.message))
            return 0
        if args.command == "upgrade" and args.base_only:
            if args.pack:
                raise MigrateError("upgrade takes --base-only or a pack, not both")
            chains: tuple[Chain, ...] = ()
        else:
            chains = _on_disk(packs, pack_chains)
        asked = _on_disk(lineages, pack_lineages) if args.command == "upgrade" else ()
        db = connect() if connect is not None else Postgres(database_url())
        if args.command == "upgrade":
            if args.base_only:
                upgrade(db, (), base=True, lineages=asked)
            elif args.pack:
                upgrade(db, (_pack(args.pack, chains),), base=False, lineages=asked)
            else:
                upgrade(db, chains, lineages=asked)
        elif args.command == "downgrade":
            chain = BASE_CHAIN if args.chain == BASE else _pack(args.chain, chains)
            downgrade(db, chain, args.revision, chains)
        elif args.command == "current":
            print("\n".join(current(db, chains)))
        elif args.command == "unknown":
            found = unknown(db, chains)
            if found:
                print("\n".join(found))
                return 3
        return 0
    except (MigrateError, CommandError) as e:
        _say(str(e))
        return 1
    except OperationalError as e:
        # Never 0 or 3: a caller reads those as what the database holds.
        _say(f"the database could not be reached or refused the run: {e.orig or e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
