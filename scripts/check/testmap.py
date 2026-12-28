"""Which tests a change can affect.

testmon keeps the code each test executed (``testmon.db``) and picks the tests
that ran a changed function. This adds what it cannot see, from ``reads.db``:

- a file a test opened, listed or ran by path (``recorder``);
- a value made at import, such as a constant: a test may depend on it when it ran
  any file that holds it (``values``).

Both err toward running a test. What neither sees is code that runs only in a
subprocess and is imported there, so CI still runs every test. A run counts only
when every test file loaded: the next one otherwise looks at the same changes.
"""

from __future__ import annotations

import array
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from functools import cached_property
from pathlib import Path, PurePosixPath

from scripts.check.recorder import RAN
from scripts.check.values import EFFECT, Holders, added_to, changed_names, describe

# A map of another version is made again: raise it when what a map holds changes.
# testmon starts over for another Python too.
NO_MAP = "there is no test map yet"
VERSION = f"11-{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
# A change to one of these can change any test.
EVERYTHING = ("pyproject.toml", "uv.lock")
# It takes in every router through functions, which ``Holders`` does not follow.
APP = ("src/server/app/setup.py", "app")
# The testmon store this reads (testmon/db.py); another version is a new map.
TESTMON_TABLES = {"file": {"id", "path"}, "fp": {"id", "file_id", "stale"}, "test": {"file_id", "name", "duration", "failed", "deps"}}

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS files (path TEXT PRIMARY KEY, mtime INTEGER, size INTEGER, sha TEXT, code TEXT);
CREATE TABLE IF NOT EXISTS names (id INTEGER PRIMARY KEY, name TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS reads (path INTEGER, kind TEXT, owner INTEGER, reader INTEGER,
                                  PRIMARY KEY (path, kind, owner, reader)) WITHOUT ROWID;
"""


@dataclass
class File:
    mtime: int
    size: int
    sha: str  # with a ? before it while git does not track the file, an x after it if it may run
    code: dict | None  # of a Python file: see values.describe


@dataclass
class Choice:
    """The tests to run beside those testmon picks, or why to run them all."""

    everything: str | None = None
    tests: set[str] = field(default_factory=set)
    unread: list[str] = field(default_factory=list)  # changed, and no test runs or reads them


class TestMap:
    __test__ = False

    def __init__(self, folder: Path, root: Path) -> None:
        self.folder, self.root = folder, root
        self.testmon = folder / "testmon.db"
        self.kept = folder / "testmon.kept.db"
        folder.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(folder / "reads.db")
        self.db.executescript(_SCHEMA)
        if self.kept.exists() and self.meta("running"):  # the last run never finished
            _put(self.kept, self.testmon)
        self.kept.unlink(missing_ok=True)
        self.before = {
            path: File(mtime, size, sha, json.loads(code) if code else None)
            for path, mtime, size, sha, code in self.db.execute("SELECT * FROM files")
        }
        self.now = self._scan()

    def close(self) -> None:
        self.db.close()

    def _scan(self) -> dict[str, File]:
        def listed(*options: str) -> list[str]:
            done = subprocess.run(["git", "ls-files", "-z", *options], cwd=self.root, capture_output=True, check=True)
            return [path for path in done.stdout.decode(errors="surrogateescape").split("\0") if path]

        found: dict[str, File] = {}
        for mark, paths in (("", listed("--cached")), ("?", listed("--others", "--exclude-standard"))):
            for path in paths:
                full = self.root / path
                try:
                    st = full.lstat()
                    known = self.before.get(path)
                    runs = "x" if st.st_mode & 0o100 else ""  # which a chmod changes, and no time or size
                    if known and (known.mtime, known.size) == (st.st_mtime_ns, st.st_size):
                        found[path] = replace(known, sha=mark + known.sha.strip("?x") + runs)
                        continue
                    data = os.readlink(full).encode() if full.is_symlink() else full.read_bytes()
                except (FileNotFoundError, IsADirectoryError):
                    continue
                sha = hashlib.sha1(data).hexdigest()
                code = known.code if known and known.sha.strip("?x") == sha else describe(path, data)
                found[path] = File(st.st_mtime_ns, st.st_size, mark + sha + runs, code)
        return found

    def meta(self, key: str) -> str | None:
        row = self.db.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    def lock_sha(self) -> str:
        lock = self.now.get("uv.lock")
        return lock.sha.strip("?x") if lock else ""

    def usable(self) -> bool:
        if self.meta("version") != VERSION or not self.testmon.exists():
            return False
        db = sqlite3.connect(self.testmon)
        try:
            return all(
                columns <= {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
                for table, columns in TESTMON_TABLES.items()
            )
        except sqlite3.DatabaseError:
            return False
        finally:
            db.close()

    @cached_property
    def holders(self) -> Holders:
        return Holders({p: f.code for p, f in self.before.items() if f.code})

    def choose(self) -> Choice:
        if not self.usable():
            return Choice(everything=NO_MAP)
        added, removed = self.now.keys() - self.before.keys(), self.before.keys() - self.now.keys()
        changed = self.changed - added - removed
        tracked = {p for p in self.before.keys() & self.now.keys() if self.before[p].sha != self.now[p].sha} - changed
        for path in EVERYTHING:
            if path in changed | added | removed:
                return Choice(everything=f"{path} changed")

        owners: set[str] = set()  # test ids and test files
        ran_modules: set[str] = set()  # any test that ran one of these
        folders: set[str] = set()  # any test under one of these
        read: set[str] = set()
        folders.update(os.path.dirname(p) for p in changed | added | removed if os.path.basename(p) == "conftest.py")
        for path in changed | added | removed:  # a test may have looked for a file that was not there
            if self._readers("file", path, owners, ran_modules):
                read.add(path)
            for name in added_to(*(files[path].code if path in files else None for files in (self.before, self.now))):
                for file, there in filter(None, (APP, self.holders.home(path, name))):
                    self._holders(file, {there}, owners, ran_modules)
            if path in added:
                if path.endswith(".py"):
                    self._holders(path, {EFFECT}, owners, ran_modules)
                continue
            was, now = self.before[path].code, (self.now[path].code if path in self.now else None)
            if was:
                ran_modules.add(path)
                if self._holders(path, changed_names(was, now), owners, ran_modules):
                    read.add(path)
        if tracked or added or removed:
            self._readers("tree", ".", owners, ran_modules)
        kept = _folders(self.before) & _folders(self.now)
        for path in added | removed:
            # Up to the first folder that was there and still is: one that came or
            # went with the file is an entry of the folder above.
            for folder in _parents(path):
                if self._readers("dir", folder, owners, ran_modules):
                    read.add(path)
                if folder in kept:
                    break

        if changed or tracked or added or removed:
            self._readers("any", ".", owners, ran_modules)
        for path in list(ran_modules):  # what a shared fixture ran, every test that shares it relies on
            self._readers("ran", path, owners, ran_modules)
        folders.update(o.rstrip("/") for o in owners if o.endswith("/"))
        tests = self._tests(owners, ran_modules, folders)
        ran = self._ran()
        unread = sorted(p for p in changed | added | removed if p not in read and p not in ran and p not in self.new_tests)
        return Choice(tests=tests, unread=unread)

    def _ran(self) -> set[str]:
        db = sqlite3.connect(self.testmon)
        try:
            return {row[0] for row in db.execute("SELECT path FROM file")}
        finally:
            db.close()

    @property
    def new_tests(self) -> set[str]:
        return {p for p in self.now.keys() - self.before.keys() if p.startswith("tests/unit/") and p.endswith(".py")}

    def _readers(self, kind: str, path: str, owners: set[str], ran_modules: set[str]) -> bool:
        """Add who read a file or listed a folder; whether anyone did."""
        rows = self.db.execute(
            "SELECT o.name, r.name FROM reads JOIN names p ON p.id = path JOIN names o ON o.id = owner "
            "JOIN names r ON r.id = reader WHERE kind = ? AND p.name = ?", (kind, path),
        ).fetchall()
        for owner, reader in rows:
            file, _, function = reader.partition("::")
            if owner == RAN:
                ran_modules.add(file)
            elif owner:
                owners.add(owner)
            if kind != "ran":  # read while a module was imported, or by a function of it
                self._holders(file, {f"{function}()"} if owner and function else None, owners, ran_modules)
        return bool(rows)

    def _holders(self, path: str, names: set[str] | None, owners: set[str], ran_modules: set[str]) -> bool:
        """Add the files that hold a value of ``path``; whether another one does."""
        holding = self.holders.of(path, names)
        owners |= holding
        ran_modules |= holding
        return bool(holding - {path})

    def _tests(self, owners: set[str], modules: set[str], folders: set[str]) -> set[str]:
        db = sqlite3.connect(self.testmon)
        try:
            paths = dict(db.execute("SELECT id, path FROM file"))
            wanted = {i for i, file in db.execute("SELECT id, file_id FROM fp") if paths.get(file) in modules}
            chosen = set()
            for file_id, name, deps in db.execute("SELECT file_id, name, deps FROM test"):
                path = paths.get(file_id, "")
                if (
                    path in owners
                    or path + name in owners
                    or any(not f or path.startswith(f + "/") for f in folders)
                    or (wanted and deps and not wanted.isdisjoint(array.array("I", deps)))
                ):
                    chosen.add(path + name)
            return chosen
        finally:
            db.close()

    @property
    def changed(self) -> set[str]:
        """The files that are new, gone or hold something else."""
        return self._differ(self.before, self.now)

    @property
    def python_changed(self) -> bool:
        """Whether a test file may fail to load, or hold a test nothing knows of."""
        return any(p.endswith(".py") for p in self.changed)

    def without_result(self, collected: list[str]) -> list[str]:
        """The collected tests testmon has no result of."""
        db = sqlite3.connect(self.testmon)
        try:
            known = {p + name for p, name in db.execute("SELECT path, name FROM test JOIN file ON file.id = file_id WHERE duration IS NOT NULL")}
        finally:
            db.close()
        return [test for test in collected if test not in known]

    def due(self, chosen: set[str]) -> int:
        """About how many tests a run will pick, erring high: ``chosen``, the ones
        that failed or never finished, and any that ran part of a changed file."""
        changed = self.changed
        db = sqlite3.connect(self.testmon)
        try:
            paths = dict(db.execute("SELECT id, path FROM file"))
            touched = {i for i, file, stale in db.execute("SELECT id, file_id, stale FROM fp") if stale or paths.get(file) in changed}
            return len(self.new_tests) + sum(
                bool(failed) or paths.get(file, "") + name in chosen
                or (deps is not None and not touched.isdisjoint(array.array("I", deps)))
                # Without a duration it never ran: one this suite leaves out by its marker.
                or (deps is None and duration is not None)
                for file, name, failed, deps, duration in db.execute("SELECT file_id, name, failed, deps, duration FROM test")
            )
        finally:
            db.close()

    @staticmethod
    def _differ(one: dict[str, File], other: dict[str, File]) -> set[str]:
        def sha(files: dict[str, File], path: str) -> str | None:
            return files[path].sha.lstrip("?") if path in files else None

        return {p for p in one.keys() | other.keys() if sha(one, p) != sha(other, p)}

    def begin(self) -> None:
        """Keep testmon's store until ``record``. A run that is stopped leaves
        results in it without what those tests read, so the next one goes back."""
        if self.usable():
            _backup(self.testmon, self.kept)
            with self.db:
                self.db.execute("INSERT OR REPLACE INTO meta VALUES ('running', '1')")

    def mark(self, tests: set[str]) -> None:
        """Have testmon run these too: to it a test without deps has no result yet."""
        if not tests:
            return
        db = sqlite3.connect(self.testmon)
        with db:
            paths = dict(db.execute("SELECT id, path FROM file"))
            rows = [r for r in db.execute("SELECT environment_id, file_id, name FROM test") if paths.get(r[1], "") + r[2] in tests]
            db.executemany("UPDATE test SET deps = NULL WHERE environment_id = ? AND file_id = ? AND name = ?", rows)
        db.close()

    def record(self, run: Path, complete: bool) -> None:
        """Keep what a finished run read, for the tests that ran in it."""
        # testmon keeps a file as it is after a test, not as the test ran it.
        moved = self._differ(self.now, self._scan())
        if moved and self.testmon.exists():
            self.mark(self._tests(moved, moved, set()))
        ran: set[str] = set()
        reads: set[tuple] = set()
        for part in run.glob("reads-*.json"):
            data = json.loads(part.read_text())
            ran.update(data["ran"])
            reads.update(tuple(r) for r in data["reads"])
        with self.db:
            self.db.execute("DELETE FROM meta WHERE key = 'running'")
            if complete:
                self.db.execute("DELETE FROM reads")
                self.db.execute("DELETE FROM names")
            self.db.executemany("INSERT OR IGNORE INTO names (name) VALUES (?)", [(n,) for r in reads for n in r[1:]])
            ids = dict(self.db.execute("SELECT name, id FROM names"))
            gone = {ids[t] for t in ran if t in ids}
            if not complete:
                stale = [r for r in self.db.execute("SELECT path, kind, owner, reader FROM reads") if r[2] in gone]
                self.db.executemany("DELETE FROM reads WHERE path = ? AND kind = ? AND owner = ? AND reader = ?", stale)
            self.db.executemany(
                "INSERT OR IGNORE INTO reads VALUES (?, ?, ?, ?)",
                [(ids[path], kind, ids[owner], ids[reader]) for kind, owner, path, reader in reads],
            )
            self.db.execute("DELETE FROM files")
            self.db.executemany(
                "INSERT INTO files VALUES (?, ?, ?, ?, ?)",
                [(p, f.mtime, f.size, f.sha, json.dumps(f.code) if f.code else None) for p, f in self.now.items()],
            )
            self.db.executemany(
                "INSERT OR REPLACE INTO meta VALUES (?, ?)", [("version", VERSION), ("lock", self.lock_sha())]
            )
        self.kept.unlink(missing_ok=True)


def _parents(path: str) -> list[str]:
    return [str(parent) for parent in PurePosixPath(path).parents]  # "." last


def _folders(paths: Iterable[str]) -> set[str]:
    return {folder for parent in {os.path.dirname(p) for p in paths} for folder in _parents(f"{parent}/x")}


def _backup(source: Path, target: Path) -> None:
    """Copy a database to ``target``, whole or not at all."""
    fresh = target.with_name(f"{target.name}.{os.getpid()}")
    fresh.unlink(missing_ok=True)
    src, dst = sqlite3.connect(source), sqlite3.connect(fresh)
    src.backup(dst)
    src.close()
    dst.close()
    os.replace(fresh, target)


def _put(source: Path, target: Path) -> None:
    for beside in ("-wal", "-shm"):
        target.with_name(target.name + beside).unlink(missing_ok=True)
    os.replace(source, target)


def copy_map(source: Path, target: Path) -> bool:
    """Copy a map, whole or not at all: its two databases describe one run."""
    if not all((source / name).exists() for name in ("testmon.db", "reads.db")):
        return False
    fresh = target.with_name(f"{target.name}.{os.getpid()}")
    shutil.rmtree(fresh, ignore_errors=True)
    fresh.mkdir(parents=True)
    for name in ("testmon.db", "reads.db"):
        _backup(source / name, fresh / name)
    shutil.rmtree(target, ignore_errors=True)
    fresh.rename(target)
    return True


def map_lock(folder: Path) -> str | None:
    """The uv.lock a map was made with; None for no map this version can read."""
    if not (folder / "reads.db").exists():
        return None
    db = sqlite3.connect(folder / "reads.db")
    try:
        kept = dict(db.execute("SELECT key, value FROM meta"))
        return kept.get("lock") if kept.get("version") == VERSION else None
    except sqlite3.DatabaseError:
        return None
    finally:
        db.close()
