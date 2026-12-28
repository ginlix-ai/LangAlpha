"""The pytest plugin of ``make check``: which files of the repository each test
reads, and which tests failed.

testmon records the Python a test executes. It does not see a prompt template a
test renders, a workflow file it checks, a source file it parses or a script it
runs in a subprocess, so this records those from the interpreter's audit events.
It credits what a shared fixture runs to the test that happened to set it up, so
this records that too, for every test that may share it. Neither sees a test ask
whether a file exists without opening it.
Loaded with ``-p``, and idle unless CHECK_RECORD_DIR names a folder to write to.
"""

from __future__ import annotations

import contextlib
import json
import os
import sys
from pathlib import Path

import pytest

ROOT = str(Path(__file__).resolve().parents[2])
_PREFIX = ROOT + os.sep
_OUTSIDE = tuple(_PREFIX + d + os.sep for d in (".venv", ".git", ".check", "node_modules", "web/node_modules"))
_MAX_FRAMES = 60
# The owner is every test that ran the reader, which testmon already knows.
RAN = "@"
# Git commands whose answer depends on which files the repository has, and on
# what is in any of them.
_LISTS, _SEARCHES = {"ls-files", "ls-tree"}, {"grep", "status", "diff"}
_TOOL = 4  # of sys.monitoring; coverage has 1


def _in_repo(path: str) -> bool:
    return path.startswith(_PREFIX) and not path.startswith(_OUTSIDE) and "__pycache__" not in path


class Recorder:
    """What this process's tests read. An owner is a test's id, a test file's
    path or a folder's (with its ``/``) for what every test in it may rely on, RAN
    for a read through the code under test, or "" for a read made while a module
    was imported. A reader is a file and the function in it that read, which may
    cache what it read for the tests after."""

    def __init__(self) -> None:
        self.test: str | None = None  # the test running now
        self.scope: str | None = None  # who shares the fixture being set up
        self.reads: set[tuple[str, str, str, str]] = set()  # (kind, owner, path, reader)
        self.ran: list[str] = []
        self.on = True

    def audit(self, event: str, args: tuple) -> None:
        if not self.on:
            return
        if event == "open":
            path, _mode, flags = args
            if isinstance(flags, int) and flags & (os.O_WRONLY | os.O_TRUNC):
                return
            self._read("file", path)
        elif event in ("os.scandir", "os.listdir"):
            self._read("dir", "." if args[0] is None else args[0])
        elif event == "subprocess.Popen":
            _exe, argv, cwd, _env = args
            base = os.fspath(cwd) if cwd else os.getcwd()
            argv = argv if isinstance(argv, (list, tuple)) else ()
            words = [str(a) for a in argv]
            if words and os.path.basename(words[0]) == "git":
                if "-C" in words[:-1]:
                    base = os.path.join(base, words[words.index("-C") + 1])
                if _in_repo(os.path.normpath(base) + os.sep):
                    for kind, commands in (("tree", _LISTS), ("any", _SEARCHES)):
                        if commands & set(words):
                            self._read(kind, ROOT)
            for arg in argv:
                if isinstance(arg, (str, os.PathLike)):
                    text = os.fspath(arg)
                    if isinstance(text, str) and len(text) < 1024 and "\n" not in text:
                        path = os.path.normpath(os.path.join(base, text))
                        if _in_repo(path) and os.path.isfile(path):
                            self._read("file", path)

    def _read(self, kind: str, path) -> None:
        if isinstance(path, (bytes, int)) or path is None:
            return
        path = os.path.normpath(os.path.join(os.getcwd(), os.fspath(path)))
        if not _in_repo(path + os.sep if path == ROOT else path):
            return
        found = self._reader(path)
        if found is None:
            return
        reader, function = found
        if self.scope:
            owner = self.scope
        elif self.test:
            owner = self.test if reader.startswith("tests/") else RAN
        else:
            owner = ""
        self.reads.add((kind, owner, os.path.relpath(path, ROOT), f"{reader}::{function}"))

    @contextlib.contextmanager
    def shared(self, scope: str):
        """While a fixture is set up that the tests of ``scope`` share."""
        def started(code, _offset):
            if _in_repo(code.co_filename) and code.co_filename != __file__:
                # Of the innermost, as one fixture may set up another.
                self.reads.add(("ran", self.scope, os.path.relpath(code.co_filename, ROOT), f"{self.scope}::"))

        before, self.scope = self.scope, scope
        watch = sys.monitoring.get_tool(_TOOL) is None
        if watch:
            sys.monitoring.use_tool_id(_TOOL, "make check")
            sys.monitoring.register_callback(_TOOL, sys.monitoring.events.PY_START, started)
            sys.monitoring.set_events(_TOOL, sys.monitoring.events.PY_START)
        try:
            yield
        finally:
            self.scope = before
            if watch:
                sys.monitoring.set_events(_TOOL, sys.monitoring.events.NO_EVENTS)
                sys.monitoring.register_callback(_TOOL, sys.monitoring.events.PY_START, None)
                sys.monitoring.free_tool_id(_TOOL)

    @staticmethod
    def _reader(path: str) -> tuple[str, str] | None:
        """The repository file whose code asked for ``path`` and the function or
        class at its top level that did, "" for the module itself. None when none did: Python importing it, pytest rewriting it or a traceback quoting it."""
        frame = sys._getframe(3)
        quoted = False
        for _ in range(_MAX_FRAMES):
            if frame is None:
                return None
            name = frame.f_code.co_filename
            if name.startswith("<frozen importlib") or name.endswith("/_pytest/assertion/rewrite.py"):
                return None
            if name.endswith("/linecache.py"):
                quoted = True
            elif name.endswith("/inspect.py"):
                quoted = False
            elif _in_repo(name) and name != __file__:
                function = frame.f_code.co_qualname.split(".")[0]
                return None if quoted else (os.path.relpath(name, ROOT), "" if function.startswith("<") else function)
            frame = frame.f_back
        return None

    def save(self, folder: Path) -> None:
        self.on = False
        data = {"ran": self.ran, "reads": sorted(self.reads)}
        (folder / f"reads-{os.getpid()}.json").write_text(json.dumps(data))


# From here on, as the root conftest reads and keeps settings before pytest
# configures its plugins.
_recorder = Recorder()
if os.environ.get("CHECK_RECORD_DIR"):
    sys.addaudithook(_recorder.audit)


class _Worker:
    """In each process that runs tests."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.recorder = _recorder

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_collection_modifyitems(self, items):
        # testmon runs the quickest first once it has timings. A test that leans
        # on what ran before it then fails here and nowhere else, so keep the
        # order CI runs.
        order = {id(item): n for n, item in enumerate(items)}
        result = yield
        items.sort(key=lambda item: order[id(item)])
        return result

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_protocol(self, item):
        self.recorder.test = item.nodeid
        self.recorder.ran.append(item.nodeid)
        try:
            return (yield)
        finally:
            self.recorder.test = None

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_fixture_setup(self, fixturedef, request):
        if fixturedef.scope == "function" or not self.recorder.test:
            return (yield)
        file = self.recorder.test.split("::")[0]
        if fixturedef.scope in ("session", "package") and not fixturedef.baseid.endswith(".py"):
            file = f"{fixturedef.baseid or 'tests'}/"  # every test beside the conftest that has it
        with self.recorder.shared(file):
            return (yield)

    def pytest_collection_finish(self, session):
        if session.config.option.collectonly:
            (self.folder / "collected.json").write_text(json.dumps([item.nodeid for item in session.items]))

    def pytest_sessionfinish(self):
        self.recorder.save(self.folder)


class _Results:
    """In the process that reports: every failure, with what it said."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.file = folder / "failures.jsonl"
        self.expected: set[str] = set()
        self.finished: set[str] = set()

    @pytest.hookimpl(optionalhook=True)
    def pytest_xdist_node_collection_finished(self, ids):
        self.expected.update(ids)

    def pytest_collection_finish(self, session):
        if not session.config.option.collectonly:
            self.expected.update(item.nodeid for item in session.items)

    def pytest_sessionfinish(self):
        # A worker that died leaves tests without a result.
        (self.folder / "unfinished.json").write_text(json.dumps(sorted(self.expected - self.finished)))

    def _failed(self, report, loading: bool = False) -> None:
        crash = getattr(getattr(report, "longrepr", None), "reprcrash", None)
        said = getattr(crash, "message", None) or str(getattr(report, "longrepr", "") or "")
        if loading:  # what was raised comes after the imports that led to it
            said = "\n".join(line[4:] for line in said.splitlines() if line.startswith("E   ")) or said
        with self.file.open("a") as f:
            f.write(json.dumps({"id": report.nodeid, "said": said[:600], "loading": loading}) + "\n")

    def pytest_runtest_logreport(self, report):
        if report.when == "teardown":
            self.finished.add(report.nodeid)
        if report.failed:
            self._failed(report)

    def pytest_collectreport(self, report):
        if report.failed:
            self._failed(report, loading=True)


def pytest_configure(config):
    folder = os.environ.get("CHECK_RECORD_DIR")
    if not folder:
        return
    worker = hasattr(config, "workerinput")
    if worker or not config.getoption("numprocesses", None):
        config.pluginmanager.register(_Worker(Path(folder)), "check-worker")
    if not worker:
        config.pluginmanager.register(_Results(Path(folder)), "check-results")
