"""The Drive daemon over several spaces: the user's own, their
organization's and their teams'.

A daemon loads its spaces once, so ``drive-start --spaces`` replaces one
started on another set; a space the server stops answering for is hidden
until it answers again; and a file left unsaved by a replaced daemon is
taken up by its space's id, which a team's rename leaves as it is.
"""

from __future__ import annotations

import os
import threading
from types import SimpleNamespace

import pytest

from harness.core.sandbox import drive_mount
from harness.core.sandbox.livefs_runtime import drive_daemon, lifecycle, protocol
from harness.core.sandbox.livefs_runtime.drive_client import Refused
from harness.core.sandbox.livefs_runtime.drive_journal import Journal
from harness.core.sandbox.livefs_runtime.drive_names import Names
from harness.core.sandbox.livefs_runtime.drive_protocol import spaces_digest
from harness.core.sandbox.livefs_runtime.drive_sync import Sync
from harness.core.sandbox.livefs_runtime.drive_tree import Space


def test_the_digest_is_of_ids_and_folders_in_any_order():
    one = spaces_digest([("a", "personal"), ("b", "team-x")])
    assert one == spaces_digest([("b", "team-x"), ("a", "personal")])
    assert one != spaces_digest([("a", "personal"), ("b", "team-y")]), "a rename"
    assert one != spaces_digest([("a", "personal")]), "a team left"


@pytest.mark.asyncio
@pytest.mark.parametrize("remote", [True, False])
async def test_a_sandbox_on_the_servers_machine_says_its_disk_is_shared(monkeypatch, remote):
    ran = []

    async def run(sandbox, action, args, **_):
        ran.append(args)

    monkeypatch.setattr(drive_mount.mount_commands, "run", run)
    sandbox = SimpleNamespace(provider=SimpleNamespace(runs_remote=remote))
    await drive_mount.start(sandbox, base_url="http://s", spaces="d")
    assert ("--shared-disk" in ran[0]) is not remote


def test_the_flag_reaches_the_serving_daemon(monkeypatch, tmp_path):
    ran = []

    def popen(command, **_):
        ran.append(command)
        raise OSError("not started")

    monkeypatch.setattr(lifecycle.subprocess, "Popen", popen)
    monkeypatch.setattr(lifecycle, "_envelop", lambda generation: generation)
    paths = drive_daemon.DrivePaths(private=str(tmp_path), generations=str(tmp_path))
    for shared in (True, False):
        args = SimpleNamespace(root="/", spaces="d", shared_disk=shared)
        with pytest.raises(OSError):
            lifecycle._launch(args, paths, None, "drive-serve", "code")
    assert ["--shared-disk" in command for command in ran] == [True, False]


def test_the_daemon_writes_its_cache_size_where_the_disk_reading_looks():
    assert drive_daemon.DrivePaths().reclaimable == protocol.DRIVE_RECLAIMABLE


class TestStart:
    """``drive-start`` through the shared lifecycle, its state in a real
    file: only what needs root, the network or a FUSE mount is stood in for
    (the token's preparation, the mount's answer, the probe, the launch)."""

    @pytest.fixture
    def daemon(self, monkeypatch, tmp_path):
        launched: list[str] = []

        def launch(args, paths, gate, serve, code):
            assert gate is not None and gate() is None, "probed before it mounts"
            launched.append(args.spaces)
            return True, None

        monkeypatch.setattr(drive_daemon, "prepare", lambda *a: (None, False))
        monkeypatch.setattr(drive_daemon, "answering", lambda mount: bool(launched))
        monkeypatch.setattr(drive_daemon, "_probe", lambda paths: None)
        monkeypatch.setattr(lifecycle, "_launch", launch)
        return SimpleNamespace(
            paths=drive_daemon.DrivePaths(private=str(tmp_path)), launched=launched
        )

    @staticmethod
    def _start(daemon, spaces):
        args = SimpleNamespace(spaces=spaces, root="/", config=None, base_url=None)
        return drive_daemon.start_drive(args, daemon.paths)

    def test_the_same_spaces_keep_the_daemon(self, daemon):
        assert self._start(daemon, "d1")["started"] is True
        assert self._start(daemon, "d1") == {"ok": True, "error": None, "started": None}
        assert daemon.launched == ["d1"]

    def test_other_spaces_replace_it_and_are_recorded(self, daemon):
        self._start(daemon, "d1")
        assert self._start(daemon, "d2")["started"] is True
        assert daemon.launched == ["d1", "d2"]
        assert lifecycle.read_state(daemon.paths) == {
            "code": lifecycle.code_version(),
            "spaces": "d2",
        }
        assert self._start(daemon, "d2")["started"] is None

    def test_a_stop_forgets_them(self, daemon, monkeypatch):
        self._start(daemon, "d1")
        monkeypatch.setattr(drive_daemon, "link_drive", lambda args, paths: {"ok": True})
        monkeypatch.setattr(drive_daemon, "sweep", lambda keep, paths: None)
        drive_daemon.stop_drive(SimpleNamespace(), daemon.paths)
        assert lifecycle.read_state(daemon.paths) == {}
        assert self._start(daemon, "d1")["started"] is True


def _names(*spaces: Space) -> Names:
    return Names(list(spaces), threading.Lock())


def test_a_hidden_space_is_absent_at_the_root_and_below():
    team = Space("t1", "team-a")
    names = _names(Space("p1", "personal"), team)
    assert names.shown() == ["personal", "team-a"] and names.where("/team-a/x.md") == (team, "x.md")
    team.reachable = False
    assert names.shown() == ["personal"]
    assert names.where("/team-a/x.md") == (None, "")


def test_the_feed_hides_a_space_refused_as_not_found_and_shows_it_once_answered():
    personal, team = Space("p1", "personal"), Space("t1", "team-a")
    names = _names(personal, team)
    stop = threading.Event()
    shown: list[list[str]] = []

    def changes(ref, cursor, wait):
        shown.append(names.shown())
        if len(shown) == 1:
            raise Refused(404, b'{"code": "not_found", "message": "No such space"}')
        if len(shown) == 2:
            raise Refused(503, b'{"code": "unavailable", "message": "down"}')
        stop.set()
        return {"entries": [], "cursor": 0}

    sync = object.__new__(Sync)
    sync.names, sync.state = names, {"feed": {"errors": 0}}
    sync.client = SimpleNamespace(changes=changes)
    sync._stop = SimpleNamespace(is_set=stop.is_set, wait=lambda s: stop.is_set())
    sync.apply = lambda space, answer, at=None: None
    forgot: list[tuple] = []
    sync.invalidate = lambda names_, attrs: forgot.append((names_, attrs))
    sync._follow(team)
    # Hidden at the first refusal, still hidden while the server is down,
    # shown again at its first answer.
    assert shown == [["personal", "team-a"], ["personal"], ["personal"]]
    assert names.shown() == ["personal", "team-a"]
    assert forgot == [([("/", "team-a")], ["/"])] * 2
    assert sync.state["feed"]["errors"] == 2


def test_an_unsaved_file_is_taken_up_by_its_spaces_ref_whatever_its_folder_now(tmp_path):
    journal = Journal(str(tmp_path / "journal"))
    for record, ref, folder in (("r1", "t1", "team-old"), ("r2", None, "personal"), ("r3", "gone", "team-b")):
        fd = journal.open(record)
        os.pwrite(fd, b"edit", 0)
        journal.describe(record, folder, "a.md", None, [], "c", ref)
        os.close(fd)  # its daemon was replaced
    renamed, personal = Space("t1", "team-new"), Space("p1", "personal")
    names = _names(personal, renamed, Space("x", "team-b"))
    found = {}
    for record, fd in journal.claim():
        found[record.id] = names.space_of(record.ref, record.space)
        os.close(fd)
    assert found == {"r1": renamed, "r2": personal, "r3": None}
