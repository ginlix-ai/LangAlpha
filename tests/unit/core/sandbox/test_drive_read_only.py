"""A read-only space on the Drive mount (a knowledge base, which changes
only by publishing): every operation that would change it answers EROFS
before anything is journaled, held or sent, a move between spaces into or
out of one included; reads answer as in any space, and its modes are any
space's, so a user who is no root reaches that answer rather than the
kernel's EACCES. A files space beside it writes as before."""

from __future__ import annotations

import errno
import hashlib
import os
import stat

import pytest

from harness.core.sandbox.livefs_runtime.drive_cache import Cache
from harness.core.sandbox.livefs_runtime.drive_journal import Journal
from harness.core.sandbox.livefs_runtime.drive_notices import Notices
from harness.core.sandbox.livefs_runtime.drive_ops import DriveFS
from harness.core.sandbox.livefs_runtime.drive_protocol import IGNORE_NAME
from harness.core.sandbox.livefs_runtime.drive_sync import load_spaces
from harness.core.sandbox.livefs_runtime.drive_tree import Entry, Space

TEXT = b"# Expense policy\n"
SHA = hashlib.sha256(TEXT).hexdigest()


def _entry(entry_id: str, path: str, *, kind: str = "file") -> Entry:
    folder = kind == "folder"
    return Entry(entry_id, path, kind, 0 if folder else len(TEXT), None if folder else SHA,
                 not folder, 1_000_000_000, 2)


def _wire(entry: Entry) -> dict:
    return {"id": entry.id, "path": entry.path, "kind": entry.kind, "size": entry.size,
            "sha256": entry.sha256, "is_text": entry.is_text, "modified_ms": 1000, "seq": 9}


class Client:
    """Every request, in order; answers as the server would for a files space."""

    def __init__(self) -> None:
        self.log: list[tuple] = []

    def write(self, space, rel, body, base, call):
        self.log.append(("write", space, rel))
        return {"entry": _wire(_entry("w", rel))}

    def mkdir(self, space, rel, call):
        self.log.append(("mkdir", space, rel))
        return {"entry": _wire(_entry("m", rel, kind="folder"))}

    def trash(self, space, rel, kind, call):
        self.log.append(("trash", space, rel))
        return {"cursor": 10}

    def move(self, space, src, dst, replace, call):
        self.log.append(("move", space, src))
        return {"entry": _wire(_entry("n", dst)), "removed": [], "cursor": 10}

    def move_between(self, space, src, to, dst, call):
        self.log.append(("move_between", space, src))
        raise AssertionError("never asked")


@pytest.fixture
def fs(tmp_path, monkeypatch):
    # The daemon runs on Linux; a read to a file's end advises the kernel.
    monkeypatch.setattr(os, "posix_fadvise", lambda *a: None, raising=False)
    monkeypatch.setattr(os, "POSIX_FADV_DONTNEED", 4, raising=False)
    kb = Space("kb-ref", "kb-org", read_only=True)
    kb.load([_entry("g", "guide.md"), _entry("f", "policies", kind="folder"), _entry("a", "policies/a.md")], 4)
    mine = Space("p-ref", "personal")
    mine.load([_entry("n", "notes.md"), _entry("d", "docs", kind="folder")], 4)
    cache = Cache(str(tmp_path / "store"), 1 << 30, reserve=0)
    cache.scan()
    assert cache.put(SHA, TEXT, text=True)
    ops = DriveFS(
        [mine, kb], cache, Client(), os.getuid(), os.getgid(),
        journal=Journal(str(tmp_path / "journal")), notices=Notices(str(tmp_path / "notices.jsonl")),
        caller=lambda: 1, call_of=lambda pid: "call-1",
    )
    ops.journal_dir = tmp_path / "journal"
    return ops


WRITES = {
    "create a new file": lambda fs: fs.create("/kb-org/new.md", 0o644, os.O_WRONLY | os.O_CREAT),
    "create in a folder": lambda fs: fs.create("/kb-org/policies/b.md", 0o644, os.O_WRONLY | os.O_CREAT),
    "create over a file": lambda fs: fs.create("/kb-org/guide.md", 0o644, os.O_WRONLY | os.O_TRUNC),
    "write": lambda fs: fs.write("/kb-org/guide.md", b"x", 0, None),
    "append": lambda fs: fs.write("/kb-org/guide.md", b"x", len(TEXT), None),
    "truncate to nothing": lambda fs: fs.truncate("/kb-org/guide.md", 0),
    "truncate part way": lambda fs: fs.truncate("/kb-org/guide.md", 3, None),
    "unlink": lambda fs: fs.unlink("/kb-org/policies/a.md"),
    "mkdir": lambda fs: fs.mkdir("/kb-org/new", 0o755),
    "mkdir in a folder": lambda fs: fs.mkdir("/kb-org/policies/new", 0o755),
    "rmdir": lambda fs: fs.rmdir("/kb-org/policies"),
    "rmdir the space's folder": lambda fs: fs.rmdir("/kb-org"),
    "rename within": lambda fs: fs.rename("/kb-org/guide.md", "/kb-org/g.md"),
    "rename out to a files space": lambda fs: fs.rename("/kb-org/guide.md", "/personal/guide.md"),
    "rename in from a files space": lambda fs: fs.rename("/personal/notes.md", "/kb-org/notes.md"),
    "rename a folder in": lambda fs: fs.rename("/personal/docs", "/kb-org/docs"),
    "rename the space's folder": lambda fs: fs.rename("/kb-org", "/personal/kb"),
    "chmod": lambda fs: fs.chmod("/kb-org/guide.md", 0o644),
    "chown": lambda fs: fs.chown("/kb-org/guide.md", 0, 0),
    "utimens": lambda fs: fs.utimens("/kb-org/guide.md"),
    "mknod": lambda fs: fs.mknod("/kb-org/fifo", stat.S_IFIFO | 0o644, 0),
    "symlink": lambda fs: fs.symlink("/kb-org/link", "guide.md"),
    "link in": lambda fs: fs.link("/kb-org/link", "/personal/notes.md"),
    "link out": lambda fs: fs.link("/personal/link", "/kb-org/guide.md"),
    "setxattr": lambda fs: fs.setxattr("/kb-org/guide.md", "user.x", b"1", 0),
    "removexattr": lambda fs: fs.removexattr("/kb-org/guide.md", "user.x"),
    "fallocate": lambda fs: fs.fallocate("/kb-org/guide.md", 0, 0, 64, None),
}


@pytest.mark.parametrize("op", WRITES.values(), ids=WRITES.keys())
def test_every_write_is_refused_before_anything_is_kept_or_sent(fs, op):
    with pytest.raises(OSError) as raised:
        op(fs)
    assert raised.value.errno == errno.EROFS
    assert fs.client.log == []
    assert fs.names.writing() == []
    assert list(fs.journal_dir.iterdir()) == []
    assert len(fs.names.spaces["kb-org"].by_id) == 3


def test_reads_answer_and_modes_let_a_write_reach_the_refusal(fs):
    # 0o444 would have the kernel answer a user who is no root EACCES first.
    assert stat.S_IMODE(fs.getattr("/kb-org")["st_mode"]) == 0o755
    assert stat.S_IMODE(fs.getattr("/kb-org/policies")["st_mode"]) == 0o755
    assert stat.S_IMODE(fs.getattr("/kb-org/guide.md")["st_mode"]) == 0o644
    assert stat.S_IMODE(fs.getattr("/kb-org/Guide.MD")["st_mode"]) == 0o644, "another spelling of it"
    assert [n for n, *_ in fs.readdir("/kb-org", None)[2:]] == [IGNORE_NAME, "guide.md", "policies"]
    assert fs.read("/kb-org/guide.md", 100, 0, None) == TEXT
    for flags in (os.O_RDONLY, os.O_WRONLY, os.O_RDWR, os.O_WRONLY | os.O_APPEND, os.O_TRUNC):
        with pytest.raises(OSError) as raised:
            fs.open("/kb-org/guide.md", flags)
        # Whatever its flags: after the first the kernel opens unasked, so a
        # write is refused by ``write``, ``truncate`` and ``create``.
        assert raised.value.errno == errno.ENOSYS
    assert fs.client.log == []


def test_a_files_space_beside_it_writes_as_before(fs):
    assert stat.S_IMODE(fs.getattr("/personal")["st_mode"]) == 0o755
    assert stat.S_IMODE(fs.getattr("/personal/docs")["st_mode"]) == 0o755
    assert stat.S_IMODE(fs.getattr("/personal/notes.md")["st_mode"]) == 0o644
    fs.create("/personal/new.md", 0o644, os.O_WRONLY | os.O_CREAT)
    assert fs.write("/personal/new.md", b"hi", 0, None) == 2
    assert [p.rel for p in fs.names.writing()] == ["new.md"]
    fs.chmod("/personal/notes.md", 0o600)
    fs.mkdir("/personal/made", 0o755)
    fs.unlink("/personal/notes.md")
    assert fs.client.log == [("mkdir", "p-ref", "made"), ("trash", "p-ref", "notes.md")]
    for op in (lambda: fs.mknod("/personal/fifo", stat.S_IFIFO | 0o644, 0),
               lambda: fs.symlink("/personal/link", "new.md"),
               lambda: fs.setxattr("/personal/new.md", "user.x", b"1", 0),
               lambda: fs.fallocate("/personal/new.md", 0, 0, 64, None)):
        with pytest.raises(OSError) as raised:
            op()
        assert raised.value.errno == errno.ENOSYS, "not served, as when undefined"


def test_a_read_only_space_the_server_stopped_answering_for_is_absent(fs):
    fs.names.spaces["kb-org"].reachable = False
    with pytest.raises(OSError) as raised:
        fs.create("/kb-org/new.md", 0o644, os.O_WRONLY | os.O_CREAT)
    assert raised.value.errno == errno.ENOENT


def test_the_listing_marks_which_spaces_are_read_only():
    class Listing:
        def spaces(self):
            return [{"ref": "p", "name": "personal"}, {"ref": "k", "name": "kb-org", "read_only": True},
                    {"ref": "t", "name": "team-x", "read_only": False}]

        def manifest(self, ref):
            return {"entries": [], "cursor": 1}

    assert {s.name: s.read_only for s in load_spaces(Listing())} == {
        "personal": False, "kb-org": True, "team-x": False,
    }, "absent (an older server) is writable, as before"
