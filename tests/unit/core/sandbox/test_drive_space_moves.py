"""A rename between two spaces' folders on the Drive mount: one move on the
server when its name is free there, after a save of each file it carries
that is written and not saved yet; shown at once in both spaces, and the
feed's later delivery of the same change a no-op. A save the server refuses
fails the rename with its errno; anything else that cannot go as one move
answers EXDEV, and nothing reaches the server."""

from __future__ import annotations

import errno
import hashlib
import os

import pytest

from harness.core.sandbox.livefs_runtime.drive_cache import Cache
from harness.core.sandbox.livefs_runtime.drive_client import Refused
from harness.core.sandbox.livefs_runtime.drive_journal import Journal
from harness.core.sandbox.livefs_runtime.drive_notices import Notices
from harness.core.sandbox.livefs_runtime.drive_ops import DriveFS
from harness.core.sandbox.livefs_runtime.drive_tree import Entry, Space

SHA = "a" * 64
EMPTY = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


def _wire(entry_id: str, path: str, seq: int, *, kind: str = "file", sha: str | None = SHA,
          size: int = 3, deleted: bool = False) -> dict:
    wire = {"id": entry_id, "path": path, "kind": kind, "size": 0 if kind == "folder" else size,
            "sha256": None if kind == "folder" else sha, "is_text": kind == "file",
            "modified_ms": 1000, "seq": seq}
    if deleted:
        wire["deleted"] = True
    return wire


def _entry(entry_id: str, path: str, seq: int, *, kind: str = "file", sha: str | None = SHA,
           size: int = 3) -> Entry:
    return Entry(entry_id, path, kind, 0 if kind == "folder" else size,
                 None if kind == "folder" else sha, kind == "file", 1_000_000_000, seq)


class FakeClient:
    def __init__(self, answer: dict | Exception | None = None) -> None:
        self.answer = answer
        self.moves: list[tuple] = []
        #: Saves: (space, rel, base); ``saved`` answers one, keeping the id.
        self.writes: list[tuple] = []
        self.saved: Exception | None = None
        #: Every request in order: ("write", rel) or ("move", src).
        self.log: list[tuple[str, str]] = []
        #: Run while the move is with the server.
        self.meanwhile = lambda: None

    def write(self, space, rel, body, base, call):
        self.writes.append((space, rel, base))
        self.log.append(("write", rel))
        if self.saved is not None:
            raise self.saved
        entry_id = rel.rsplit("/", 1)[-1].split(".")[0]
        return {"entry": _wire(entry_id, rel, 6, sha=hashlib.sha256(body).hexdigest(), size=len(body))}

    def move_between(self, space, src, to_space, dst, call):
        self.moves.append((space, src, to_space, dst, call))
        self.log.append(("move", src))
        self.meanwhile()
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


def _fs(tmp_path, client: FakeClient, personal: list[Entry], team: list[Entry]) -> DriveFS:
    mine, theirs = Space("p-ref", "personal"), Space("t-ref", "team-x")
    mine.load(personal, 4)
    theirs.load(team, 8)
    cache = Cache(str(tmp_path / "store"), 1 << 30, reserve=0)
    cache.scan()
    return DriveFS(
        [mine, theirs], cache, client, os.getuid(), os.getgid(),
        journal=Journal(str(tmp_path / "journal")), notices=Notices(str(tmp_path / "notices.jsonl")),
        caller=lambda: 1, call_of=lambda pid: "call-1",
    )


def _spaces(fs: DriveFS) -> tuple[Space, Space]:
    return fs.names.spaces["personal"], fs.names.spaces["team-x"]


DOCS = _entry("d", "docs", 2, kind="folder")


def test_a_file_moves_in_one_server_move_and_shows_at_once(tmp_path):
    gone = [_wire("a", "notes/a.md", 5, deleted=True)]
    made = _wire("n1", "docs/a.md", 9)
    client = FakeClient({"entry": made, "entries": [], "removed": ["a"], "cursor": 5})
    fs = _fs(tmp_path, client, [_entry("f", "notes", 1, kind="folder"), _entry("a", "notes/a.md", 3)], [DOCS])
    assert fs.rename("/personal/notes/a.md", "/team-x/docs/a.md") == 0
    assert client.moves == [("p-ref", "notes/a.md", "t-ref", "docs/a.md", "call-1")]
    mine, theirs = _spaces(fs)
    assert mine.get("notes/a.md") is None and fs.names.listing(mine, "notes") == {}
    assert theirs.get("docs/a.md").id == "n1"
    assert fs.names.listing(theirs, "docs") == {"a.md": False}
    assert fs.getattr("/team-x/docs/a.md")["st_size"] == 3
    # The feed brings the same change later: nothing to apply, nothing to forget.
    assert fs.names.apply(mine, gone, 5, None) == []
    assert fs.names.apply(theirs, [made], 9, None) == []
    assert mine.get("notes/a.md") is None and theirs.get("docs/a.md").id == "n1"


def test_a_folder_moves_with_everything_under_it(tmp_path):
    gone = [
        _wire("p", "proj", 6, kind="folder", deleted=True),
        _wire("a", "proj/a.md", 6, deleted=True),
        _wire("s", "proj/sub", 6, kind="folder", deleted=True),
        _wire("b", "proj/sub/b.md", 6, deleted=True),
    ]
    top = _wire("np", "docs/proj", 9, kind="folder")
    below = [
        _wire("na", "docs/proj/a.md", 9),
        _wire("ns", "docs/proj/sub", 9, kind="folder"),
        _wire("nb", "docs/proj/sub/b.md", 9),
    ]
    # What ended in the source, a folder after what it held, at its change 6.
    client = FakeClient({"entry": top, "entries": below, "removed": ["b", "s", "a", "p"], "cursor": 6})
    fs = _fs(tmp_path, client, [
        _entry("p", "proj", 1, kind="folder"), _entry("a", "proj/a.md", 2),
        _entry("s", "proj/sub", 1, kind="folder"), _entry("b", "proj/sub/b.md", 3),
        _entry("k", "kept.md", 1),
    ], [DOCS])
    assert fs.rename("/personal/proj", "/team-x/docs/proj") == 0
    assert len(client.moves) == 1
    mine, theirs = _spaces(fs)
    assert fs.names.listing(mine, "") == {"kept.md": False}
    assert set(mine.by_id) == {"k"} and set(mine.by_path) == {"kept.md"}
    assert fs.names.listing(theirs, "docs/proj") == {"a.md": False, "sub": True}
    assert fs.names.listing(theirs, "docs/proj/sub") == {"b.md": False}
    assert [name for name, *_ in fs.readdir("/team-x/docs/proj/sub", None)[2:]] == ["b.md"]
    assert fs.names.apply(mine, gone, 6, None) == []
    assert fs.names.apply(theirs, [top, *below], 9, None) == []
    assert set(mine.by_id) == {"k"}


def test_a_newer_row_under_the_source_outlives_the_move(tmp_path):
    """Its original was restored from the trash, and the feed said so,
    before the move's answer came: the answer is the older news, and leaves it."""
    made = _wire("n1", "a.md", 9)
    client = FakeClient({"entry": made, "entries": [], "removed": ["a"], "cursor": 5})
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3)], [])
    mine, theirs = _spaces(fs)
    client.meanwhile = lambda: fs.names.apply(mine, [_wire("a", "a.md", 6)], 6, None)
    assert fs.rename("/personal/a.md", "/team-x/a.md") == 0
    assert mine.get("a.md").seq == 6 and theirs.get("a.md").id == "n1"


def test_a_file_open_for_writing_and_unchanged_follows_to_its_new_space(tmp_path):
    made = _wire("n1", "docs/a.md", 9, sha=EMPTY, size=0)
    client = FakeClient({"entry": made, "entries": [], "removed": ["a"], "cursor": 5})
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3, sha=EMPTY, size=0)], [DOCS])
    fs.create("/personal/a.md", 0o644, os.O_WRONLY)  # opened, not written
    held = fs.names.pending("/personal/a.md")
    assert held is not None and held.clean
    assert fs.rename("/personal/a.md", "/team-x/docs/a.md") == 0
    mine, theirs = _spaces(fs)
    assert fs.names.pending("/personal/a.md") is None
    assert fs.names.pending("/team-x/docs/a.md") is held
    assert held.space is theirs and held.rel == "docs/a.md" and held.base == EMPTY


def test_a_file_open_for_writing_keeps_the_head_it_was_opened_from(tmp_path):
    """Someone saved it elsewhere after it was opened here: the server moved
    that newer head, and a write through the handle still held must meet
    the check against the head these bytes came from, not replace it."""
    made = _wire("n1", "docs/a.md", 9, sha="b" * 64, size=7)
    client = FakeClient({"entry": made, "entries": [], "removed": ["a"], "cursor": 5})
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3, sha=EMPTY, size=0)], [DOCS])
    fs.create("/personal/a.md", 0o644, os.O_WRONLY)
    held = fs.names.pending("/personal/a.md")
    assert fs.rename("/personal/a.md", "/team-x/docs/a.md") == 0
    assert fs.names.pending("/team-x/docs/a.md") is held and held.base == EMPTY


def test_nothing_starts_being_written_under_a_folder_while_it_moves(tmp_path):
    """A file opened after the move found what it carries would be saved to
    a folder the server has moved away: it is refused until the move ends."""
    top = _wire("np", "proj", 9, kind="folder")
    client = FakeClient({"entry": top, "entries": [_wire("na", "proj/a.md", 9)],
                         "removed": ["a", "p"], "cursor": 5})
    fs = _fs(tmp_path, client, [_entry("p", "proj", 1, kind="folder"), _entry("a", "proj/a.md", 2)], [])
    refused: list[int] = []

    def meanwhile():
        for path in ("/personal/proj/new.md", "/team-x/proj"):
            with pytest.raises(OSError) as raised:
                fs.create(path, 0o644, os.O_WRONLY | os.O_CREAT)
            refused.append(raised.value.errno)
        with pytest.raises(OSError) as raised:
            fs.rename("/personal/proj/a.md", "/personal/b.md")
        refused.append(raised.value.errno)

    client.meanwhile = meanwhile
    assert fs.rename("/personal/proj", "/team-x/proj") == 0
    assert refused == [errno.EBUSY] * 3 and len(client.moves) == 1
    assert not fs.names.writing()
    # The move over, the folder is written in where it now is.
    fs.create("/team-x/proj/new.md", 0o644, os.O_WRONLY | os.O_CREAT)
    assert fs.names.pending("/team-x/proj/new.md") is not None


def _exdev(fs: DriveFS, client: FakeClient, old: str, new: str) -> None:
    with pytest.raises(OSError) as raised:
        fs.rename(old, new)
    assert raised.value.errno == errno.EXDEV
    assert client.moves == []


def test_a_file_never_saved_is_copied_by_the_program(tmp_path):
    client = FakeClient()
    fs = _fs(tmp_path, client, [], [DOCS])
    fs.create("/personal/new.md", 0o644, os.O_WRONLY | os.O_CREAT)
    _exdev(fs, client, "/personal/new.md", "/team-x/docs/new.md")


def _edit(fs: DriveFS, path: str, data: bytes = b"x\n") -> None:
    """``echo x > path``: the edit is written and not saved yet."""
    fs.truncate(path, 0)
    fs.write(path, data, 0, None)
    assert fs.names.pending(path).unsaved


def test_a_file_just_written_is_saved_then_moved(tmp_path):
    """``echo x >> m.md && mv m.md ../team-x/``: one save, then one move of
    what it saved, so a memo stays a memo."""
    made = _wire("n1", "docs/a.md", 9, sha=hashlib.sha256(b"x\n").hexdigest(), size=2)
    client = FakeClient({"entry": made, "entries": [], "removed": ["a"], "cursor": 7})
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3)], [DOCS])
    _edit(fs, "/personal/a.md")
    assert fs.rename("/personal/a.md", "/team-x/docs/a.md") == 0
    assert client.log == [("write", "a.md"), ("move", "a.md")]
    assert client.writes == [("p-ref", "a.md", SHA)]
    mine, theirs = _spaces(fs)
    assert mine.get("a.md") is None and theirs.get("docs/a.md").id == "n1"
    assert not fs.names.writing()
    assert fs.getattr("/team-x/docs/a.md")["st_size"] == 2


def test_a_folder_holding_a_file_just_written_saves_it_then_moves(tmp_path):
    top = _wire("np", "proj", 9, kind="folder")
    client = FakeClient({"entry": top, "entries": [_wire("na", "proj/a.md", 9), _wire("nb", "proj/b.md", 9)],
                         "removed": ["a", "b", "p"], "cursor": 7})
    fs = _fs(tmp_path, client, [_entry("p", "proj", 1, kind="folder"), _entry("a", "proj/a.md", 2),
                                _entry("b", "proj/b.md", 2)], [])
    _edit(fs, "/personal/proj/a.md")
    assert fs.rename("/personal/proj", "/team-x/proj") == 0
    assert client.log == [("write", "proj/a.md"), ("move", "proj")]
    mine, theirs = _spaces(fs)
    assert fs.names.listing(mine, "") == {}
    assert fs.names.listing(theirs, "proj") == {"a.md": False, "b.md": False}
    assert not fs.names.writing()


def test_a_folder_saves_its_edits_and_carries_a_file_open_and_unchanged(tmp_path):
    """The edit is saved and let go; a file open for writing and unchanged
    is carried over the head it was opened from, which the save left alone."""
    top = _wire("np", "proj", 9, kind="folder")
    client = FakeClient({"entry": top, "entries": [_wire("na", "proj/a.md", 9), _wire("nb", "proj/b.md", 9)],
                         "removed": ["a", "b", "p"], "cursor": 7})
    fs = _fs(tmp_path, client, [_entry("p", "proj", 1, kind="folder"), _entry("a", "proj/a.md", 2),
                                _entry("b", "proj/b.md", 2, sha=EMPTY, size=0)], [])
    _edit(fs, "/personal/proj/a.md")
    edited = fs.names.pending("/personal/proj/a.md")
    fs.create("/personal/proj/b.md", 0o644, os.O_WRONLY)  # opened, not written
    held = fs.names.pending("/personal/proj/b.md")
    assert fs.rename("/personal/proj", "/team-x/proj") == 0
    assert client.log == [("write", "proj/a.md"), ("move", "proj")]
    _, theirs = _spaces(fs)
    assert not edited.open
    assert [p is held for p in fs.names.writing()] == [True]
    assert fs.names.pending("/team-x/proj/b.md") is held
    assert held.space is theirs and held.rel == "proj/b.md" and held.base == EMPTY


def test_a_save_the_server_refuses_fails_the_move_and_moves_nothing(tmp_path):
    """The rename answers the refusal, as within one space: an EXDEV would
    have the program copy the server's stale head and delete the edit's file."""
    client = FakeClient()
    client.saved = Refused(409, b'{"code": "changed", "message": "a.md was changed"}')
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3)], [DOCS])
    _edit(fs, "/personal/a.md")
    held = fs.names.pending("/personal/a.md")
    with pytest.raises(OSError) as raised:
        fs.rename("/personal/a.md", "/team-x/docs/a.md")
    assert raised.value.errno == client.saved.errno
    assert client.moves == [] and len(client.writes) == 1
    mine, theirs = _spaces(fs)
    assert mine.get("a.md").id == "a" and theirs.get("docs/a.md") is None
    # Refused and filed NOT SAVED by the server: the edit goes, as a save's does.
    assert not held.open and held.errno == client.saved.errno


def test_a_save_with_no_answer_fails_the_move_and_keeps_the_edit(tmp_path):
    client = FakeClient()
    client.saved = Refused(503, b"")
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3)], [DOCS])
    _edit(fs, "/personal/a.md")
    with pytest.raises(OSError) as raised:
        fs.rename("/personal/a.md", "/team-x/docs/a.md")
    assert raised.value.errno == errno.EAGAIN and client.moves == []
    mine, _ = _spaces(fs)
    assert mine.get("a.md").id == "a"
    assert fs.names.pending("/personal/a.md").unsaved


def test_a_file_too_large_for_one_save_is_copied_by_the_program(tmp_path):
    """Saved in parts, it takes minutes: the move does not wait for it."""
    client = FakeClient()
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3)], [DOCS])
    mine, _ = _spaces(fs)
    mine.limits = {"file_bytes": 4, "upload_bytes": 1 << 20}
    _edit(fs, "/personal/a.md", b"larger than four")
    _exdev(fs, client, "/personal/a.md", "/team-x/docs/a.md")
    assert client.writes == []


def test_a_file_with_a_save_unanswered_is_copied_by_the_program(tmp_path):
    """Its bytes may land after the move, at the path it left."""
    client = FakeClient()
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3)], [DOCS])
    _edit(fs, "/personal/a.md")
    held = fs.names.pending("/personal/a.md")
    held.sent = {"c" * 64}
    _exdev(fs, client, "/personal/a.md", "/team-x/docs/a.md")
    assert client.writes == []


@pytest.mark.parametrize("there", ["docs/a.md", "docs/A.md"], ids=["the name", "another case of it"])
def test_a_name_taken_in_the_destination_is_copied_over_by_the_program(tmp_path, there):
    client = FakeClient()
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3)], [DOCS, _entry("x", there, 4)])
    _exdev(fs, client, "/personal/a.md", "/team-x/docs/a.md")


def test_a_name_being_written_in_the_destination_is_copied_over_by_the_program(tmp_path):
    client = FakeClient()
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3)], [DOCS])
    fs.create("/team-x/docs/a.md", 0o644, os.O_WRONLY | os.O_CREAT)
    _exdev(fs, client, "/personal/a.md", "/team-x/docs/a.md")


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("/personal/.ignore", "/team-x/docs/x"),
        ("/personal/a.md", "/team-x/.ignore"),
        ("/personal", "/team-x/docs/personal"),
        ("/personal/a.md", "/team-x"),
    ],
    ids=["generated source", "generated destination", "a space's folder", "onto a space's folder"],
)
def test_generated_paths_and_space_folders_answer_exdev(tmp_path, old, new):
    client = FakeClient()
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3)], [DOCS])
    _exdev(fs, client, old, new)


def test_a_name_made_on_the_server_since_is_eexist_and_changes_nothing(tmp_path):
    client = FakeClient(Refused(409, b'{"code": "exists", "message": "docs/a.md already exists"}'))
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3)], [DOCS])
    with pytest.raises(OSError) as raised:
        fs.rename("/personal/a.md", "/team-x/docs/a.md")
    assert raised.value.errno == errno.EEXIST
    assert len(client.moves) == 1, "never sent again to replace"
    mine, theirs = _spaces(fs)
    assert mine.get("a.md").id == "a" and theirs.get("docs/a.md") is None


def test_a_server_with_no_such_move_answers_exdev(tmp_path):
    """Its 404 is no Drive refusal: nothing changed there, and the program
    copies and deletes as it did before there was such a move."""
    client = FakeClient(Refused(404, b'{"detail": "Not Found"}'))
    fs = _fs(tmp_path, client, [_entry("a", "a.md", 3)], [DOCS])
    with pytest.raises(OSError) as raised:
        fs.rename("/personal/a.md", "/team-x/docs/a.md")
    assert raised.value.errno == errno.EXDEV and len(client.moves) == 1
    mine, theirs = _spaces(fs)
    assert mine.get("a.md").id == "a" and theirs.get("docs/a.md") is None

