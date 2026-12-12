"""Live progress: a job's code appends snapshots to its progress file, and the
computer's follower reads every followed file, by a held read that returns
at most once a tick while any file holds more, or by one ``tail -F`` stream.
The shell side runs against every local shell ``_shells()`` finds, as the job
layer's own tests do."""

from __future__ import annotations

import asyncio
import json
import os
import shlex
import shutil
import sys
import time

import pytest

from harness.core.sandbox.jobs import job_progress, progress, protocol
from harness.core.sandbox.jobs import runner as jobs
from harness.core.sandbox.jobs.job_progress import PROGRESS_FILE_ENV
from harness.core.sandbox.jobs.progress import (
    MAX_SLOTS,
    ProgressCursor,
    ProgressFrom,
    ProgressRead,
    TailSplit,
)
from harness.core.sandbox.runtime import ExecResult
from tests.unit.core.sandbox.test_job_progress_writer import hold_writer
from tests.unit.core.sandbox.test_jobs import _PATH, Computer, Shell, _shells


def _needs_bash() -> None:
    """The job wrapper and a computer's teardown run bash, whatever shell
    reads: only the tests that need neither run without it."""
    if shutil.which("bash", path=_PATH) is None:
        pytest.skip("the job wrapper needs bash")


@pytest.fixture
def computer(tmp_path):
    _needs_bash()
    c = Computer(tmp_path)
    yield c
    c.stop_all()


@pytest.fixture(params=_shells(), ids=lambda p: os.path.basename(p))
def shell(request):
    _needs_bash()
    return Shell(request.param)


def _progressing(computer: Computer, command: str) -> jobs.JobSpec:
    spec = computer.spec(command)
    env = {**spec.env, PROGRESS_FILE_ENV: _file(spec.ref)}
    return jobs.JobSpec(ref=spec.ref, command=spec.command, env=env, dirs=spec.dirs)


def _file(ref: jobs.JobRef) -> str:
    return f"{ref.state_dir}/{protocol.PROGRESS_FILE}"


def _read(text: str, start: int = 0, inode: int = 7) -> ProgressRead:
    return ProgressRead(text, start, start + len(text.encode()), inode)


def parse_line(line: str) -> dict | None:
    """A line's record as the wire carries it: the fields it gave, no other."""
    record = progress.parse_line(line)
    return None if record is None else record.wire()


def _dumped(records) -> list[dict]:
    return [r.wire() for r in records]


# -- Parsing ------------------------------------------------------------------


def test_shorthand_lines_read_as_the_base_kind():
    assert parse_line("3/20 fetching AAPL") == {
        "kind": "progress", "id": "", "done": 3, "total": 20, "message": "fetching AAPL"
    }
    assert parse_line("45.5% half way") == {
        "kind": "progress", "id": "", "percent": 45.5, "message": "half way"
    }
    assert parse_line("compiling") == {"kind": "progress", "id": "", "message": "compiling"}
    assert parse_line("[dl] 3/20 AAPL") == {
        "kind": "progress", "id": "dl", "done": 3, "total": 20, "message": "AAPL"
    }
    assert parse_line("[train] 40% epoch 2") == {
        "kind": "progress", "id": "train", "percent": 40, "message": "epoch 2"
    }
    assert parse_line("[x.y:z-1] waiting") == {
        "kind": "progress", "id": "x.y:z-1", "message": "waiting"
    }
    # Not an id: a slash is outside the id's alphabet.
    assert parse_line("[1/3] Loading") == {
        "kind": "progress", "id": "", "message": "[1/3] Loading"
    }
    assert parse_line("[1,2]") == {"kind": "progress", "id": "", "message": "[1,2]"}
    assert parse_line("   ") is None


def test_json_keeps_only_the_protocols_fields_checked():
    line = json.dumps({
        "kind": "demo.backtest", "id": "bt", "label": "Backtest", "done": 3.0, "total": 9,
        "state": "done", "data": {"nav": [1, 2]}, "extra": 1, "html": "<b>",
    })
    assert parse_line(line) == {
        "kind": "demo.backtest", "id": "bt", "label": "Backtest", "done": 3, "total": 9,
        "state": "done", "data": {"nav": [1, 2]},
    }
    # Booleans, non-finite and huge numbers, an unknown state and a non-object
    # data go; the line stays.
    assert parse_line(
        '{"done": true, "total": NaN, "percent": 1e999, "state": "won", "data": [1]}'
    ) == {"kind": "progress", "id": ""}
    assert parse_line('{"done": ' + "9" * 400 + "}") == {"kind": "progress", "id": ""}
    # An integer id is its text.
    assert parse_line('{"id": 4, "done": 1}') == {"kind": "progress", "id": "4", "done": 1}


def test_lines_that_cannot_name_a_slot_are_dropped():
    assert parse_line('{"kind": "Demo.Bad"}') is None
    assert parse_line('{"kind": "a.b.c"}') is None
    assert parse_line('{"kind": ""}') is None
    assert parse_line('{"id": "has space"}') is None
    assert parse_line('{"id": "' + "x" * 65 + '"}') is None
    assert parse_line("{broken") is None
    assert parse_line("x" * (8 * 1024 + 1)) is None
    assert parse_line("é" * (4 * 1024 + 1)) is None  # bytes, not characters


def test_oversized_data_is_dropped_and_the_generic_fields_kept():
    big = {"nav": [123456] * 700}  # over 4 KB, the line under 8 KB
    assert parse_line(json.dumps({"done": 1, "data": big})) == {
        "kind": "progress", "id": "", "done": 1
    }


def test_text_is_stripped_of_controls_and_direction_overrides_and_cut():
    raw = "a\tb\x00c\x1b[31md\x7fe\x85f‮g⁦h‏i"
    assert parse_line(json.dumps({"message": raw, "label": "L" * 300})) == {
        "kind": "progress", "id": "", "label": "L" * 200, "message": "a bc[31mdefghi"
    }
    # Nothing left is no field.
    assert parse_line(json.dumps({"label": "‮\x00"})) == {"kind": "progress", "id": ""}


def test_invisible_and_line_breaking_characters_are_stripped():
    hidden = "a\u061cb\u2028c\u2029d\u200be\u200cf\u200dg\u2060h\u2064i\ufeffj"
    assert parse_line(json.dumps({"message": hidden})) == {
        "kind": "progress", "id": "", "message": "abcdefghij"
    }


def test_a_lone_surrogate_never_reaches_a_record():
    # A JSON escape can name half a pair, which no UTF-8 holds: the snapshot
    # would store it and the progress read fail to encode it, for every job
    # of the thread. A whole pair is one character, and stays.
    line = '{"label": "a\\ud800b", "message": "\\udc00", "data": {"k": "\\udfff"}}'
    assert parse_line(line) == {"kind": "progress", "id": "", "label": "ab"}
    whole = '{"label": "\\ud83d\\ude00", "data": {"k": "\\ud83d\\ude00"}}'
    assert parse_line(whole) == {
        "kind": "progress", "id": "", "label": "\U0001F600", "data": {"k": "\U0001F600"}
    }
    json.dumps(parse_line(line), ensure_ascii=False).encode()


def test_any_real_number_is_a_number():
    from fractions import Fraction

    record = progress._checked({"done": Fraction(1, 2), "total": Fraction(4, 2)})
    assert (record.done, record.total) == (0.5, 2)


# -- The cursor ---------------------------------------------------------------


def test_the_cursor_coalesces_by_slot_and_waits_for_a_whole_line():
    cursor = ProgressCursor()
    text = "1/3\n2/3\n" + '{"id":"b","percent":5}\n' + "3/3\n" + '{"id":"b","perc'
    records = cursor.take(_read(text)).records
    # Each slot's last record, in the order the slot first appeared.
    assert [(r.id, r.done, r.percent) for r in records] == [
        ("", 3, None), ("b", None, 5)
    ]
    assert cursor.asks == ProgressFrom(7, len(text) - len('{"id":"b","perc'), len(text))
    # No whole line: nothing moves.
    assert cursor.take(_read('ent":9', start=cursor.offset - 1)).records == []
    assert cursor.asks.offset == len(text) - len('{"id":"b","perc')


def test_slots_read_together_keep_the_order_the_file_opened_them_in():
    # A job joined at 3 s: its first read folds every line so far. The slot
    # whose line came first comes first, though its last line came later.
    lines = ["[download] 1/3 files", "[train] 10%", "[download] 2/3 files", "[train] 20%", "[download] 3/3 files"]
    for records in (
        ProgressCursor().take_lines(lines).records,
        ProgressCursor().take(_read("\n".join(lines) + "\n")).records,
    ):
        assert [(r.id, r.done, r.percent) for r in records] == [("download", 3, None), ("train", None, 20)]


def test_a_read_past_the_start_must_begin_on_a_newline():
    cursor = ProgressCursor(inode=7, offset=4)
    # From one byte early, on the newline that ends the line before.
    assert [r.done for r in cursor.take(_read("\n2/3\n", start=3)).records] == [2]
    # Anything else there is the tail of a line, dropped.
    cursor = ProgressCursor(inode=7, offset=4)
    assert [r.done for r in cursor.take(_read('ent":9}\n9/9\n', start=500)).records] == [9]


def test_the_cursor_takes_the_files_generation():
    cursor = ProgressCursor()
    cursor.take(_read("1/2\n", inode=11))
    assert cursor.asks == ProgressFrom(11, 4, 4)
    cursor.take(_read("2/2\n", inode=12))
    assert cursor.asks == ProgressFrom(12, 4, 4)


def test_a_new_generation_with_no_whole_line_is_read_again_from_its_start():
    cursor = ProgressCursor()
    cursor.take(_read("1/2\n2/2\n3/2\n", inode=11))
    assert cursor.offset == 12
    # A rotation renamed in a file whose only line is unfinished: nothing is
    # whole, and the next read starts where this one did, not at the old
    # file's offset.
    cursor.take(_read('{"done":', inode=12))
    assert cursor.asks == ProgressFrom(12, 0, 8)
    assert [r.done for r in cursor.take(_read('{"done":9}\n', inode=12)).records] == [9]


def test_slots_are_capped_and_a_new_one_evicts_the_oldest_ended():
    cursor = ProgressCursor()
    for i in range(MAX_SLOTS):
        state = ',"state":"done"' if i in (5, 3) else ""
        cursor.take(_read(f'{{"id":"s{i}"{state}}}\n'))
    # Full: an ended slot makes room, the oldest first, and is named.
    taken = cursor.take(_read('{"id":"new1"}\n'))
    assert [r.id for r in taken.records] == ["new1"]
    assert taken.removed == [("progress", "s3")]
    ids = {slot_id for _, slot_id in cursor._slots}
    assert "s3" not in ids and "s5" in ids and len(ids) == MAX_SLOTS
    assert cursor.take(_read('{"id":"new2"}\n')).removed == [("progress", "s5")]
    # None ended: the new slot's line is dropped, the known ones still read.
    taken = cursor.take(_read('{"id":"new3"}\n{"id":"s0","done":1}\n'))
    assert _dumped(taken.records) == [{"kind": "progress", "id": "s0", "done": 1}]
    assert taken.removed == []


def test_the_oldest_ended_is_the_one_whose_last_line_came_first():
    # Ended in one read, s9 before s2: s9 goes first, whatever the names.
    def ended() -> ProgressCursor:
        cursor = ProgressCursor()
        cursor.take_lines([f'{{"id":"s{i}"}}' for i in range(MAX_SLOTS)])
        cursor.take_lines(['{"id":"s9","state":"done"}', '{"id":"s2","state":"done"}'])
        return cursor

    assert ended().take_lines(['{"id":"new"}']).removed == [("progress", "s9")]
    # An end written again is read again: it is s2 that goes now.
    cursor = ended()
    cursor.take_lines(['{"id":"s9","state":"done"}'])
    assert cursor.take_lines(['{"id":"new"}']).removed == [("progress", "s2")]


def test_a_seeded_cursor_admits_as_the_slots_it_was_given_leave_room():
    # Sixteen running slots shown downstream, none of them in what this
    # cursor reads: a new slot is turned away, and one of theirs still ends.
    cursor = ProgressCursor()
    cursor.take_lines(['{"id":"mine"}'])
    cursor.seed([protocol.ProgressRecord(id=f"s{i}") for i in range(MAX_SLOTS)])
    taken = cursor.take_lines(['{"id":"new"}', '{"id":"s3","state":"done"}'])
    assert [r.id for r in taken.records] == ["s3"] and taken.removed == []
    # Ended, it is the room the next new slot takes.
    assert cursor.take_lines(['{"id":"new"}']).removed == [("progress", "s3")]


def test_a_replay_over_the_slots_shown_keeps_a_held_slot_the_one_it_was():
    # Fifteen slots run and b, which ended, evicted a. A reader starting over
    # holds what is shown, b among it, and reads a then b again from the
    # file: a evicts b, and b's own line a. A replay ends with b the slot it
    # was, not a replacement; a live read of the same lines is one.
    shown = [protocol.ProgressRecord(id=f"r{i}") for i in range(MAX_SLOTS - 1)]
    shown.append(protocol.ProgressRecord(id="b", state="done"))
    lines = ['{"id":"a","state":"done"}', '{"id":"b","state":"done"}']
    replay = ProgressCursor()
    replay.seed(shown)
    taken = replay.take_lines(lines, replay=True)
    assert [r.id for r in taken.records] == ["b"] and ("progress", "b") not in taken.removed
    live = ProgressCursor()
    live.seed(shown)
    assert ("progress", "b") in live.take_lines(lines).removed


def test_a_replay_names_a_slot_opened_again_since_the_slots_shown_as_a_replacement():
    # As above, but what is shown is from before the stream dropped: b had
    # ended with data. Meanwhile a ended and evicted b, and b was opened
    # again with none. The backlog ends on a b that is not the one shown, so
    # it goes as a new slot, which keeps none of the old b's data.
    shown = [protocol.ProgressRecord(id=f"r{i}") for i in range(MAX_SLOTS - 1)]
    shown.append(protocol.ProgressRecord(id="b", state="done", data={"v": [1]}))
    lines = ['{"id":"a","state":"done"}', '{"id":"b","done":1}']
    replay = ProgressCursor()
    replay.seed(shown)
    taken = replay.take_lines(lines, replay=True)
    assert [r.wire() for r in taken.records] == [{"kind": "progress", "id": "b", "done": 1}]
    assert ("progress", "b") in taken.removed
    # The shown b among the backlog after its eviction is the same b, opened
    # again before the slots were shown, updated since.
    replay = ProgressCursor()
    replay.seed([*shown[:-1], protocol.ProgressRecord(id="b", done=1, state="done")])
    taken = replay.take_lines(
        [
            '{"id":"a","state":"done"}',
            '{"id":"b","done":1,"state":"done"}',
            '{"id":"b","done":2,"state":"done"}',
        ],
        replay=True,
    )
    assert [r.done for r in taken.records] == [2] and ("progress", "b") not in taken.removed


def test_a_slot_evicted_within_one_read_is_named_not_handed_on():
    # Seventeen slots, each done, in one read: the first is evicted for the
    # last. Its end is gone with it; it is named, so a reader downstream
    # that still holds it frees the same room before the last slot asks.
    cursor = ProgressCursor()
    text = "".join(f'{{"id":"s{i}","state":"done"}}\n' for i in range(MAX_SLOTS + 1))
    taken = cursor.take(_read(text))
    assert [r.id for r in taken.records] == [f"s{i}" for i in range(1, MAX_SLOTS + 1)]
    assert taken.removed == [("progress", "s0")]
    assert len(cursor._slots) == MAX_SLOTS and ("progress", "s0") not in cursor._slots


def test_a_slot_folded_in_one_read_keeps_its_last_data():
    # Every reader downstream keeps a slot's last data when a line has none:
    # folding the line with data away must not lose it.
    lines = [
        '{"kind":"demo.bt","id":"x","data":{"rows":3},"done":1}',
        '{"kind":"demo.bt","id":"x","done":2}',
        '{"kind":"demo.bt","id":"y","data":{"rows":1}}',
        '{"kind":"demo.bt","id":"y","data":{"rows":2}}',
        '{"kind":"demo.bt","id":"y","done":5}',
    ]
    for records in (
        ProgressCursor().take_lines(lines).records,
        ProgressCursor().take(_read("\n".join(lines) + "\n")).records,
    ):
        assert _dumped(records) == [
            {"kind": "demo.bt", "id": "x", "done": 2, "data": {"rows": 3}},
            {"kind": "demo.bt", "id": "y", "done": 5, "data": {"rows": 2}},
        ]


def test_a_slot_evicted_and_opened_again_in_one_read_keeps_no_old_data():
    cursor = ProgressCursor()
    full = "".join(f'{{"id":"s{i}","state":"done"}}\n' for i in range(1, MAX_SLOTS))
    cursor.take(_read('{"id":"s0","state":"done","data":{"old":1}}\n' + full))
    # One read evicts s0 for a new slot, then opens s0 again in another's room.
    text = '{"id":"new"}\n{"id":"s0","done":1}\n'
    taken = cursor.take(_read(text, start=0, inode=8))
    records = {r.id: r for r in taken.records}
    assert records["s0"].data is None and records["s0"].done == 1
    assert taken.removed == [("progress", "s0"), ("progress", "s1")]


def test_a_slot_opened_again_in_one_read_is_placed_where_it_came_back():
    # Sixteen running; one read ends s0, opens new in its room, ends s1 and
    # opens s0 again in s1's: s0 is a new slot, after new, and both evicted
    # slots are named, so a reader downstream frees s0's room before new.
    cursor = ProgressCursor()
    cursor.take(_read("".join(f'{{"id":"s{i}"}}\n' for i in range(MAX_SLOTS))))
    lines = ['{"id":"s0","state":"done"}', '{"id":"new"}', '{"id":"s1","state":"done"}', '{"id":"s0","done":1}']
    start = cursor.offset - 1
    taken = cursor.take(_read("\n" + "\n".join(lines) + "\n", start=start))
    assert [(r.id, r.done) for r in taken.records] == [("new", None), ("s0", 1)]
    assert taken.removed == [("progress", "s0"), ("progress", "s1")]
    assert {slot_id for _, slot_id in cursor._slots} == {"new", "s0", *(f"s{i}" for i in range(2, MAX_SLOTS))}


def test_a_read_that_ends_inside_a_character_keeps_its_place_after_the_last_line():
    # The read caught the first byte of "é" (two bytes), which came decoded
    # as U+FFFD, three. The place is past "ok\n" all the same, so the read
    # that follows, one byte early as ever, never takes "ok" as written again.
    cursor = ProgressCursor()
    cursor.take(ProgressRead("ok\n[b] �", 0, 8, 7))
    assert cursor.offset == 3
    after = ProgressRead("\n[b] é\n", 2, 10, 7)
    assert cursor.continues(after)
    assert [r.message for r in cursor.take(after).records] == ["é"]


def test_a_read_continues_only_on_the_same_file_from_where_it_was():
    cursor = ProgressCursor()
    first = _read("1/2\n", inode=11)
    assert not cursor.continues(first)
    cursor.take(first)
    assert cursor.continues(_read("\n2/2\n", start=3, inode=11))
    # The newest bytes of a file that grew past a read's cap: still on.
    assert cursor.continues(_read("\n2/2\n", start=900, inode=11))
    # Renamed in by a rotation, or cut and read from its start: over.
    assert not cursor.continues(_read("1/2\n", inode=12))
    cursor.take(_read("\n2/2\n3/2\n", start=3, inode=11))
    assert not cursor.continues(_read("1/2\n", start=0, inode=11))


# -- The reply ----------------------------------------------------------------


def test_a_read_names_each_job_that_gained():
    stdout = "\nn J bg-1\n\nn P 99 8 3\n\n3/3\n\nn E\n\nn J bg-2\n\nn Z\n"
    reads = progress.parse_progress_reply(ExecResult(stdout, "", 0), "n")
    assert reads == {"bg-1": ProgressRead("\n3/3\n", 3, 8, 99)}
    with pytest.raises(protocol.JobReplyError):
        progress.parse_progress_reply(ExecResult("killed", "", 137), "n")


def test_a_read_cut_short_moves_no_cursor():
    # The file was 12 bytes at the ``ls`` and cut to 4 before the ``tail``:
    # the section carries less than it says. Taken, the cursor would stand at
    # 12, and the file grown back to 12 bytes would never be read again.
    stdout = "\nn J bg-1\n\nn P 99 12 0\n1/3\n\nn E\n\nn Z\n"
    assert progress.parse_progress_reply(ExecResult(stdout, "", 0), "n") == {}
    cursor = ProgressCursor()
    assert cursor.asks == ProgressFrom(None, 0, 0)
    whole = "\nn J bg-1\n\nn P 99 12 0\n1/3\n2/3\n3/3\n\nn E\n\nn Z\n"
    read = progress.parse_progress_reply(ExecResult(whole, "", 0), "n")["bg-1"]
    assert [r.done for r in cursor.take(read).records] == [3]
    # A byte that is not UTF-8 reads as U+FFFD and never measures short.
    odd = "\nn J bg-1\n\nn P 99 5 0\n�1/3\n\nn E\n\nn Z\n"
    assert set(progress.parse_progress_reply(ExecResult(odd, "", 0), "n")) == {"bg-1"}


# -- The stream splitter ------------------------------------------------------


def _feed(split: TailSplit, lines) -> list:
    out = []
    for line in lines:
        out += split.feed(f"{line}\n".encode())
    return out + split.flush()


def _split(lines, paths=("/a/progress", "/b/progress"), sizes=(10, 10)):
    split = TailSplit("n", list(paths))
    pre = [*(f"n S {i} {z}" for i, z in enumerate(sizes)), "n B"]
    return [(p.index, p.line) for p in _feed(split, [*pre, *lines])]


def test_the_splitter_attributes_lines_by_header():
    assert _split([
        "==> /a/progress <==", "1/3", "",
        "==> /b/progress <==", "[x] 5%", "",
        "==> /dev/null <==", "",
        "==> /a/progress <==", "2/3",
    ]) == [(0, "1/3"), (1, "[x] 5%"), (0, "2/3")]


def test_the_splitter_marks_what_each_file_held_when_the_stream_began():
    # a held two 4-byte lines, b one: their lines are backlog, a's third
    # (written since) is live, so a reader shows a's backlog as one read.
    split = TailSplit("n", ["/a/progress", "/b/progress"])
    _feed(split, ("n S 0 8", "n S 1 4", "n B"))
    marks = []
    for line in ["==> /a/progress <==", "1/3", "2/3", "", "==> /b/progress <==", "7/9",
                 "", "==> /a/progress <==", "3/3"]:
        for got in split.feed(f"{line}\n".encode()):
            marks.append((got.line, got.backlog, split.in_backlog(got.index)))
    for got in split.flush():
        marks.append((got.line, got.backlog, split.in_backlog(got.index)))
    assert marks == [
        ("1/3", True, True), ("2/3", True, False), ("7/9", True, False), ("3/3", False, False),
    ]


def test_the_splitter_drops_a_tail_and_joins_a_line_cut_by_a_header():
    # A file larger than the stream starts with begins inside a line, and so
    # may one a line short of it, which can grow past it before tail opens it.
    for size in (progress.PROGRESS_READ_MAX + 5, progress.PROGRESS_READ_MAX - 10):
        assert _split(
            ["==> /a/progress <==", "art of a line", "1/3", "", "==> /b/progress <==", "7/9"],
            sizes=(size, 10),
        ) == [(0, "1/3"), (1, "7/9")]
    # A header right after a line, with no blank between, ended that file
    # inside a line: its rest comes after the file's next header, and the
    # two are one line, never two.
    assert _split([
        "==> /a/progress <==", '{"done":', "==> /b/progress <==", "7/9", "",
        "==> /a/progress <==", '1}', "2/3",
    ]) == [(1, "7/9"), (0, '{"done":1}'), (0, "2/3")]


def test_a_file_within_a_line_of_the_window_keeps_its_own_first_line():
    # 60 KB fits the tail's 64 KB, but may grow past it before the tail
    # opens it: the S line's checksum of the file's first line says whether
    # the first line the tail sends is that one, whole, or a line's tail.
    size = progress.PROGRESS_READ_MAX - 4096
    first = b"[only] 1/1 the first line\n"
    head = f"{progress.cksum(first)} {len(first)}"

    def split(line):
        split = TailSplit("n", ["/a/progress"])
        pre = [f"n S 0 {size} {head}", "n B", "==> /a/progress <==", line, "[dl] 2/9"]
        return [p.line for p in _feed(split, pre)]

    assert split("[only] 1/1 the first line") == ["[only] 1/1 the first line", "[dl] 2/9"]
    assert split("1/1 the first line") == ["[dl] 2/9"]
    # No checksum (an older script, or no cksum on the computer): dropped.
    bare = TailSplit("n", ["/a/progress"])
    pre = [f"n S 0 {size}", "n B", "==> /a/progress <==", "[only] 1/1 the first line", "[dl] 2/9"]
    assert [p.line for p in _feed(bare, pre)] == ["[dl] 2/9"]


def test_a_first_line_unfinished_when_the_stream_began_is_kept_once_finished():
    # The file held only the start of its first line, which the S line's
    # checksum names as it was then, with no newline. The rest is written
    # after the tail opened it: the whole line is that one, finished. A
    # fragment of a later line is still no first line.
    first = b"[a] 1/2"
    head = f"{progress.cksum(first)} {len(first)}"

    def split(*parts):
        split = TailSplit("n", ["/a/progress"])
        out = _feed(split, [f"n S 0 {len(first)} {head}", "n B"])
        for part in parts:
            out += split.feed(part)
        return [p.line for p in out + split.flush()]

    # Under a header of its own, or straight on.
    assert split(
        b"==> /a/progress <==\n[a] 1/2\n", b"==> /a/progress <==\n ready\n[dl] 2/9\n"
    ) == ["[a] 1/2 ready", "[dl] 2/9"]
    assert split(b"==> /a/progress <==\n[a] 1/2", b" ready\n[dl] 2/9\n") == [
        "[a] 1/2 ready", "[dl] 2/9"
    ]
    assert split(b"==> /a/progress <==\n1/2 ready\n[dl] 2/9\n") == ["[dl] 2/9"]


@pytest.mark.parametrize("size", [10, 50 * 1024], ids=["small", "50KB"])
def test_a_small_file_that_outgrew_the_window_before_the_tail_opened_drops_its_partial_line(size):
    # The sizes are all read before the tail opens any file, so even a small
    # file can grow past the tail's start meanwhile: its first line is kept
    # only when it is the one the S line's checksum names.
    first = b"[only] 1/1 the first line\n"
    head = f"{progress.cksum(first)} {len(first)}"

    def split(line):
        split = TailSplit("n", ["/a/progress"])
        pre = [f"n S 0 {size} {head}", "n B", "==> /a/progress <==", line, "[dl] 2/9"]
        return [p.line for p in _feed(split, pre)]

    assert split("[only] 1/1 the first line") == ["[only] 1/1 the first line", "[dl] 2/9"]
    assert split("e first line") == ["[dl] 2/9"]
    # No checksum (no cksum on the computer): kept, on the guess it fit.
    bare = TailSplit("n", ["/a/progress"])
    pre = [f"n S 0 {size}", "n B", "==> /a/progress <==", "[only] 1/1 the first line"]
    assert [p.line for p in _feed(bare, pre)] == ["[only] 1/1 the first line"]


def test_the_stream_names_every_fitting_files_first_line_by_its_checksum():
    script = progress.progress_stream_script(["/s/a"], "n", life_s=60)
    assert f"[ $z -gt 0 ] && [ $z -le {progress.PROGRESS_READ_MAX + 1} ]" in script


def test_the_stream_discards_what_tail_says_about_its_files():
    # Nothing reads the stream's stderr, so what tail writes there when a job
    # cuts or replaces its file would pile up in the server until the stream
    # fails.
    script = progress.progress_stream_script(["/s/a"], "n", life_s=60)
    assert script.rstrip().endswith('-F "$@" /dev/null 2>/dev/null')


def test_a_character_tail_cut_between_files_reads_whole():
    # tail switched files after the first byte of "é" and came back for the
    # second: the two parts are one line, and one character.
    split = TailSplit("n", ["/a/progress", "/b/progress"])
    _feed(split, ("n S 0 0", "n S 1 0", "n B"))
    out = split.feed(
        b"==> /a/progress <==\n[b] caf\xc3\n==> /b/progress <==\n7/9\n\n"
        b"==> /a/progress <==\n\xa9 ok\n"
    )
    out += split.flush()
    assert [(p.index, p.line) for p in out] == [(1, "7/9"), (0, "[b] café ok")]


def test_cksum_is_posixs():
    assert progress.cksum(b"") == 4294967295
    assert progress.cksum(b"1/3 hello\n") == 1042061192
    assert progress.cksum(b"x" * 300) == 3786917833


def test_the_splitter_holds_the_last_line_until_it_is_known_whole():
    split = TailSplit("n", ["/a/progress", "/b/progress"])
    _feed(split, ("n S 0 0", "n S 1 0", "n B"))
    assert split.feed(b"==> /a/progress <==\n[dl] 3/2") == []
    # The newline arrives, but a header could still follow it.
    assert split.feed(b"\n") == [] and split.holding
    assert split.feed(b"==> /b/progress <==\n5%\n") == []
    # The quiet that follows a line says it was whole.
    assert [(p.index, p.line) for p in split.flush()] == [(1, "5%")]
    assert [(p.index, p.line) for p in split.feed(b"\n==> /a/progress <==\n0 done\n")] == []
    assert [(p.index, p.line) for p in split.flush()] == [(0, "[dl] 3/20 done")]


def test_the_splitter_never_keeps_an_overlong_line():
    split = TailSplit("n", ["/a/progress"])
    _feed(split, ("n S 0 0", "n B", "==> /a/progress <=="))
    out = []
    for _ in range(64):
        out += split.feed(b"y" * 65536)
        assert len(split._buffer) <= progress.LINE_MAX + 4096
    out += split.feed(b"\n1/3\n") + split.flush()
    assert [(p.index, p.line) for p in out] == [(0, "1/3")]


def test_a_forged_header_names_only_a_followed_file():
    assert _split([
        "==> /a/progress <==", "==> /etc/passwd <==", "1/3",
    ]) == [(0, "==> /etc/passwd <=="), (0, "1/3")]
    # Nothing before the first header, and nothing before the sizes end.
    split = TailSplit("n", ["/a/progress"])
    assert split.feed(b"1/3\n") == [] and not split.started


# -- Against a shell ----------------------------------------------------------


async def _held(shell, computer: Computer) -> jobs.JobRef:
    """A job that runs, writes nothing, and waits to be stopped."""
    spec = _progressing(computer, "sleep 60")
    outcome = await jobs.run_job(shell, spec, 0)
    assert isinstance(outcome, jobs.Running)
    return spec.ref


async def _held_read(shell, ref, cursor: ProgressCursor, *, hold_s=5, tick_s=1):
    began = time.monotonic()
    reads = await jobs.read_progress(shell, [(ref, cursor.asks)], hold_s=hold_s, tick_s=tick_s)
    return reads.get(ref.command_id), time.monotonic() - began


def _logging_sleeps(shell, log, *, real: bool = True):
    """The shell, its ``sleep`` a function that logs what it was asked
    (and, ``real``, sleeps it): what a read waited is counted in sleeps,
    never measured against a clock a busy machine stretches."""
    sleep = 'command sleep "$1"; ' if real else ""
    fake = f'sleep() {{ echo "$1" >> {shlex.quote(str(log))}; {sleep}}}\n'

    async def exec_fn(script: str, timeout: int) -> ExecResult:
        return await shell(fake + script, timeout)

    return exec_fn


def _slept(log) -> list[str]:
    return log.read_text().split() if log.exists() else []


@pytest.mark.asyncio
async def test_a_held_read_returns_at_its_tick_once_a_file_holds_more(shell, computer, tmp_path):
    ref = await _held(shell, computer)
    cursor = ProgressCursor()
    # Nothing written: the read runs out, and reports nothing.
    read, took = await _held_read(shell, ref, cursor, hold_s=1)
    assert read is None and took >= 0.9
    with open(_file(ref), "a") as f:
        f.write("1/3 first\n2/3 second\n")
    # At once, with no hold: the shell never sleeps.
    unheld = tmp_path / "unheld"
    read, _ = await asyncio.wait_for(
        _held_read(_logging_sleeps(shell, unheld, real=False), ref, cursor, hold_s=0), 30
    )
    assert _slept(unheld) == []
    assert read.start == 0 and read.text == "1/3 first\n2/3 second\n"
    assert read.inode == os.stat(_file(ref)).st_ino
    assert [r.done for r in cursor.take(read).records] == [2]
    # Read to the end: the next read waits it out.
    read, took = await _held_read(shell, ref, cursor, hold_s=1)
    assert read is None and took >= 0.9
    # More, written during a hold: read from one byte early, the newline,
    # at the tick after the write rather than the hold's end.
    held = tmp_path / "held"
    task = asyncio.ensure_future(
        _held_read(_logging_sleeps(shell, held), ref, cursor, hold_s=10)
    )
    async with asyncio.timeout(30):
        while not _slept(held):
            await asyncio.sleep(0.02)
    with open(_file(ref), "a") as f:
        f.write("[dl] 3/3 last\n")
    read, took = await asyncio.wait_for(task, 30)
    assert took >= 0.9 and len(_slept(held)) < 10, _slept(held)
    assert read.text == "\n[dl] 3/3 last\n" and read.start == cursor.offset - 1
    assert _dumped(cursor.take(read).records) == [
        {"kind": "progress", "id": "dl", "done": 3, "total": 3, "message": "last"}
    ]


@pytest.mark.asyncio
async def test_a_held_read_looks_once_a_tick_not_before(shell, computer, tmp_path):
    ref = await _held(shell, computer)
    with open(_file(ref), "a") as f:
        f.write("1/2\n")
    log = tmp_path / "slept"
    read, took = await asyncio.wait_for(
        _held_read(_logging_sleeps(shell, log), ref, ProgressCursor(), hold_s=10, tick_s=2), 30
    )
    # One tick's sleep, then the look that finds the line.
    assert read is not None and took >= 1.9 and _slept(log) == ["2"], (took, _slept(log))


@pytest.mark.asyncio
async def test_a_tick_past_the_hold_is_waited_out_before_the_exec(
    shell, computer, monkeypatch, tmp_path
):
    # The exec's deadline is its hold and a margin: a tick longer than that
    # cannot be slept in the shell, so it is waited out here, then read.
    monkeypatch.setattr(jobs, "EXEC_MARGIN_S", 1)
    ref = await _held(shell, computer)
    with open(_file(ref), "a") as f:
        f.write("1/2\n")
    waited: list[float] = []
    sleep = asyncio.sleep

    async def counted(delay, *args, **kwargs):
        waited.append(delay)
        return await sleep(delay, *args, **kwargs)

    log = tmp_path / "slept"
    monkeypatch.setattr(jobs.asyncio, "sleep", counted)
    try:
        read, took = await asyncio.wait_for(
            _held_read(_logging_sleeps(shell, log), ref, ProgressCursor(), hold_s=1, tick_s=3),
            30,
        )
    finally:
        monkeypatch.setattr(jobs.asyncio, "sleep", sleep)
    # The tick waited out once here, and the exec then reads at once.
    assert read is not None and took >= 2.9, took
    assert waited.count(3) == 1 and _slept(log) == [], (waited, _slept(log))


@pytest.mark.asyncio
async def test_a_held_read_never_sleeps_past_its_hold(shell, computer, tmp_path):
    # A hold that is no whole number of ticks ends at the hold, not the tick
    # after it, so the exec's deadline still covers it. The shell's sleep is
    # a function that logs what it was asked, so no clock is measured.
    ref = await _held(shell, computer)
    log = tmp_path / "slept"
    fake = f'sleep() {{ echo "$1" >> {shlex.quote(str(log))}; }}\n'

    async def exec_fn(script: str, timeout: int) -> ExecResult:
        return await shell(fake + script, timeout)

    reads = await asyncio.wait_for(
        jobs.read_progress(exec_fn, [(ref, ProgressFrom())], hold_s=3, tick_s=2), 30
    )
    assert reads == {}
    assert log.read_text().split() == ["2", "1"]


@pytest.mark.asyncio
async def test_one_read_covers_every_job_and_names_those_that_gained(shell, computer):
    a, b = await _held(shell, computer), await _held(shell, computer)
    with open(_file(b), "a") as f:
        f.write("[b] 1/2\n")
    reads = await jobs.read_progress(shell, [(a, ProgressFrom()), (b, ProgressFrom())], hold_s=5)
    assert set(reads) == {b.command_id} and shell.calls == 3


@pytest.mark.asyncio
async def test_a_partial_line_is_read_whole_next_time(shell, computer):
    ref = await _held(shell, computer)
    cursor = ProgressCursor()
    with open(_file(ref), "a") as f:
        f.write('1/4\n{"id":"a","do')
    read, _ = await _held_read(shell, ref, cursor, hold_s=0)
    assert [r.done for r in cursor.take(read).records] == [1]
    assert cursor.offset == 4
    with open(_file(ref), "a") as f:
        f.write('ne":2}\n')
    read, _ = await _held_read(shell, ref, cursor, hold_s=0)
    assert _dumped(cursor.take(read).records) == [{"kind": "progress", "id": "a", "done": 2}]


@pytest.mark.asyncio
async def test_a_truncated_file_is_read_from_its_start(shell, computer):
    ref = await _held(shell, computer)
    cursor = ProgressCursor()
    with open(_file(ref), "a") as f:
        f.write("1/9 one\n2/9 two\n3/9 three\n")
    read, _ = await _held_read(shell, ref, cursor, hold_s=0)
    cursor.take(read)
    inode = cursor.inode
    # Cut in place, same inode, shorter than the offset.
    with open(_file(ref), "w") as f:
        f.write("4/9\n")
    assert os.stat(_file(ref)).st_ino == inode
    read, _ = await _held_read(shell, ref, cursor)
    assert read.start == 0 and read.text == "4/9\n"
    assert [r.done for r in cursor.take(read).records] == [4]


@pytest.mark.asyncio
async def test_a_replaced_file_is_a_new_generation_read_from_its_start(shell, computer):
    ref = await _held(shell, computer)
    cursor = ProgressCursor()
    with open(_file(ref), "a") as f:
        f.write("1/9\n")
    read, _ = await _held_read(shell, ref, cursor, hold_s=0)
    cursor.take(read)
    # A rewrite renamed into place, longer than the offset.
    tmp = _file(ref) + ".tmp"
    with open(tmp, "w") as f:
        f.write("[a] 5/9\n[b] 6/9\n")
    os.replace(tmp, _file(ref))
    read, _ = await _held_read(shell, ref, cursor)
    assert read.start == 0
    assert [(r.id, r.done) for r in cursor.take(read).records] == [("a", 5), ("b", 6)]
    assert cursor.inode == os.stat(_file(ref)).st_ino


@pytest.mark.asyncio
async def test_a_rewrite_in_place_never_surfaces_a_partial_line(shell, computer):
    ref = await _held(shell, computer)
    cursor = ProgressCursor()
    with open(_file(ref), "a") as f:
        f.write("1/9\n2/9\n")
    read, _ = await _held_read(shell, ref, cursor, hold_s=0)
    cursor.take(read)
    assert cursor.offset == 8
    # Same inode, longer than the offset, with no line ending at it (as a
    # reused inode would be): the read from the offset lands mid-line.
    with open(_file(ref), "r+") as f:
        f.seek(0)
        f.write('{"id":"x","message":"abc"}\n7/9\n')
    read, _ = await _held_read(shell, ref, cursor)
    assert read.start == 7 and not read.text.startswith("\n")
    assert [r.done for r in cursor.take(read).records] == [7]


@pytest.mark.asyncio
async def test_a_read_carries_only_the_newest_bytes(shell, computer):
    ref = await _held(shell, computer)
    body = "".join(f"[s{i % 3}] {i}/5000 {'x' * 40}\n" for i in range(5000))
    with open(_file(ref), "w") as f:
        f.write(body)
    cursor = ProgressCursor()
    read, _ = await _held_read(shell, ref, cursor, hold_s=0)
    size = len(body.encode())
    assert read.size == size
    assert read.start == size - progress.PROGRESS_READ_MAX - 1
    assert len(read.text.encode()) == progress.PROGRESS_READ_MAX + 1
    assert sorted((r.id, r.done) for r in cursor.take(read).records) == [
        ("s0", 4998), ("s1", 4999), ("s2", 4997)
    ]
    assert cursor.offset == size


class _Tail:
    """``progress_stream_script`` run in a local shell, its stdout split."""

    def __init__(self, shell_path: str, refs: list[jobs.JobRef], life_s: int = 60) -> None:
        self.nonce = "n" + str(time.monotonic_ns())
        self.paths = [_file(r) for r in refs]
        self.script = progress.progress_stream_script(
            [r.state_dir for r in refs], self.nonce, life_s=life_s
        )
        self.shell_path = shell_path
        self.split = TailSplit(self.nonce, self.paths)
        self.cursors = [ProgressCursor() for _ in refs]
        self.seen: list[tuple[int, dict]] = []

    async def __aenter__(self) -> "_Tail":
        self.proc = await asyncio.create_subprocess_exec(
            self.shell_path, "-c", self.script,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
            env={"PATH": _PATH}, start_new_session=True,
        )
        self.reader = asyncio.ensure_future(self._read())
        return self

    async def _read(self) -> None:
        while True:
            try:
                chunk = await asyncio.wait_for(
                    self.proc.stdout.read(65536), 0.05 if self.split.holding else None
                )
            except TimeoutError:
                self._take(self.split.flush())
                continue
            if not chunk:
                return
            self._take(self.split.feed(chunk))

    def _take(self, pieces) -> None:
        for got in pieces:
            records = self.cursors[got.index].take_lines([got.line]).records
            self.seen.extend((got.index, r.wire()) for r in records)

    async def until(self, check, timeout: float = 10.0) -> None:
        deadline = time.monotonic() + timeout
        while not check():
            assert time.monotonic() < deadline, self.seen
            await asyncio.sleep(0.05)

    async def __aexit__(self, *exc) -> None:
        self.reader.cancel()
        try:
            os.killpg(self.proc.pid, 9)
        except (ProcessLookupError, PermissionError):
            # macOS answers EPERM for a group whose members all ended but are
            # not yet reaped, as a tail that ended itself leaves it.
            pass
        await self.proc.wait()


def _last(tail: "_Tail", index: int) -> dict:
    return next((r for i, r in reversed(tail.seen) if i == index), {})


@pytest.mark.asyncio
async def test_one_stream_follows_every_file_through_a_rotation(shell, computer):
    a, b = await _held(shell, computer), await _held(shell, computer)
    with open(_file(a), "a") as f:
        f.write("[a] 1/9 before\n")
    # b's file does not exist yet: the stream follows it once written.
    async with _Tail(shell.path, [a, b]) as tail:
        await tail.until(lambda: _last(tail, 0).get("message") == "before")
        began = time.monotonic()
        with open(_file(b), "a") as f:
            f.write("[b] 50% half\n")
        await tail.until(lambda: any(i == 1 for i, _ in tail.seen))
        latency = time.monotonic() - began
        # Two writers, interleaved.
        for i in range(2, 6):
            with open(_file(a), "a") as f:
                f.write(f"[a] {i}/9\n")
            with open(_file(b), "a") as f:
                f.write(f"[b] {i * 10}%\n")
        await tail.until(lambda: _last(tail, 0) == {"kind": "progress", "id": "a", "done": 5, "total": 9})
        await tail.until(lambda: _last(tail, 1) == {"kind": "progress", "id": "b", "percent": 50})
        # A rotation as job_progress makes one: a new file renamed in.
        tmp = _file(a) + ".tmp"
        with open(tmp, "w") as f:
            f.write("[a] 8/9 rotated\n")
        os.replace(tmp, _file(a))
        await tail.until(lambda: _last(tail, 0).get("message") == "rotated")
        with open(_file(a), "a") as f:
            f.write("[a] 9/9 after\n")
        await tail.until(lambda: _last(tail, 0).get("message") == "after")
    assert latency < 3, latency
    assert all(r["id"] == ("a" if i == 0 else "b") for i, r in tail.seen)


@pytest.mark.asyncio
async def test_a_stream_starts_from_each_files_newest_bytes(shell, computer):
    ref = await _held(shell, computer)
    lines = [f"[s{i % 2}] {i}/5000 {'x' * 40}\n" for i in range(5000)]
    body = "".join(lines)
    with open(_file(ref), "w") as f:
        f.write(body)
    # The first whole line read is the first that starts inside the window.
    window = len(body.encode()) - progress.PROGRESS_READ_MAX
    starts = [sum(len(line) for line in lines[:i]) for i in range(len(lines))]
    first = next(i for i, start in enumerate(starts) if start >= window)
    async with _Tail(shell.path, [ref]) as tail:
        await tail.until(lambda: {r["done"] for _, r in tail.seen} >= {4998, 4999})
    # Never a partial first line: every record is a whole one.
    assert all(r.get("total") == 5000 for _, r in tail.seen)
    # Nothing from before the window, and all of it from its first whole line.
    assert [r["done"] for _, r in tail.seen] == list(range(first, 5000))


@pytest.mark.asyncio
async def test_a_stream_keeps_the_first_line_of_a_file_inside_its_window(shell, computer):
    # 60 KB, inside the 64 KB the tail starts with: its first line is whole,
    # and the only line its slot has.
    ref = await _held(shell, computer)
    first = "[only] 1/1 written once\n"
    filler = "".join(f"[dl] {i}/2000 {'x' * 40}\n" for i in range(2000))
    body = (first + filler).encode()[: progress.PROGRESS_READ_MAX - 4096]
    body = body[: body.rindex(b"\n") + 1]
    assert progress.PROGRESS_READ_MAX - progress.LINE_MAX < len(body) <= progress.PROGRESS_READ_MAX
    with open(_file(ref), "wb") as f:
        f.write(body)
    async with _Tail(shell.path, [ref]) as tail:
        await tail.until(lambda: any(r["id"] == "dl" for _, r in tail.seen))
        await tail.until(lambda: any(r["id"] == "only" for _, r in tail.seen), timeout=2)


@pytest.mark.asyncio
@pytest.mark.parametrize("cut", [False, True], ids=["on-a-line", "inside-a-line"])
async def test_a_stream_keeps_a_whole_first_line_past_the_window_and_drops_a_cut_one(
    shell, computer, cut
):
    # Larger than the 64 KB the stream starts with, the window starting
    # exactly on the line of a slot that has no other: that line is whole
    # and goes. One byte more and the window starts inside it: its tail,
    # which would read as a message of the default slot, goes nowhere.
    ref = await _held(shell, computer)
    first = "[only] 1/1 written once\n"
    filler = "".join(f"[dl] {i}/2000 {'x' * 40}\n" for i in range(2000))
    size = progress.PROGRESS_READ_MAX + (1 if cut else 0)
    body = (first + filler).encode()[: size - 100]
    body = body[: body.rindex(b"\n") + 1]
    body += b"[dl] 1999/2000 " + b"y" * (size - len(body) - 16) + b"\n"
    assert len(body) == size
    with open(_file(ref), "wb") as f:
        f.write(b"abc\n" + body)
    async with _Tail(shell.path, [ref]) as tail:
        await tail.until(lambda: any(r.get("done") == 1999 for _, r in tail.seen))
        if not cut:
            await tail.until(lambda: any(r["id"] == "only" for _, r in tail.seen), timeout=2)
        else:
            await asyncio.sleep(0.2)
            assert not any(r["id"] in ("only", "") for _, r in tail.seen), tail.seen


@pytest.mark.asyncio
async def test_a_stream_ends_itself_after_its_life(shell, computer):
    ref = await _held(shell, computer)
    # Read back first, so a tail that never started cannot pass for one ended.
    with open(_file(ref), "a") as f:
        f.write("[w] 1/2 started\n")
    # The clock starts before the child can arm its watchdog.
    began = time.monotonic()
    async with _Tail(shell.path, [ref], life_s=1) as tail:
        # Read while it runs: a tail that printed it and quit would not be one
        # that ended itself after its life.
        await tail.until(lambda: _last(tail, 0).get("message") == "started")
        assert tail.proc.returncode is None
        await asyncio.wait_for(tail.proc.wait(), 15)
        assert time.monotonic() - began >= 1


@pytest.mark.asyncio
async def test_a_framed_stream_ends_its_own_tail(shell, computer):
    # Framed, the script runs inside ``( ... ) &``, where ``$$`` names the
    # shell around it: the watchdog must end the tail, or its pipe stays open.
    ref = await _held(shell, computer)
    with open(_file(ref), "a") as f:
        f.write("[w] 1/2 started\n")
    script = progress.progress_stream_script([ref.state_dir], "n", life_s=1)
    # Job control, where the shell allows it (zsh refuses it without a
    # terminal, and would quit at a bare ``set -m``), puts the framed script
    # in a group of its own, which the cleanup ends too: killing the outer
    # shell's group leaves it running.
    group = computer.root + "/framed.pgid"
    # The clock starts before the child can arm its watchdog.
    began = time.monotonic()
    proc = await asyncio.create_subprocess_exec(
        shell.path, "-c",
        '(set -m) 2>/dev/null && set -m; ( eval "$S" ) & p=$!; echo "$p" > "$G"; wait $p',
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
        env={"PATH": _PATH, "S": script, "G": group}, start_new_session=True,
    )
    try:
        out = b""
        # It read the file while it ran: the tail started, and did not just
        # print the line and quit.
        async with asyncio.timeout(10):
            while b"[w] 1/2 started" not in out:
                chunk = await proc.stdout.read(65536)
                assert chunk, out
                out += chunk
        assert proc.returncode is None
        await asyncio.wait_for(proc.stdout.read(), 20)
        await asyncio.wait_for(proc.wait(), 5)
        assert time.monotonic() - began >= 1
    finally:
        groups = [proc.pid]
        try:
            with open(group) as f:
                groups.append(int(f.read().strip()))
        except (OSError, ValueError):
            pass
        for pgid in groups:
            try:
                os.killpg(pgid, 9)
            except (ProcessLookupError, PermissionError):
                pass
        await proc.wait()


@pytest.mark.asyncio
async def test_a_stream_follows_only_regular_files_and_creates_none(shell, computer):
    fifo, link, late = [await _held(shell, computer) for _ in range(3)]
    os.mkfifo(_file(fifo))
    secret = os.path.join(computer.root, "secret")
    with open(secret, "w") as f:
        f.write("1/1 not the job's\n")
    os.symlink(secret, _file(link))
    gone = jobs.JobRef("bg-gone000000", computer.root + "/gone", "", "", "")
    async with _Tail(shell.path, [fifo, link, late, gone]) as tail:
        # A FIFO neither hangs the script nor is read, and a symlink's
        # target is never read.
        await tail.until(lambda: tail.split.started)
        with open(_file(late), "a") as f:
            f.write("[late] 1/2\n")
        await tail.until(lambda: any(i == 2 for i, _ in tail.seen))
        await asyncio.sleep(0.3)
    assert [i for i, _ in tail.seen] == [2]
    # No directory is made for a job that is gone.
    assert not os.path.exists(gone.state_dir)


@pytest.mark.asyncio
async def test_a_held_read_waits_out_an_unfinished_line(shell, computer):
    ref = await _held(shell, computer)
    with open(_file(ref), "a") as f:
        f.write("1/2\n50%")
    cursor = ProgressCursor()
    read, _ = await _held_read(shell, ref, cursor, hold_s=0)
    assert [r.done for r in cursor.take(read).records] == [1]
    # Only the unfinished line is past the offset: no tick returns for it.
    read, took = await _held_read(shell, ref, cursor, hold_s=2)
    assert read is None and took >= 1.9
    with open(_file(ref), "a") as f:
        f.write(" half\n")
    read, _ = await _held_read(shell, ref, cursor, hold_s=2)
    assert [r.percent for r in cursor.take(read).records] == [50]


# -- The helper ---------------------------------------------------------------


@pytest.fixture
def helper(tmp_path, monkeypatch):
    path = tmp_path / "progress"
    monkeypatch.setenv(PROGRESS_FILE_ENV, str(path))
    hold_writer(monkeypatch)
    job_progress._pending.clear()
    job_progress._written_at.clear()
    yield path
    job_progress.flush()
    job_progress._pending.clear()
    job_progress._written_at.clear()


def _lines(path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_update_is_a_no_op_outside_a_job(monkeypatch):
    monkeypatch.delenv(PROGRESS_FILE_ENV, raising=False)
    job_progress.update(done=1, total=2)
    # Nothing is checked where nothing is written.
    job_progress.update(state="won")
    assert list(job_progress.track([1, 2], label="x")) == [1, 2]


def test_update_throttles_a_slot_and_keeps_its_last_write(helper):
    for i in range(1, 101):
        job_progress.update(done=i, total=100, label="Loop")
    job_progress.update("other", done=1)
    assert [line.get("done") for line in _lines(helper)] == [1, 1]
    job_progress.flush()
    lines = _lines(helper)
    assert lines[-1] == {"kind": "progress", "id": "", "label": "Loop", "done": 100, "total": 100}
    assert len(lines) == 3


def test_an_ended_slot_is_written_at_once(helper):
    job_progress.update("bt", done=1, kind="demo.backtest", data={"nav": [1]})
    job_progress.update("bt", done=2, kind="demo.backtest")
    job_progress.update("bt", done=3, state="done", kind="demo.backtest")
    assert [(line["done"], line.get("state")) for line in _lines(helper)] == [(1, None), (3, "done")]
    assert _lines(helper)[0]["data"] == {"nav": [1]}


def test_update_drops_what_is_not_a_number(helper):
    job_progress.update(done=float("nan"), total=True, percent="5", message="m")
    assert _lines(helper) == [{"kind": "progress", "id": "", "message": "m"}]


def test_track_counts_its_loop_and_ends_its_slot(helper):
    assert list(job_progress.track(["a", "b", "c"], label="Load")) == ["a", "b", "c"]
    job_progress.flush()
    lines = _lines(helper)
    assert lines[0] == {"kind": "progress", "id": "Load", "label": "Load", "done": 0, "total": 3}
    assert lines[-1]["state"] == "done" and lines[-1]["done"] == 3

    def failing():
        yield 1
        raise KeyError("boom")

    with pytest.raises(KeyError):
        for _ in job_progress.track(failing(), id="f"):
            pass
    last = [line for line in _lines(helper) if line["id"] == "f"][-1]
    assert last["state"] == "error" and last["done"] == 1 and "total" not in last


def test_a_loop_left_early_ends_its_slot(helper):
    for i in job_progress.track(range(10), label="Find"):
        if i == 2:
            break
    last = [line for line in _lines(helper) if line["id"] == "Find"][-1]
    assert last["state"] == "error" and last["done"] == 2


def test_update_never_raises_for_the_file(tmp_path, monkeypatch):
    monkeypatch.setenv(PROGRESS_FILE_ENV, str(tmp_path / "missing" / "progress"))
    job_progress.update(done=1, state="done")
    monkeypatch.setenv(PROGRESS_FILE_ENV, str(tmp_path))
    job_progress.update(done=1, state="done")


def test_the_file_is_rewritten_to_each_slots_last_line(helper, monkeypatch):
    monkeypatch.setattr(job_progress, "ROTATE_AT", 4096)
    monkeypatch.setattr(job_progress, "ROTATE_READ", 8192)
    job_progress.update("held", done=1)
    job_progress.update("held", done=2)  # held back by the throttle
    # Another writer's lines, in both forms.
    with open(helper, "a") as f:
        f.write('{"kind":"demo.bt","id":"x","done":1}\n' + "[sh] 1/5 shell\n" * 300)
        f.write("[sh] 2/5 shell\n")
    inode = os.stat(helper).st_ino
    job_progress.update("mine", done=9, state="done")
    assert os.stat(helper).st_ino != inode
    assert helper.read_text().splitlines() == [
        '{"kind":"demo.bt","id":"x","done":1}',
        "[sh] 2/5 shell",
        '{"kind":"progress","id":"mine","done":9,"state":"done"}',
        '{"kind":"progress","id":"held","done":2}',
    ]
    # The held line went with it, and is not written again.
    assert job_progress._pending == {}
    assert not os.path.exists(f"{helper}.{os.getpid()}.tmp")


def test_the_rewrite_keeps_what_is_in_its_newest_bytes(helper, monkeypatch):
    monkeypatch.setattr(job_progress, "ROTATE_AT", 4096)
    monkeypatch.setattr(job_progress, "ROTATE_READ", 2048)
    with open(helper, "a") as f:
        f.write('{"kind":"demo.bt","id":"x","done":1}\n' + "[sh] 2/5 shell\n" * 300)
    job_progress.update("mine", done=9, state="done")
    assert helper.read_text().splitlines() == [
        "[sh] 2/5 shell",
        '{"kind":"progress","id":"mine","done":9,"state":"done"}',
    ]


@pytest.mark.asyncio
async def test_python_progress_is_written_coalesced_and_read_whole(shell, computer, tmp_path):
    script = tmp_path / "bt.py"
    script.write_text(
        "import time, job_progress\n"
        "for i in range(1, 201):\n"
        "    job_progress.update('bt', done=i, total=200, label='Backtest', kind='x.backtest',\n"
        "                        data={'nav': [1 + j / 1000 for j in range(0, i, max(1, i // 50))]})\n"
        "    time.sleep(0.01)\n"
        "job_progress.update('bt', done=200, total=200, state='done', kind='x.backtest')\n"
    )
    pkg = os.path.dirname(os.path.dirname(job_progress.__file__))
    spec = _progressing(
        computer,
        f"PYTHONPATH={shlex.quote(pkg)} {shlex.quote(sys.executable)} {shlex.quote(str(script))}",
    )
    outcome = await jobs.run_job(shell, spec, 30)
    assert isinstance(outcome, jobs.Ended) and outcome.exit_code == 0, outcome.output
    written = open(_file(spec.ref)).read().splitlines()
    # 200 calls in ~2.5 s at 4 a second, plus the last: far fewer lines.
    assert len(written) < 40
    assert json.loads(written[-1])["state"] == "done"
    cursor = ProgressCursor()
    reads = await jobs.read_progress(shell, [(spec.ref, cursor.asks)])
    (last,) = _dumped(cursor.take(reads[spec.ref.command_id]).records)
    # The end carries the data of a late line it replaced unwritten, if any.
    data = last.pop("data", None)
    assert data is None or data["nav"][-1] > 1.15
    assert last == {"kind": "x.backtest", "id": "bt", "done": 200, "total": 200, "state": "done"}
