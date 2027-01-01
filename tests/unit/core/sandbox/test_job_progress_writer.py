"""The ``job_progress`` writer: every line it writes must read back."""

from __future__ import annotations

import decimal
import json
import os
import signal
import threading
import time
import types
import warnings
from types import SimpleNamespace

import pytest

from harness.core.sandbox.jobs import job_progress, progress
from harness.core.sandbox.jobs.job_progress import PROGRESS_FILE_ENV


_real_schedule = job_progress._schedule


class WriterClock:
    """The writer's clock, which moves only when a test moves it."""

    def __init__(self) -> None:
        self.now = 1000.0

    def advance(self, seconds: float) -> None:
        self.now += seconds


def hold_writer(monkeypatch) -> WriterClock:
    """Stop the writer's clock and its flush timer: a line the throttle holds
    stays held until the test flushes, rotates or moves the clock, however
    slow the machine."""
    clock = WriterClock()
    monkeypatch.setattr(job_progress, "time", SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(job_progress, "_schedule", lambda *args: None)
    return clock


@pytest.fixture
def path(tmp_path, monkeypatch):
    p = tmp_path / "progress"
    monkeypatch.setenv(PROGRESS_FILE_ENV, str(p))
    hold_writer(monkeypatch)
    job_progress._pending.clear()
    job_progress._written_at.clear()
    yield p
    job_progress.flush()
    job_progress._pending.clear()
    job_progress._written_at.clear()


def _records(p) -> list[progress.ProgressRecord]:
    out = []
    for line in p.read_text().splitlines():
        rec = progress.parse_line(line)
        assert rec is not None, line
        out.append(rec)
    return out


def test_the_writers_caps_equal_the_readers():
    assert job_progress.LINE_MAX == progress.LINE_MAX
    assert job_progress.TEXT_MAX == progress.TEXT_MAX
    assert job_progress.DATA_MAX == progress.DATA_MAX


@pytest.mark.parametrize(
    "label", ["Download files", "下载文件", "a/b c", "x" * 200, "!!!"]
)
def test_any_label_names_a_slot_the_reader_accepts(path, label):
    assert list(job_progress.track([1, 2], label=label)) == [1, 2]
    recs = _records(path)
    assert len({r.id for r in recs}) == 1 and recs[0].id
    assert recs[-1].state == "done" and recs[-1].done == 2
    assert len(recs[0].id) <= 64
    assert recs[0].label == label[: job_progress.TEXT_MAX]


def test_a_valid_id_stays_itself_and_derived_ids_differ(path):
    assert job_progress._slot_id("fit_1.a:b-c") == "fit_1.a:b-c"
    assert job_progress._slot_id("") == ""
    assert job_progress._slot_id("a b") != job_progress._slot_id("a  b")
    assert job_progress._slot_id("下载") != job_progress._slot_id("上传")
    assert job_progress._slot_id("a b") == job_progress._slot_id("a b")
    assert job_progress._slot_id("a\n") not in ("a", "a\n")


def test_update_with_an_invalid_id_ends_the_slot_track_opened(path):
    for _ in job_progress.track([1], label="Download files"):
        break
    job_progress.update("Download files", state="done")
    recs = _records(path)
    assert {r.id for r in recs} == {recs[0].id}
    assert recs[-1].state == "done"


def test_numpy_and_decimal_numbers_are_kept(path):
    job_progress.update(done=decimal.Decimal("3"), total=decimal.Decimal("7.5"))
    job_progress.update(
        "n", done=decimal.Decimal("NaN"), percent=decimal.Decimal("1.5")
    )
    recs = _records(path)
    assert (recs[0].done, recs[0].total) == (3, 7.5)
    assert recs[1].done is None and recs[1].percent == 1.5


def test_numpy_numbers_are_kept(path):
    np = pytest.importorskip("numpy")
    job_progress.update(
        done=np.int64(4), total=np.float32(8), percent=np.float64("nan")
    )
    (rec,) = _records(path)
    assert (rec.done, rec.total, rec.percent) == (4, 8, None)


def test_oversized_data_is_dropped_and_the_state_kept(path):
    job_progress.update(
        "bt",
        state="done",
        kind="demo.backtest",
        message="m" * 1000,
        data={"x": "y" * 20000},
    )
    raw = path.read_text().splitlines()[0]
    assert len(raw.encode()) <= progress.LINE_MAX
    (rec,) = _records(path)
    assert rec.state == "done" and rec.data is None and rec.kind == "demo.backtest"
    assert len(rec.message) == progress.TEXT_MAX


def test_a_held_lines_data_rides_the_end_that_replaces_it(path):
    # The first update writes; the second is held by the throttle; the end,
    # with no data of its own, replaces it unwritten and keeps its data.
    job_progress.update("bt", kind="demo.bt", done=1, total=2, data={"nav": [1.0]})
    job_progress.update("bt", kind="demo.bt", done=2, total=2, data={"nav": [1.4]})
    job_progress.update("bt", kind="demo.bt", done=2, total=2, state="done")
    recs = _records(path)
    assert [r.data for r in recs] == [{"nav": [1.0]}, {"nav": [1.4]}]
    assert recs[-1].state == "done"


def test_a_lines_own_data_wins_over_the_held_lines(path):
    job_progress.update("bt", kind="demo.bt", done=1, data={"nav": [1.0]})
    job_progress.update("bt", kind="demo.bt", done=2, data={"nav": [1.2]})
    job_progress.update("bt", kind="demo.bt", state="done", data={"nav": [1.3]})
    assert _records(path)[-1].data == {"nav": [1.3]}


@pytest.mark.parametrize(
    "unreadable",
    [{"nav": [float("nan")]}, {"nav": [float("inf")]}, {"x": "y" * (progress.DATA_MAX + 1)}],
)
def test_data_the_reader_would_drop_does_not_replace_the_held_lines(path, unreadable):
    # The end's data is one the reader drops (not finite, past DATA_MAX), so
    # it cannot stand for the held line's: that data rides the end instead.
    job_progress.update("bt", kind="demo.bt", done=1, data={"nav": [1.0]})
    job_progress.update("bt", kind="demo.bt", done=2, data={"nav": [2.0]})
    job_progress.update("bt", kind="demo.bt", state="done", data=unreadable)
    recs = _records(path)
    assert recs[-1].state == "done" and recs[-1].data == {"nav": [2.0]}


def test_a_write_that_fails_partway_leaves_the_next_line_readable(path, monkeypatch):
    # A full disk or a file size limit can stop a write inside its line,
    # leaving a fragment with no newline: the next line must not join it.
    # As write(2) does: the first call writes what fits and says how much,
    # the next fails.
    real, calls = os.write, []

    def torn(fd, data):
        calls.append(len(data))
        if len(calls) == 1:
            return real(fd, bytes(data[:5]))
        if len(calls) == 2:
            raise OSError(27, "File too large")
        return real(fd, data)

    monkeypatch.setattr(os, "write", torn)
    job_progress.update("a", done=1, state="done")
    job_progress.update("b", done=2, state="done")
    monkeypatch.setattr(os, "write", real)
    lines = path.read_text().split("\n")
    assert lines[0] == '{"kin' and lines[-1] == ""
    assert [progress.parse_line(line).wire() for line in lines[1:-1]] == [
        {"kind": "progress", "id": "b", "done": 2, "state": "done"}
    ]


def test_any_mapping_is_written_as_a_json_object(path):
    job_progress.update("bt", kind="demo.bt", data=types.MappingProxyType({"nav": [1]}))
    (rec,) = _records(path)
    assert rec.data == {"nav": [1]}


@pytest.mark.parametrize(
    ("line", "slot"),
    [
        (b"[dl]Loading", ("progress", "dl")),
        (b"[dl]", ("progress", "dl")),
        (b"[dl] 1/2 spaced", ("progress", "dl")),
        (b"no prefix", ("progress", "")),
        (b'{"id":0,"done":1}', ("progress", "0")),
        (b'{"id":null}', ("progress", "")),
        (b'{"kind":"demo.bt","id":"x"}', ("demo.bt", "x")),
        (b'{"kind":null,"id":"dl"}', None),
        (b'{"kind":"Bad Kind"}', None),
        (b'{"id":"a b"}', None),
        # ``$`` alone would take a final newline as the end.
        (b'{"id":"a\\n"}', None),
        (b'{"kind":"demo\\n","id":"x"}', None),
        (b'{"id":true}', None),
        (b"{not json", None),
        (b"x" * (job_progress.LINE_MAX + 1), None),
    ],
)
def test_a_rewrite_names_each_lines_slot_as_the_reader_does(line, slot):
    assert job_progress._read_line(line)[0] == slot
    record = progress.parse_line(line.decode())
    assert (None if record is None else record.slot) == slot


def test_a_rewrite_keeps_a_slot_a_dropped_line_would_have_replaced(path, monkeypatch):
    monkeypatch.setattr(job_progress, "ROTATE_AT", 1024)
    with open(path, "a") as f:
        f.write('{"id":"dl","done":1}\n[sh]1/5\n{"id":0,"done":3}\n')
        f.write('{"kind":null,"id":"dl"}\n' + "[other] 1/9\n" * 80)
        f.write("default line\n")
    job_progress.update("mine", state="done")
    recs = {r.slot: r for r in _records(path)}
    assert recs[("progress", "dl")].done == 1
    assert recs[("progress", "sh")].done == 1
    assert recs[("progress", "0")].done == 3
    assert recs[("progress", "")].message == "default line"


def _taken(p) -> dict:
    """Each slot as a reader starting over takes the file: its last record,
    with the last ``data`` a line gave it."""
    data = p.read_bytes()
    read = progress.ProgressRead(data.decode(), 0, len(data), os.stat(p).st_ino)
    return {r.slot: r for r in progress.ProgressCursor().take(read).records}


def _filled(p, size: int) -> None:
    """Another writer's lines, up to ``size`` bytes."""
    with open(p, "a") as f:
        while f.tell() < size:
            f.write("[other] 1/9 filler\n")


def test_a_rewrite_keeps_a_slots_data_its_last_line_left_out(path, monkeypatch):
    # The reader keeps a slot's last data through lines without one, so the
    # rewrite must too: a reader starting over finds only the rewritten file.
    monkeypatch.setattr(job_progress, "ROTATE_AT", 2048)
    with open(path, "a") as f:
        f.write('{"kind":"p.chart","id":"c","done":1,"data":{"nav":[1]}}\n')
        f.write('{"kind":"p.chart","id":"c","done":2}\n')
        f.write('{"kind":"p.chart","id":"h","done":1,"data":{"nav":[7]}}\n')
    _filled(path, 2000)
    # A held line with no data of its own replaces the file's last line.
    job_progress.update("h", kind="p.chart", done=2)
    job_progress.update("h", kind="p.chart", done=3)
    assert job_progress._pending
    job_progress.update("t", state="done")
    assert len(path.read_bytes()) < 1024  # rewritten
    taken = _taken(path)
    assert (taken[("p.chart", "c")].done, taken[("p.chart", "c")].data) == (2, {"nav": [1]})
    assert (taken[("p.chart", "h")].done, taken[("p.chart", "h")].data) == (3, {"nav": [7]})


@pytest.mark.parametrize(
    "opening",
    [
        # Every slot runs, so the reader turns x away; s1's line after x
        # must not let x in once the rewrite puts s1's last line after it.
        [f"[s{i}] 1/10" for i in range(progress.MAX_SLOTS)] + ["[x] 1/10"],
        # s0 ended first, so x takes its room, and s0 written again is
        # turned away as the file stands.
        ['{"id":"s0","state":"done"}']
        + [f"[s{i}] 1/10" for i in range(1, progress.MAX_SLOTS)]
        + ["[x] 1/10", '{"id":"s0","done":3}'],
    ],
    ids=["all-running", "an-end-makes-room"],
)
def test_a_rewrite_admits_slots_as_the_file_it_rewrites(path, monkeypatch, opening):
    # A reader starting over finds only the rewritten file: it must take the
    # slots a reader of the file before took, though each slot's last line
    # moves to where the slot was last written.
    monkeypatch.setattr(job_progress, "ROTATE_AT", 1024)
    with open(path, "a") as f:
        f.write("".join(f"{line}\n" for line in opening))
        f.write("[s2] 2/10 again\n" * 60 + "[s1] 3/10\n")
    before = _taken(path)
    with job_progress._lock:
        job_progress._rotate(str(path))
    assert len(path.read_bytes()) < 1024  # rewritten
    assert _taken(path) == before


def test_the_writers_slot_cap_equals_the_readers():
    assert job_progress.MAX_SLOTS == progress.MAX_SLOTS


def test_a_rewrite_keeps_a_line_that_starts_its_newest_bytes(path, monkeypatch):
    monkeypatch.setattr(job_progress, "ROTATE_AT", 150)
    monkeypatch.setattr(job_progress, "ROTATE_READ", 100)
    trigger = '{"kind":"progress","id":"t","state":"done"}'
    edge = "[edge] " + "e" * (100 - len(trigger) - 2 - len("[edge] "))
    _filled(path, 200)
    with open(path, "a") as f:
        f.write(edge + "\n")
    job_progress.update("t", state="done")
    assert path.read_text().splitlines() == [edge, trigger]


def test_a_rewrite_that_fails_leaves_the_held_lines_for_the_next_flush(path, monkeypatch):
    monkeypatch.setattr(job_progress, "ROTATE_AT", 1024)
    job_progress.update("b", done=1)
    job_progress.update("b", done=2)  # held by the throttle
    written_at = dict(job_progress._written_at)
    _filled(path, 1100)
    replace = os.replace

    def refused(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(job_progress.os, "replace", refused)
    job_progress.update("a", state="done")  # written, and the rewrite fails
    monkeypatch.setattr(job_progress.os, "replace", replace)
    assert list(job_progress._pending) == [("progress", "b")]
    assert job_progress._written_at[("progress", "b")] == written_at[("progress", "b")]
    job_progress.flush()
    assert _taken(path)[("progress", "b")].done == 2


def test_the_timer_writes_only_the_slots_whose_turn_came(path, monkeypatch):
    # A's held line set the timer; B wrote just before it fires and holds a
    # line since: the timer writes A's and waits B's turn for B's.
    clock = WriterClock()
    monkeypatch.setattr(job_progress, "time", SimpleNamespace(monotonic=lambda: clock.now))
    timers: list = []

    class Timer:
        def __init__(self, delay, fn):
            self.delay, self.fn, self.daemon = delay, fn, False
            timers.append(self)

        def start(self):
            pass

        def cancel(self):
            pass

    monkeypatch.setattr(job_progress, "threading", SimpleNamespace(Timer=Timer))
    monkeypatch.setattr(job_progress, "_schedule", _real_schedule)
    monkeypatch.setattr(job_progress, "_timer", None)
    job_progress.update("a", done=1)
    clock.advance(0.01)
    job_progress.update("a", done=2)
    clock.advance(0.23)
    job_progress.update("b", done=1)
    clock.advance(0.01)
    job_progress.update("b", done=2)
    clock.advance(0.01)
    [first] = timers
    first.fn()
    assert [(r.id, r.done) for r in _records(path)] == [("a", 1), ("b", 1), ("a", 2)]
    [_, again] = timers
    assert again.delay == pytest.approx(0.25 - 0.02)
    clock.advance(again.delay + 0.001)
    again.fn()
    assert [(r.id, r.done) for r in _records(path)][-1] == ("b", 2)
    assert len(timers) == 2 and job_progress._pending == {}


def test_a_flush_by_hand_ends_the_pending_timer(tmp_path, monkeypatch):
    monkeypatch.setenv(PROGRESS_FILE_ENV, str(tmp_path / "progress"))
    # A window of 100 s: the timer cannot fire while the test runs.
    monkeypatch.setattr(job_progress, "MAX_HZ", 0.01)
    job_progress._pending.clear()
    job_progress._written_at.clear()
    try:
        job_progress.update("a", done=1)
        job_progress.update("a", done=2)
        timer = job_progress._timer
        assert timer is not None and not timer.finished.is_set()
        job_progress.flush()
        assert timer.finished.is_set() and job_progress._timer is None
    finally:
        if job_progress._timer is not None:
            job_progress._timer.cancel()
        job_progress._timer = None
        job_progress._pending.clear()
        job_progress._written_at.clear()


def test_text_is_clipped_to_the_readers_cap(path):
    job_progress.update(label="é" * 5000, message="日" * 5000)
    line = json.loads(path.read_text())
    assert len(line["label"]) == len(line["message"]) == job_progress.TEXT_MAX


def test_the_writer_never_raises(path):
    class Odd:
        def __str__(self):
            raise RuntimeError("no")

    job_progress.update("a", state="finished", done=1)
    job_progress.update(Odd(), message=Odd(), label=Odd(), data={"o": Odd()})
    job_progress.update("c", data={(1, 2): 1})
    circ: dict = {}
    circ["me"] = circ
    job_progress.update("d", data=circ, state="done")
    job_progress.update("e", state=["x"], done=object())
    recs = _records(path)
    assert recs[0].id == "a" and recs[0].state is None and recs[0].done == 1
    assert recs[-1].state is None  # "e": the bad state was left out
    assert [r.id for r in recs if r.state == "done"] == ["d"]


def test_track_still_raises_the_iterables_error(path):
    def failing():
        yield 1
        raise KeyError("boom")

    with pytest.raises(KeyError):
        list(job_progress.track(failing(), label="Bad label!"))
    assert _records(path)[-1].state == "error"


def _exit_code(pid: int, *, timeout: float) -> int:
    """Child *pid*'s exit code, waited for at most *timeout* seconds. A child
    still running then (blocked on the parent's lock, say) is killed and
    reaped, and the test fails rather than hang."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            return os.waitstatus_to_exitcode(status)
        time.sleep(0.02)
    os.kill(pid, signal.SIGKILL)
    os.waitpid(pid, 0)
    pytest.fail(f"the forked child did not exit within {timeout}s")


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
def test_a_fork_child_gets_a_fresh_lock_no_timer_and_no_held_lines(path):
    job_progress.update("a", done=1)
    job_progress.update("a", done=2)  # held for the parent
    assert job_progress._pending
    # ``hold_writer`` keeps the writer from starting a timer, so the parent
    # gets a real one of its own, too far off to fire while the test runs.
    timer = threading.Timer(3600, job_progress.flush)
    timer.daemon = True
    timer.start()
    job_progress._timer = timer
    job_progress._lock.acquire()  # as another thread's hold would be
    parent_lock = job_progress._lock
    try:
        assert job_progress._timer is timer and timer.is_alive()
        with warnings.catch_warnings():
            # The timer's thread is the point: fork warns of it.
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = os.fork()
        if pid == 0:
            code = 1
            try:
                ok = (
                    job_progress._lock is not parent_lock
                    and job_progress._timer is None
                    and not job_progress._pending
                )
                job_progress.update("child", done=1)  # would deadlock on the old lock
                code = 0 if ok else 2
            finally:
                os._exit(code)
        assert _exit_code(pid, timeout=30) == 0
        # The parent's own timer and held lines are untouched.
        assert job_progress._timer is timer and not timer.finished.is_set()
        assert job_progress._pending
    finally:
        parent_lock.release()
        timer.cancel()
        timer.join(5)
        if job_progress._timer is timer:
            job_progress._timer = None
    job_progress.flush()
    ids = [r.id for r in _records(path)]
    assert ids.count("a") == 2 and "child" in ids
