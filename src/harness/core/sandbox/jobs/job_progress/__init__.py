"""Live progress from a job's code, drawn on its call while it runs.

Each line of ``$LANGALPHA_PROGRESS_FILE`` is a snapshot of one slot, named by
its ``kind`` and ``id``, and a later line for the slot replaces it. The server
reads the file while the job runs and shows it to the user only: the model
never sees it, so what the job learned still belongs in its output. Shipped
to every computer as ``job_progress``, importable from every ExecuteCode and
Bash job, standard library only, and a no-op outside a job: progress is never
worth failing a run for.

    import job_progress
    for row in job_progress.track(rows, label="Load"):
        ...
    job_progress.update("fit", label="Fit", done=3, total=20, message="epoch 3")

A label or id with spaces or non-ASCII is fine: it is mapped to a valid slot id.

Shell code appends a line itself, ``[id] N/M rest``, ``[id] P% rest`` or a
JSON object, to ``$LANGALPHA_PROGRESS_FILE``.
"""

from __future__ import annotations

import atexit
import decimal
import hashlib
import json
import math
import numbers
import os
import re
import threading
import time
from typing import Any, Iterable, Iterator, Mapping, Optional, TypeVar

try:
    import fcntl
except ImportError:  # no flock: the file is left to grow, which a read bounds
    fcntl = None  # type: ignore[assignment]

#: The job's progress file, in the environment of every ExecuteCode and Bash job.
PROGRESS_FILE_ENV = "LANGALPHA_PROGRESS_FILE"
#: The kind the app draws with no pack: a bar, a label and a message. A pack's
#: kind is ``<pack>.<name>``, carries these fields too, and puts its own
#: payload under ``data``.
PROGRESS_KIND = "progress"
#: ``state`` values; a slot with none is running.
STATES = ("running", "done", "error")
#: The most writes a second per slot. A write inside the window is held and
#: written with the next, by a timer or at exit, so the last one is kept.
MAX_HZ = 4.0
#: Past this size the file is rewritten to the last line of each slot.
ROTATE_AT = 256 * 1024
#: How much of the file a rewrite reads: the newest bytes, as the server does.
ROTATE_READ = 64 * 1024

#: The reader's ``LINE_MAX``, ``TEXT_MAX``, ``DATA_MAX`` and ``MAX_SLOTS``
#: (``jobs/progress.py``), repeated because this file ships alone. A test
#: holds them equal.
LINE_MAX = 8 * 1024
TEXT_MAX = 200
DATA_MAX = 4 * 1024
MAX_SLOTS = 16

_ENDED = ("done", "error")
# How the server names a line's slot. Its reader (``jobs/progress.py``)
# parses with these and ``_slot_key``, so a rewrite keeps the lines it keeps.
_KIND = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)?$")
_VALID_ID = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
_PREFIX = re.compile(r"^\[([A-Za-z0-9_.:-]{1,64})\] ?(.*)$", re.S)
_SLUG_RUN = re.compile(r"[^A-Za-z0-9_.:-]+")
_SLUG_MAX = 55  # 64, less "-" and 8 hex

_lock = threading.RLock()
_pending: dict[tuple[str, str], str] = {}
_written_at: dict[tuple[str, str], float] = {}
_timer: Optional[threading.Timer] = None
_atexit_set = False
#: A write stopped inside its lines (a full disk, a file size limit), which
#: left a fragment with no newline: the next write starts with one, so its
#: first line is not joined to the fragment and lost with it.
_torn = False


def _after_fork_in_child() -> None:
    """A child gets its own lock (the parent's may be held by a thread that
    does not exist here), no timer, and none of the parent's held lines."""
    global _lock, _timer
    _lock = threading.RLock()
    _timer = None
    _pending.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)

T = TypeVar("T")


def update(
    id: str = "",
    *,
    done: Optional[float] = None,
    total: Optional[float] = None,
    percent: Optional[float] = None,
    label: Optional[str] = None,
    message: Optional[str] = None,
    state: Optional[str] = None,
    kind: str = PROGRESS_KIND,
    data: Optional[Mapping[str, Any]] = None,
) -> None:
    """Set one slot of this job's progress; the latest call for a slot wins.

    ``id`` names the slot when the job shows several things at once; the
    default slot is the job's status line, shared by every caller that names
    none. An ``id`` the server would reject (spaces, non-ASCII, too long) is
    mapped to a stable valid one, the same for the same text, so a label may
    name a slot. ``state="done"`` or ``"error"`` ends the slot and is written
    at once; other calls are throttled to ``MAX_HZ`` a slot with the last one
    kept, so a loop may call this every step. ``data`` is a pack kind's own
    payload, a JSON object under 4 KB; it is dropped, and the rest kept, when
    the reader would drop it (past 4 KB, a number that is not finite) or the
    line would pass ``LINE_MAX``. Never raises: a field that cannot be
    written (an unknown ``state``, a non-number) is left out.
    """
    try:
        _update(id, done, total, percent, label, message, state, kind, data)
    except Exception:  # progress is never worth failing a run for
        pass


def _update(id, done, total, percent, label, message, state, kind, data) -> None:
    path = os.environ.get(PROGRESS_FILE_ENV)
    if not path:
        return
    record: dict[str, Any] = {
        "kind": _text(kind, LINE_MAX) or PROGRESS_KIND,
        "id": _slot_id(id),
    }
    for name, value in (
        ("label", label),
        ("done", done),
        ("total", total),
        ("percent", percent),
        ("message", message),
        ("state", state),
    ):
        if value is None:
            continue
        if name in ("done", "total", "percent"):
            value = _number(value)
        elif name == "state":
            if not isinstance(value, str) or value not in STATES:
                continue
        else:
            value = _text(value, TEXT_MAX)
        if value is not None:
            record[name] = value
    if isinstance(data, Mapping) and (data := _readable(data)) is not None:
        record["data"] = data
    line = _dump(record)
    if len(line.encode("utf-8", "replace")) > LINE_MAX and "data" in record:
        del record["data"]
        line = _dump(record)
    slot = (record["kind"], record["id"])
    now = time.monotonic()
    with _lock:
        held = _pending.get(slot)
        if held is not None and "data" not in record:
            # The server keeps a slot's last data when a line has none, so a
            # held line's data rides the line that replaces it unwritten.
            line = _carried(record, held, line)
        if state in _ENDED or now - _written_at.get(slot, -1e9) >= 1 / MAX_HZ:
            _pending.pop(slot, None)
            _written_at[slot] = now
            _write(path, [line])
            return
        _pending[slot] = line
        _schedule()


def _readable(data: Mapping[str, Any]) -> Optional[dict[str, Any]]:
    """``data`` as a plain dict (any other mapping would be written as its
    str()) when the reader keeps it, measured as it measures: finite numbers
    only, at most ``DATA_MAX`` serialized. None otherwise, so a held line's
    data is not replaced by data no reader takes."""
    try:
        data = dict(data)
        size = len(
            json.dumps(data, separators=(",", ":"), allow_nan=False, default=str).encode()
        )
    except Exception:  # not finite, circular, non-string keys, a str() that raises
        return None
    return data if size <= DATA_MAX else None


def _carried(record: dict[str, Any], held: str, line: str) -> str:
    """``line`` with the held line's ``data``, when it had some and the result
    still fits a line."""
    data = json.loads(held).get("data")
    if not isinstance(data, Mapping):
        return line
    with_data = _dump({**record, "data": data})
    return with_data if len(with_data.encode("utf-8", "replace")) <= LINE_MAX else line


def _slot_id(text: Any) -> str:
    """``text`` as a slot id the server accepts: itself when it is one, else a
    slug of it plus a short hash of the original, so two texts that slug alike
    keep different slots and the same text always the same one. Empty stays
    empty, the default slot."""
    try:
        text = text if isinstance(text, str) else str(text)
    except Exception:
        return ""
    if not text or _VALID_ID.fullmatch(text):
        return text
    slug = _SLUG_RUN.sub("-", text).strip("-")[:_SLUG_MAX]
    digest = hashlib.sha1(text.encode("utf-8", "replace")).hexdigest()[:8]
    return f"{slug}-{digest}" if slug else digest


def _number(value: Any) -> Optional[float]:
    """A finite int or float for what a job may hold (numpy, Decimal), else None."""
    try:
        if isinstance(value, bool) or not isinstance(
            value, (numbers.Real, decimal.Decimal)
        ):
            return None
        if isinstance(value, numbers.Integral):
            return int(value)
        value = float(value)
        return value if math.isfinite(value) else None
    except Exception:
        return None


def _text(value: Any, limit: int) -> Optional[str]:
    try:
        return (value if isinstance(value, str) else str(value))[:limit]
    except Exception:
        return None


def _dump(record: dict[str, Any]) -> str:
    """The record as one line; without its ``data`` when that cannot be written."""
    try:
        return json.dumps(
            record, ensure_ascii=False, separators=(",", ":"), default=str
        )
    except Exception:  # circular, non-string keys, a str() that raises
        record = {k: v for k, v in record.items() if k != "data"}
        return json.dumps(
            record, ensure_ascii=False, separators=(",", ":"), default=str
        )


def track(
    iterable: Iterable[T],
    *,
    label: Optional[str] = None,
    total: Optional[float] = None,
    id: Optional[str] = None,
    kind: str = PROGRESS_KIND,
) -> Iterator[T]:
    """Yield each item of ``iterable``, showing how many have gone by.

    The slot is ``id``, else the label (mapped to a valid id as ``update``
    does, so any text works and ``update(label, ...)`` reaches the same slot),
    so two loops with different labels never share one. ``total`` defaults to
    ``len(iterable)`` where it has one.
    The slot ends ``done`` once the loop is through, and ``error`` when the
    iterable raises, which is raised on. A loop left early (a ``break``, or
    an exception in its body, which a generator cannot tell apart) ends it
    ``error`` too; after a ``break`` that was a success, end it with
    ``update(id, state="done")``. A loop left early ends the slot only once
    the generator is closed: at once for ``for x in track(...)``, but a
    generator kept in a variable stays open, its slot running, until it is
    closed or collected, so close it (``steps.close()``, or
    ``with contextlib.closing(track(...)) as steps``).
    """
    slot = id if id is not None else (label or "")
    if total is None:
        try:
            total = len(iterable)  # type: ignore[arg-type]
        except Exception:
            total = None
    count = 0
    update(slot, done=0, total=total, label=label, kind=kind)
    ended = False
    try:
        for item in iterable:
            yield item
            count += 1
            update(slot, done=count, total=total, label=label, kind=kind)
        ended = True
        update(slot, done=count, total=total, label=label, kind=kind, state="done")
    finally:
        if not ended:
            update(slot, done=count, total=total, label=label, kind=kind, state="error")


def flush() -> None:
    """Write every held update now."""
    _flush(due_only=False)


def _flush_due() -> None:
    """The timer's flush: the held updates whose slot's turn has come, each
    slot at most ``MAX_HZ``; the timer is set again for the rest."""
    _flush(due_only=True)


def _flush(*, due_only: bool) -> None:
    global _timer
    path = os.environ.get(PROGRESS_FILE_ENV)
    with _lock:
        # A flush called by hand ends the pending timer, so no timer is left
        # to write lines held after it early.
        timer, _timer = _timer, None
        if timer is not None:
            timer.cancel()
        if not _pending:
            return
        now = time.monotonic()
        window = 1 / MAX_HZ
        slots = [
            slot
            for slot in _pending
            if not due_only or now - _written_at.get(slot, -1e9) >= window
        ]
        lines = [_pending.pop(slot) for slot in slots]
        for slot in slots:
            _written_at[slot] = now
        if path and lines:
            _write(path, lines)
        if _pending:
            _schedule(min(_written_at.get(slot, -1e9) + window - now for slot in _pending))


def _schedule(delay: Optional[float] = None) -> None:
    global _timer, _atexit_set
    if not _atexit_set:
        atexit.register(flush)
        _atexit_set = True
    if _timer is None:
        try:
            timer = threading.Timer(
                max(delay if delay is not None else 1 / MAX_HZ, 0.001), _flush_due
            )
            timer.daemon = True
            timer.start()
            _timer = timer
        except Exception:  # no thread to be had: the held line goes at exit
            _timer = None


def _write(path: str, lines: list[str]) -> None:
    """Append ``lines``, one write so another writer's lines never cut into
    them, then rewrite the file once it has grown past ``ROTATE_AT``. One
    that stops partway leaves its fragment, never cut back, as another
    writer may have appended since; the next starts on a new line
    (``_torn``). Never raises: progress never fails a run. Called under
    ``_lock``."""
    global _torn
    try:
        fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            data = "".join(f"{line}\n" for line in lines).encode("utf-8", "replace")
            if _torn:
                data = b"\n" + data
            view = memoryview(data)
            try:
                while view:
                    view = view[os.write(fd, view) :]
            except BaseException:
                _torn = _torn or len(view) < len(data)
                raise
            _torn = False
            size = os.fstat(fd).st_size
        finally:
            os.close(fd)
        if size > ROTATE_AT:
            _rotate(path)
    except Exception:
        pass


def _slot_key(raw: Mapping[str, Any]) -> Optional[tuple[str, str]]:
    """The slot a JSON line names, ``(kind, id)``; None for one the server
    drops (a kind or id it does not take). An integer id is its digits."""
    kind = raw.get("kind", PROGRESS_KIND)
    if not isinstance(kind, str) or not _KIND.fullmatch(kind):
        return None
    slot_id = raw.get("id", "")
    if isinstance(slot_id, int) and not isinstance(slot_id, bool):
        slot_id = str(slot_id)
    if slot_id is None:
        slot_id = ""
    if not isinstance(slot_id, str) or (slot_id and not _VALID_ID.fullmatch(slot_id)):
        return None
    return kind, slot_id


def _slot_of(line: bytes) -> Optional[tuple[str, str]]:
    """The slot a line names, as the server reads it; None for a line it drops."""
    return _read_line(line)[0]


def _read_line(line: bytes) -> tuple[Optional[tuple[str, str]], bool, bool]:
    """The slot a line names, as the server reads it (None for a line it
    drops), whether the server keeps ``data`` from it, and whether it ends
    its slot."""
    if len(line) > LINE_MAX:
        return None, False, False
    text = line.decode("utf-8", "replace").strip()
    if not text:
        return None, False, False
    if text.startswith("{"):
        try:
            raw = json.loads(text)
        except (ValueError, RecursionError):
            return None, False, False
        if not isinstance(raw, dict):
            return None, False, False
        return _slot_key(raw), _keeps_data(raw.get("data")), raw.get("state") in _ENDED
    m = _PREFIX.match(text)
    return (PROGRESS_KIND, m[1] if m else ""), False, False


def _keeps_data(data: Any) -> bool:
    """Whether the reader keeps ``data`` (it reads with this): a JSON object
    of finite numbers within ``DATA_MAX`` serialized, with no lone surrogate,
    which a JSON escape can name and no UTF-8 holds."""
    if not isinstance(data, dict):
        return False
    try:
        text = json.dumps(data, separators=(",", ":"), allow_nan=False)
        if "\\ud" in text:  # a pair, or half of one
            json.dumps(data, ensure_ascii=False).encode()
    except (TypeError, ValueError, RecursionError):
        return False
    return len(text) <= DATA_MAX


class _Slots:
    """The slots a reader of a file's newest bytes takes, line by line, as
    its cursor does (``progress.admit``): past ``MAX_SLOTS`` a new slot
    evicts the ended one written longest ago, else its line is dropped. One
    evicted takes its ``data`` with it, as a slot opened again is new."""

    def __init__(self) -> None:
        #: Each slot's last line, in the order each was last written.
        self.last: dict[tuple[str, str], bytes] = {}
        #: Each slot's last line with data, while a later one has none.
        self.data: dict[tuple[str, str], bytes] = {}
        #: The ended slots, by when their last line was read.
        self._ended: dict[tuple[str, str], int] = {}
        self._lines = 0

    def take(self, line: bytes) -> None:
        slot, has_data, ended = _read_line(line)
        if slot is None:
            return
        if slot not in self.last and len(self.last) >= MAX_SLOTS:
            if not self._ended:
                return
            out = min(self._ended, key=self._ended.__getitem__)
            del self.last[out], self._ended[out]
            self.data.pop(out, None)
        self._lines += 1
        self.last.pop(slot, None)
        self.last[slot] = line
        if has_data:
            self.data[slot] = line
        if ended:
            self._ended[slot] = self._lines
        else:
            self._ended.pop(slot, None)


def _rotate(path: str) -> None:
    """Rewrite the file to the last line of each slot in its newest bytes,
    its own writers' and every other's, and rename it into place. A slot
    whose last line has no ``data`` keeps the last line that had some just
    before it, since the reader keeps a slot's last ``data`` through lines
    without one. Only the slots a reader of those bytes takes are kept, as
    it takes them (``_Slots``): moved to where each was last written, the
    lines of more than ``MAX_SLOTS`` would admit others than the file did.
    One helper process at a time (a lock file beside it); a
    line another writer appends meanwhile may be lost, which the slot's next
    line or the job's end repairs. This process's held lines go in too, and
    count as written only once the new file is in place. Called under
    ``_lock``."""
    if fcntl is None:
        return
    with open(f"{path}.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        size = os.stat(path).st_size
        if size <= ROTATE_AT:
            return  # another writer rewrote it while this one waited
        # The newest bytes and the one before them, as the server reads: a
        # line that starts them is whole when that byte ends the line before.
        start = max(0, size - ROTATE_READ - 1) if size > ROTATE_READ else 0
        with open(path, "rb") as f:
            f.seek(start)
            chunk = f.read(size - start)
        lines = chunk.split(b"\n")
        # The last piece follows the last newline: empty, or a line still
        # being written. A read from past the start begins inside a line, or
        # on the newline before one, which leaves an empty first piece.
        lines = lines[1 if start else 0 : -1]
        slots = _Slots()
        for line in lines:
            slots.take(line)
        # This process's held lines go in too.
        held = list(_pending.items())
        for _, line in held:
            slots.take(line.encode("utf-8", "replace"))
        out = []
        for slot, line in slots.last.items():
            carried = slots.data.get(slot)
            if carried is not None and carried is not line:
                out.append(carried)
            out.append(line)
        tmp = f"{path}.{os.getpid()}.tmp"
        try:
            with open(tmp, "wb") as f:
                f.write(b"".join(line + b"\n" for line in out))
            os.replace(tmp, path)
        except OSError:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        now = time.monotonic()
        for slot, line in held:
            if _pending.get(slot) is line:
                del _pending[slot]
                _written_at[slot] = now
