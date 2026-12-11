"""A running job's live progress, as its follower reads it.

Each line of the file (``protocol.PROGRESS_FILE``, written through
``job_progress`` or by hand) is a snapshot of one slot, named by its ``kind``
and ``id``; a later line for the slot replaces it. A follower reads the files
of every followed job on a computer, streamed (``progress_stream_script``,
split back by ``TailSplit``) or by held reads at a tick (``progress_script``,
which ``runner.read_progress`` runs). A cursor per job takes the whole new
lines either way and hands on the last record of each slot that changed, so a
loop that wrote a thousand lines since the last read costs one record a slot,
with the slots it evicted for newer ones: the cursor alone decides what the
cap evicts, and every reader downstream removes what it names.
Cursors and splitters are one process's execution context only: a reader
that starts over (another worker, a new stream) reads each file's newest
bytes and has every slot again. What the limits are, and why, is
``LIVE_PROGRESS.md``.
"""

from __future__ import annotations

import json
import math
import numbers
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, NamedTuple

from harness.core.sandbox.jobs.job_progress import (
    _PREFIX,
    STATES,
    _keeps_data,
    _slot_key,
)
from harness.core.sandbox.jobs.protocol import (
    _PREAMBLE,
    PROGRESS_FILE,
    ProgressRecord,
    _int,
    _q,
    _reply,
)
from harness.core.sandbox.runtime import ExecResult

#: The longest line read, in bytes; a longer one is dropped.
LINE_MAX = 8 * 1024
#: Text fields are cut to this many characters.
TEXT_MAX = 200
#: The largest ``data`` kept, serialized; a larger one is dropped and the
#: generic fields kept.
DATA_MAX = 4 * 1024
#: The most slots one job shows. Past it a new slot evicts the oldest ended
#: one, else its line is dropped.
MAX_SLOTS = 16
#: The most of a file one read carries, and what a stream starts with: the
#: newest bytes, since each line is a snapshot and a later one replaces it.
PROGRESS_READ_MAX = 64 * 1024

#: A slot's identity within its job: ``(kind, id)``.
Slot = tuple[str, str]

_FRACTION = re.compile(r"^(\d+(?:\.\d+)?)\s*/\s*(\d+(?:\.\d+)?)(?:\s+(.*))?$", re.S)
_PERCENT = re.compile(r"^(\d+(?:\.\d+)?)\s*%(?:\s+(.*))?$", re.S)
_NUMBERS = ("done", "total", "percent")
_TEXTS = ("label", "message")
_ENDED = ("done", "error")
# C0 but tab (made a space), DEL and C1, the bidirectional marks and
# overrides, which could make one line read as another, the line and
# paragraph separators, which break a line where none was written, and the
# zero-width and invisible characters, which hide text inside text, and the
# surrogates: a JSON escape can name half a pair, which no UTF-8 holds, so
# the snapshot would keep it and every progress read of the thread fail.
_STRIP = dict.fromkeys(
    [*range(0x00, 0x09), *range(0x0A, 0x20), *range(0x7F, 0xA0)]
    + [0x061C, 0x200E, 0x200F, *range(0x202A, 0x202F), *range(0x2066, 0x206A)]
    + [0x2028, 0x2029, *range(0x200B, 0x200E), *range(0x2060, 0x2065), 0xFEFF]
    + [*range(0xD800, 0xE000)]
)
_STRIP[0x09] = " "


# -- Parsing ------------------------------------------------------------------


def parse_line(line: str) -> ProgressRecord | None:
    """One progress line as its record, or None for a line to drop.

    A JSON object keeps the fields the protocol names, each checked; any
    other text is shorthand: ``[id] N/M rest``, ``[id] P% rest`` or
    ``[id] rest``, the ``[id] `` prefix optional."""
    if len(line.encode("utf-8", "surrogatepass")) > LINE_MAX:
        return None
    line = line.strip()
    if not line:
        return None
    if line.startswith("{"):
        try:
            raw = json.loads(line)
        except (ValueError, RecursionError):
            return None
        return _checked(raw) if isinstance(raw, dict) else None
    slot_id = ""
    if m := _PREFIX.match(line):
        slot_id, line = m[1], m[2]
    if m := _FRACTION.match(line):
        return _checked({"id": slot_id, "done": float(m[1]), "total": float(m[2]), "message": m[3]})
    if m := _PERCENT.match(line):
        return _checked({"id": slot_id, "percent": float(m[1]), "message": m[2]})
    return _checked({"id": slot_id, "message": line})


def _checked(raw: Mapping[str, Any]) -> ProgressRecord | None:
    # The writer's rule, so its rewrite of the file keeps what this reads.
    slot = _slot_key(raw)
    if slot is None:
        return None
    fields: dict[str, Any] = {"kind": slot[0], "id": slot[1]}
    for name in _NUMBERS:
        if (number := _number(raw.get(name))) is not None:
            fields[name] = number
    for name in _TEXTS:
        if (text := _clean_text(raw.get(name))) is not None:
            fields[name] = text
    if raw.get("state") in STATES:
        fields["state"] = raw["state"]
    if _keeps_data(data := raw.get("data")):
        fields["data"] = data
    # Every field is checked above; validating again would only cost.
    return ProgressRecord.model_construct(**fields)


def _number(value: Any) -> int | float | None:
    """A finite number, an int where it is integral; None for anything else."""
    if isinstance(value, bool) or not isinstance(value, numbers.Real):
        return None
    try:
        value = float(value)
    except OverflowError:
        return None
    if not math.isfinite(value):
        return None
    return int(value) if value.is_integer() else value


def _clean_text(value: Any) -> str | None:
    """A text field as shown: a string or number, control characters and
    bidirectional overrides taken out, cut to ``TEXT_MAX``; None if empty."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return None
    text = str(value).translate(_STRIP).strip()[:TEXT_MAX]
    return text or None


# -- The cursor ---------------------------------------------------------------


@dataclass
class _SlotState:
    record: ProgressRecord
    #: When the slot's last line was read, in the cursor's own count of
    #: lines: an ended slot makes room for a new one oldest first.
    seen_at: int


class Taken(NamedTuple):
    """What one read changed: the last record of each slot it changed, in
    the order each first appeared in it, and the slots it evicted for newer
    ones. A reader downstream removes those first, then takes the records,
    so it frees the room the cursor freed; a slot in both was evicted and
    opened again, a new slot that replaces the old."""

    records: list[ProgressRecord]
    removed: list[Slot]


@dataclass
class ProgressCursor:
    """How far one reader has read a job's progress file (the file's inode,
    the byte offset past its last whole line, and the size it last saw),
    and the slots it has seen."""

    inode: int | None = None
    offset: int = 0
    seen: int = 0
    _slots: dict[Slot, _SlotState] = field(default_factory=dict)
    _lines_read: int = 0

    @property
    def asks(self) -> ProgressFrom:
        """The generation, offset and size the next read reads past."""
        return ProgressFrom(self.inode, self.offset, self.seen)

    def continues(self, read: ProgressRead) -> bool:
        """Whether ``read`` holds only what was written since the last one:
        the same file, read on from where the cursor was. A read that
        started over (another file, as a rotation renames in, or one cut)
        holds lines its writer wrote before, copies a rotation kept
        included, which say nothing of the writer now."""
        return (
            self.inode is not None
            and read.inode == self.inode
            and read.start >= max(self.offset - 1, 0)
        )

    def take(self, read: ProgressRead | None, *, replay: bool = False) -> Taken:
        """The last record of each slot ``read`` changed, in the order each
        first appeared in it, so slots read together keep the order the file
        opened them in, and the slots it evicted. The cursor moves past the
        last whole line, so a line still being written is read whole next
        time. ``replay`` says the read is what the file already held, read
        again by a reader starting over (``_apply``)."""
        return self._apply(self._lines(read) if read is not None else (), replay)

    def take_lines(self, lines: Iterable[str], *, replay: bool = False) -> Taken:
        """As ``take``, for whole lines a stream delivered (``TailSplit``):
        the stream, not the cursor, keeps the place."""
        return self._apply((r for r in map(parse_line, lines) if r is not None), replay)

    def seed(self, shown: Iterable[ProgressRecord]) -> None:
        """Hold the slots a reader downstream already shows, the one changed
        longest ago first, in place of those this cursor has seen. A reader
        that starts over reads only the file's newest bytes, which may name
        none of them, so without this it would admit slots they leave no
        room for, and turn away the end of one it holds."""
        self._slots = {}
        for record in shown:
            self._lines_read += 1
            self._slots[record.slot] = _SlotState(record, self._lines_read)

    def _apply(self, records: Iterable[ProgressRecord], replay: bool = False) -> Taken:
        # Only an ended slot is evicted, so what an evicted slot last showed
        # is gone with it: it is named, not handed on. One that comes back
        # within the read is a new slot, placed where it came back, and
        # what it held before is not its own.
        #
        # A replay is lines the file held before the read began, read over
        # slots already held, which stand for where those lines led: a slot
        # they evicted long ago (A, for B) evicts B again, and B's own line
        # then evicts A. A slot held before the replay that the backlog
        # evicts and opens again is the same slot once a record it held
        # comes back after the eviction; one whose record never does was
        # opened again since those slots were shown (a stream that dropped
        # meanwhile), a replacement that keeps none of the old one's data.
        before = {slot: state.record for slot, state in self._slots.items()} if replay else {}
        reopened: set[Slot] = set()
        changed: dict[Slot, ProgressRecord] = {}
        removed: dict[Slot, None] = {}
        for record in records:
            out = self._admit(record.slot)
            if out is False:
                continue
            if out is not None:
                changed.pop(out, None)
                removed[out] = None
                if out in before:
                    reopened.add(out)
            earlier = changed.get(record.slot)
            if earlier is not None and record.data is None and earlier.data is not None:
                # A line with no data keeps the slot's last, as every reader
                # downstream does; folded away, that data would be lost.
                record = record.model_copy(update={"data": earlier.data})
            if record.slot in reopened and record == before[record.slot]:
                reopened.discard(record.slot)
            self._lines_read += 1
            self._slots[record.slot] = _SlotState(record, self._lines_read)
            changed[record.slot] = record
        return Taken(
            list(changed.values()),
            [
                slot
                for slot in removed
                if not (slot in before and slot in changed and slot not in reopened)
            ],
        )

    def _lines(self, read: ProgressRead) -> Iterator[ProgressRecord]:
        whole, newline, partial = read.text.rpartition("\n")
        continued = read.inode == self.inode and read.start == max(self.offset - 1, 0)
        self.inode, self.seen = read.inode, read.size
        if not newline:
            # Nothing whole yet. A read that started over (another file, or
            # one cut) is read again from where it began, not from a place
            # in a file it no longer is.
            if not continued:
                self.offset = read.start
            return
        # The cursor's offset is just past the last newline. A byte that is
        # not UTF-8 came decoded as U+FFFD, three bytes, so it is counted
        # from the side that holds none: from the text's start, unless its
        # whole lines hold one, else back from where the shell says it
        # ended. A read that stops inside a character leaves one in what
        # follows the newline, which counted would move the place back into
        # the line before, read again as new.
        if "�" in whole:
            self.offset = read.size - len(partial.encode("utf-8", "surrogateescape"))
        else:
            self.offset = read.start + len(whole.encode("utf-8", "surrogateescape")) + 1
        lines = whole.split("\n")
        if read.start > 0:
            # A read past the start begins one byte early, on the newline
            # that ends the line before, which leaves an empty first piece;
            # anything else there is the tail of a line read from its middle.
            # Either way the first piece goes.
            lines = lines[1:]
        for line in lines:
            record = parse_line(line)
            if record is not None:
                yield record

    def _admit(self, slot: Slot) -> Slot | bool | None:
        """Whether a record for ``slot`` is kept: None to keep it, the slot
        it evicts to make room, or False to drop it."""
        evicted = admit(self._slots, slot, lambda s: s.record.ended, lambda s: s.seen_at)
        if evicted is not None and evicted is not False:
            del self._slots[evicted]
        return evicted


def admit(
    slots: Mapping[Slot, Any],
    slot: Slot,
    ended: Callable[[Any], bool],
    age: Callable[[Any], float],
) -> Slot | bool | None:
    """Whether a job holding ``slots`` takes a record for ``slot``, past
    ``MAX_SLOTS``: None when there is room, the oldest ended slot to evict
    for it, or False when every slot still runs. The cursor's rule, whose
    evictions every reader downstream removes as named. A new cursor is
    seeded with the slots the publisher shows (``ProgressCursor.seed``) and
    takes nothing before, so the publisher, which applies the same rule,
    decides as the cursor did."""
    if slot in slots or len(slots) < MAX_SLOTS:
        return None
    done = [(age(state), key) for key, state in slots.items() if ended(state)]
    return min(done)[1] if done else False


# -- Held reads ---------------------------------------------------------------


@dataclass(frozen=True)
class ProgressRead:
    """New bytes of a job's progress file: ``text`` starts at byte ``start``
    of the file with inode ``inode``, which was ``size`` bytes. A read past
    byte 0 starts one byte early, so its text begins with a newline unless
    its first line is the tail of one."""

    text: str
    start: int
    size: int
    inode: int | None = None


@dataclass(frozen=True)
class ProgressFrom:
    """How far a reader has read a job's progress file: the file's inode,
    None before it has seen one, the offset past its last whole line, and
    the size it last saw, so a file that ends in a line still being written
    is not read again until it grows. A file of another inode, or shorter
    than the offset, is another file, read from its start."""

    inode: int | None = None
    offset: int = 0
    seen: int = 0


# ``jc FILE GEN SEEN`` succeeds when the progress file is another file than
# generation GEN (inode) or is not SEEN bytes long: it grew, or was replaced
# or cut. ``jv DIR GEN FROM SEEN`` then prints its inode, size and where the
# text starts, then the text past FROM, at most the cap's newest bytes,
# starting one byte early so the reader can tell a whole first line from a
# tail; a file of another generation, or shorter than FROM, is read from its
# start, and one still SEEN bytes long prints nothing. An ``E`` section ends
# the text, so nothing trimming a reply's end can eat its last newline. Each
# look costs one ``ls -iln`` fork, whose inode is field 1 and size field 6
# in GNU, BSD and BusyBox alike, read through the function's own positional
# parameters; a job that wrote no progress costs none (``-s``), and only a
# regular file is read, never what a symlink names.
_PROGRESS_SH = (
    'jf() { [ -f "$1" ] && [ ! -h "$1" ] && [ -s "$1" ]; }\n'
    'jc() { jf "$1" || return 1; local g=$2 o=$3; set -- $(ls -iln "$1"); '
    '[ "$1" != "$g" ] || [ "$(( $6 + 0 ))" != "$o" ]; }\n'
    f'jv() {{ local d="$1/{PROGRESS_FILE}" G=$2 f=$3 S=$4 n g s; jf "$d" || return 0; '
    'set -- $(ls -iln "$d"); n=$1; g=$(( $6 + 0 )); '
    '[ "$n" != "$G" ] || [ $g != $S ] || return 0; '
    '[ "$n" = "$G" ] && [ $g -ge $f ] || f=0; [ $g -gt $f ] || return 0; '
    f's=$f; [ $((g - s)) -le {PROGRESS_READ_MAX} ] || s=$((g - {PROGRESS_READ_MAX})); '
    '[ $s = 0 ] || s=$((s - 1)); '
    'printf "\\n%s P %s %s %s\\n" "$N" "$n" "$g" "$s"; '
    'tail -c +$((s + 1)) "$d" | head -c $((g - s)); printf "\\n%s E\\n" "$N"; }\n'
)


def _gen(read_from: ProgressFrom) -> str:
    """A generation as a shell word: ``''`` for a reader that has seen no file."""
    return "''" if read_from.inode is None else str(int(read_from.inode))


def _place(read_from: ProgressFrom) -> str:
    """Where a reader is, as the shell words ``GEN FROM SEEN``."""
    return f"{_gen(read_from)} {max(int(read_from.offset), 0)} {max(int(read_from.seen), 0)}"


def progress_script(
    jobs: Sequence[tuple[str, str, ProgressFrom]],
    nonce: str,
    *,
    hold_s: int = 0,
    tick_s: int = 1,
) -> str:
    """Read what each job's progress file holds past its reader's place:
    ``jobs`` are ``(command_id, state_dir, read_from)``. With ``hold_s``, the
    read waits until any file holds more than its reader last saw, looked at
    every ``tick_s`` (a whole number of seconds) after a first sleep, or the
    hold runs out (the last sleep cut to end with it), so a file that grows
    all the time costs an exec a tick, not one a round trip, and one that
    ends in an unfinished line costs none. Each job that gained is named (``J``) and followed by what it
    gained (``P``). Reads and writes nothing else: an exec given up leaves
    nothing behind."""
    lines = [f"{_PREAMBLE}N={nonce}\n{_PROGRESS_SH}"]
    words = " ".join(f"{_q(d)} {_place(f)}" for _, d, f in jobs)
    if hold_s > 0 and words:
        lines.append(
            'jg() { while [ $# -gt 3 ]; do '
            f'! jc "$1/{PROGRESS_FILE}" "$2" "$4" || return 0; shift 4; done; return 1; }}\n'
            f"i=0; while [ $i -lt {int(hold_s)} ]; do w={int(tick_s)}; "
            f"[ $((i + w)) -le {int(hold_s)} ] || w=$(({int(hold_s)} - i)); "
            f"sleep $w; i=$((i + w)); ! jg {words} || break; done\n"
        )
    for command_id, state_dir, read_from in jobs:
        lines.append(
            f'printf "\\n%s J %s\\n" "$N" {_q(command_id)}; '
            f"jv {_q(state_dir)} {_place(read_from)}\n"
        )
    lines.append('printf "\\n%s Z\\n" "$N"\n')
    return "".join(lines)


def parse_progress_reply(result: ExecResult, nonce: str) -> dict[str, ProgressRead]:
    """What a ``progress_script`` read found, by command id: only the jobs
    whose file held more, each from its ``P <inode> <size> <start>``
    section. A section shorter than its size less its start was cut while
    it was read (truncated between the ``ls`` and the ``tail``) and is left
    out: taken, it would move the cursor past lines it never carried, and a
    file grown back to that size would not be read again."""
    _, _, sections = _reply(result, nonce, "Z", "Progress read", size=1)
    reads: dict[str, ProgressRead] = {}
    current = None
    for fields, body in sections:
        if fields[:1] == ["J"] and len(fields) >= 2:
            current = fields[1]
        elif current is not None and fields[:1] == ["P"] and len(fields) >= 4:
            inode, size, start = _int(fields[1]), _int(fields[2]), _int(fields[3])
            if inode is None or size is None or start is None:
                continue
            # A byte not UTF-8 reads as U+FFFD, three bytes, so a whole
            # reply never measures short.
            if len(body.encode("utf-8", "surrogateescape")) < size - start:
                continue
            reads[current] = ProgressRead(body, start, size, inode)
    return reads


# -- The stream ---------------------------------------------------------------


def progress_stream_script(state_dirs: Sequence[str], nonce: str, *, life_s: int) -> str:
    """One long-lived process that streams every named job's progress file as
    it grows: ``tail -F`` over them all, from each file's newest
    ``PROGRESS_READ_MAX`` bytes and the one before them (``_STREAM_READ``),
    ``-s 0.1`` where the tail takes it (GNU and
    BusyBox; on an overlay filesystem GNU's tail otherwise polls once a
    second) and kqueue where it does not (BSD). It ends itself after
    ``life_s``, so a reader that died leaves nothing running past that: the
    watchdog starts first, so nothing the script does after it can outlive
    it, and it ends the process by the pid the script itself has (under a
    framed command ``$$`` is the outer shell's, hence ``BASHPID`` and the
    portable fallback). Before the tail, one ``S`` line a file,
    ``<nonce> S <index> <size>``, says how large each was, so a reader drops
    the first line of one larger than what the tail sends, then a
    ``<nonce> B`` line. A file that fits may still outgrow it before the
    tail opens it (the sizes are all read first, a fork or two a file), so
    its ``S`` line adds its first line's ``cksum`` (checksum and length): a
    first line the tail sends that matches is the file's own, whole. A file is followed only while it is a regular file
    or not there yet (``tail -F`` opens it once the job writes it): never a
    symlink, a FIFO or a device, which would hang or read what is not the
    job's, and nothing is created, so a job directory being removed is not
    brought back. ``/dev/null`` rides along so even one file is headed
    ``==> path <==``."""
    files = [f"{d}/{PROGRESS_FILE}" for d in state_dirs]
    lines = [
        f"{_PREAMBLE}N={nonce}\n"
        "P=${BASHPID:-$(exec sh -c 'echo $PPID')}\n"
        f"( i=0; while kill -0 $P 2>/dev/null; do sleep 5; i=$((i+5)); "
        f"[ $i -lt {int(life_s)} ] || {{ kill $P 2>/dev/null; break; }}; done ) "
        "</dev/null >/dev/null 2>&1 &\n"
        'jz() { [ -f "$1" ] || { echo 0; return; }; local f=$1 z; set -- $(ls -iln "$f"); '
        "z=$(( ${6:-0} + 0 )); "
        f"if [ $z -gt 0 ] && [ $z -le {_STREAM_READ} ]; then "
        'echo "$z $(head -n 1 "$f" | cksum)"; else echo $z; fi; }\n'
        "set --\n"
    ]
    for i, f in enumerate(files):
        lines.append(
            f"if [ ! -h {_q(f)} ] && {{ [ -f {_q(f)} ] || [ ! -e {_q(f)} ]; }}; then "
            f'set -- "$@" {_q(f)}; printf "%s S {i} %s\\n" "$N" "$(jz {_q(f)})"; fi\n'
        )
    lines.append(
        'printf "%s B\\n" "$N"\n'
        "T=; ! tail -s 0.1 -c 0 /dev/null >/dev/null 2>&1 || T='-s 0.1'\n"
        # Its stderr goes nowhere: nothing reads it, and tail writes a line
        # there each time a file is cut or replaced, which the job controls.
        f'exec tail $T -c {_STREAM_READ} -F "$@" /dev/null 2>/dev/null\n'
    )
    return "".join(lines)


#: What a stream's ``tail`` starts each file with: its newest
#: ``PROGRESS_READ_MAX`` bytes and the byte before them, as a held read
#: starts one byte early. A file larger than that starts its stream inside a
#: line, whose first piece goes: nothing but that byte when it is the
#: newline before a whole first line, which then goes on.
_STREAM_READ = PROGRESS_READ_MAX + 1
#: Past this size a file whose ``S`` line gives no checksum (no ``cksum``
#: on the computer) has its first line dropped: it may have outgrown
#: ``_STREAM_READ`` by a line before the tail opened it. Below it, such a
#: file's first line is kept on that guess; a file with a checksum is judged
#: by it whatever its size.
_FIRST_LINE_FROM = _STREAM_READ - LINE_MAX


def _cksum_table() -> list[int]:
    table = []
    for i in range(256):
        crc = i << 24
        for _ in range(8):
            crc = ((crc << 1) ^ 0x04C11DB7) if crc & 0x80000000 else crc << 1
            crc &= 0xFFFFFFFF
        table.append(crc)
    return table


_CKSUM = _cksum_table()


def cksum(data: bytes) -> int:
    """POSIX ``cksum``'s checksum of ``data`` (CRC-32, its length folded in)."""
    crc = 0
    for byte in data:
        crc = ((crc << 8) & 0xFFFFFFFF) ^ _CKSUM[(crc >> 24) ^ byte]
    n = len(data)
    while n:
        crc = ((crc << 8) & 0xFFFFFFFF) ^ _CKSUM[(crc >> 24) ^ (n & 0xFF)]
        n >>= 8
    return ~crc & 0xFFFFFFFF


_HEADER = re.compile(rb"^==> (.*) <==$")
#: A line of the stream longer than this is no record and no header; its
#: bytes are counted, never kept.
_STREAM_LINE_MAX = LINE_MAX + 4096


class Piece(NamedTuple):
    """One followed file's whole line, as ``TailSplit`` hands it on: the
    file's index, the line, and whether it is part of the file's backlog,
    what the file already held when the stream began."""

    index: int
    line: str
    backlog: bool


class _Line(NamedTuple):
    """A line of the stream: its file, its bytes (None past the cap) and its
    size. Kept as bytes until it is known whole: ``tail`` may cut a line
    inside a character when it switches files, and the two parts decoded
    apart would each read as U+FFFD."""

    index: int
    text: bytes | None
    size: int


class TailSplit:
    """Splits one ``progress_stream_script`` stream, chunk by chunk, into
    each followed file's whole lines, never holding more of a line than a
    record may be.

    ``tail`` heads a file's bytes with ``==> path <==`` whenever it switches
    files, after a newline of its own but for the first. Only a followed
    path (and ``/dev/null``, which rides along) is a header, so a line a job
    forges can at worst move lines among the jobs this stream follows on one
    computer. A line that a header follows ended in that newline of
    ``tail``'s, not the file's: the file stopped inside it, and its rest
    comes after the file's next header, so the two are joined. A line is
    known whole only once the next line arrives with no header between, so
    the last one is held until then, or until the stream has been quiet
    long enough (``flush``): ``tail`` writes the newline and the header that
    follows it together. A file's first piece is dropped where the file was
    larger than what ``tail`` starts with (``_STREAM_READ``): the byte before
    the newest bytes and the rest of its line, nothing at all when that byte
    ends a line, so a whole line that starts them goes on; where it fit, and
    may have grown past it before ``tail`` opened it, only unless it is the
    file's own first line, as the ``S`` line's checksum says (or that line
    finished since, where it was the whole file, unfinished).

    What ``tail`` sends of a file first is its backlog: the newest bytes it
    already held, up to the size its ``S`` line gave (a file that grew since
    adds newer lines past that, which read as live). Each piece says whether
    it is backlog, and ``in_backlog`` whether more of a file's is to come, so
    a reader can take each file's backlog as one read and show its last
    state rather than replay its oldest first."""

    def __init__(self, nonce: str, paths: Sequence[str]) -> None:
        self._nonce = nonce
        self._index = {path: i for i, path in enumerate(paths)}
        self._index.setdefault("/dev/null", -1)
        self._sizes: dict[int, int] = {}
        #: Each file's first line as its ``S`` line gave it: ``cksum``'s
        #: checksum and length.
        self._heads: dict[int, tuple[int, int]] = {}
        self._started = False
        self._seen: set[int] = set()
        self._skip: set[int] = set()
        #: Files whose first line goes unless it is the file's own: its
        #: checksum and length, and the file's size then.
        self._check: dict[int, tuple[int, int, int]] = {}
        self._current: int | None = None
        self._backlog: dict[int, int] = {}
        self._buffer = bytearray()
        self._over = 0
        self._held: _Line | None = None
        self._parts: dict[int, tuple[bytes | None, bool]] = {}

    @property
    def started(self) -> bool:
        """Whether the sizes are read and the tail's own output has begun."""
        return self._started

    @property
    def backlog_size(self) -> int:
        """The bytes of every file's backlog together, as the sizes said."""
        return sum(min(size, _STREAM_READ) for size in self._sizes.values())

    @property
    def holding(self) -> bool:
        """Whether a line waits to be known whole (``flush``)."""
        return self._held is not None

    def feed(self, chunk: bytes) -> list[Piece]:
        """The whole lines a chunk of the stream completes."""
        out: list[Piece] = []
        start = 0
        while (end := chunk.find(b"\n", start)) >= 0:
            self._take(chunk[start:end])
            out += self._line(*self._cut())
            start = end + 1
        self._take(chunk[start:])
        return out

    def flush(self) -> list[Piece]:
        """The held line, whole: the stream has been quiet since it came."""
        held, self._held = self._held, None
        piece = self._release(held) if held is not None else None
        return [piece] if piece is not None else []

    def in_backlog(self, index: int) -> bool:
        """Whether more of file ``index``'s backlog is still to come."""
        return self._backlog.get(index, 0) > 0

    def end_backlog(self, index: int) -> None:
        """Take file ``index``'s backlog as over, short of its size: the file
        was cut after its size was read, so the rest never comes, and what
        it writes next is live."""
        self._backlog[index] = 0

    def _take(self, part: bytes) -> None:
        if self._over or len(self._buffer) + len(part) > _STREAM_LINE_MAX:
            self._over += len(self._buffer) + len(part)
            self._buffer.clear()
        else:
            self._buffer += part

    def _cut(self) -> tuple[bytes | None, int]:
        if self._over:
            size, self._over = self._over, 0
            return None, size
        line = bytes(self._buffer)
        self._buffer.clear()
        return line, len(line)

    def _line(self, text: bytes | None, size: int) -> list[Piece]:
        if not self._started:
            if text is not None:
                self._preamble(text.decode("utf-8", "replace").split())
            return []
        # Only a header starts so; the match is the cost of every line.
        m = _HEADER.match(text) if text is not None and text.startswith(b"==> ") else None
        path = m[1].decode("utf-8", "replace") if m else None
        if path is not None and path in self._index:
            self._header(self._index[path])
            return []
        held, self._held = self._held, None
        out = [p for p in [self._release(held) if held else None] if p is not None]
        if self._current is not None and self._current >= 0:
            self._held = _Line(self._current, text, size)
        return out

    def _preamble(self, fields: list[str]) -> None:
        if fields[:2] == [self._nonce, "S"] and len(fields) >= 4:
            try:
                index, size = int(fields[2]), int(fields[3])
            except ValueError:
                return
            self._sizes[index] = size
            self._backlog[index] = min(size, _STREAM_READ)
            if len(fields) >= 6 and fields[4].isdigit() and fields[5].isdigit():
                self._heads[index] = (int(fields[4]), int(fields[5]))
        elif fields == [self._nonce, "B"]:
            self._started = True

    def _header(self, index: int) -> None:
        held, self._held = self._held, None
        if held is not None:
            # Ended by tail's own newline: the file stopped inside it.
            self._count(held.index, held.size)
            before, backlog = self._parts.get(held.index, (b"", self._in(held.index)))
            if held.text != b"" or held.index in self._parts:
                self._parts[held.index] = (_joined(before, held.text), backlog)
        if index not in self._seen:
            self._seen.add(index)
            size = self._sizes.get(index, 0)
            if size > _STREAM_READ or (size > _FIRST_LINE_FROM and index not in self._heads):
                self._skip.add(index)
            elif size > 0 and index in self._heads:
                # Whole if the tail started at the file's start: its first
                # line is then the one the S line names. A file that grew
                # past the tail's start meanwhile starts inside a line.
                self._check[index] = (*self._heads[index], size)
        self._current = index

    def _release(self, held: _Line) -> Piece | None:
        """A held line, known whole, as its file's piece."""
        backlog = self._in(held.index)
        self._count(held.index, held.size + 1)
        text = held.text
        if held.index in self._parts:
            before, backlog = self._parts.pop(held.index)
            text = _joined(before, text)
        if held.index in self._skip:
            self._skip.discard(held.index)
            return None
        head = self._check.pop(held.index, None)
        if head is not None and not _is_head(text, head):
            return None
        if not text:
            return None
        return Piece(held.index, text.decode("utf-8", "replace"), backlog)

    def _in(self, index: int) -> bool:
        return self._backlog.get(index, 0) > 0

    def _count(self, index: int, size: int) -> None:
        left = self._backlog.get(index, 0)
        if left > 0:
            self._backlog[index] = left - size


def _is_head(text: bytes | None, head: tuple[int, int, int]) -> bool:
    """Whether ``text`` is the line ``cksum`` gave as a file's first: that
    line whole, or, where it was the whole file and unfinished (no newline,
    the writer still writing it), that line finished since."""
    if text is None:
        return False
    crc, length, size = head
    line = text + b"\n"
    if len(line) == length and cksum(line) == crc:
        return True
    return length == size and len(text) >= length and cksum(text[:length]) == crc


def _joined(before: bytes | None, after: bytes | None) -> bytes | None:
    """Two parts of one line; None once either is past the cap."""
    if before is None or after is None:
        return None
    line = before + after
    return line if len(line) <= _STREAM_LINE_MAX else None
