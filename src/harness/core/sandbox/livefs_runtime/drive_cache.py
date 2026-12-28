"""The Drive's bytes on the computer's disk, one file per sha256: whole files,
and large binaries a block at a time while they are being read.

Locking: every change to what the cache holds, and every fetch's start,
join, cancel and end (``drive_fetch``), happens under ``Cache.lock``, which
is never held across a network request or a wait for one; and room for a
file being written is made before that file's own lock is taken, so nothing
takes ``Cache.lock`` while it holds another lock.

Kept in root's private directory, not in a workspace folder: it is a cache of
what the server holds, so it must outlive a daemon restart (or every restart
would fetch the whole Drive again) but never be backed up, searched or
edited as the user's files. A whole file is ``objects/<sha[:2]>/<sha>`` and
never changes once there. A large binary being read is a sparse file in
``objects/partial/``, holding the blocks read so far; once every block
arrived and the bytes match the digest it is renamed into place, which
keeps its inode, so the descriptors reading it stay valid. Each partial file
is held under ``flock`` by the daemon filling it, so a daemon starting
removes exactly those no running daemon holds, whatever its pid. Which
blocks a partial file holds lives in memory only: keeping a map on disk
would mean writing it before every eviction, or trusting one that may name
blocks a crash left as holes.

One budget for binaries, whole files and blocks alike, counted with every
fetch's claim before a byte is fetched (``claim``), and one order to evict
them in, by last use. Every write first leaves ``reserve`` bytes free on the
filesystem; text is evicted only to keep that, after every binary that may
go, and once some has had to go the cache no longer holds all of it
(``missing_text``), so text is fetched on demand as binaries are. Content
used within ``GRACE_S`` is not evicted for the cache's own sake: a save or a
prefetch stores it a moment before the manifest names it.

The disk is the computer's, and everything here can be fetched again, so
binaries take only what nothing else wants. They fill no further than
``cushion``, twice the reserve, and when another program's files cut into
that they are given back a moment later (``yield_room``, a few times a
second), whatever was used last and even mid-check against its digest: a
program that fails for want of room costs more than a file downloaded twice.
That is what lets the budget be most of the disk (``budget_for``).
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import hashlib
import os
import secrets
import tempfile
import threading
import time
from collections import Counter, OrderedDict
from typing import Any

from .drive_disk import punch, sha256_fd
from .drive_tree import sha256_or_none

#: What the cache holds and evicts of a large binary. A columnar reader
#: takes one column's chunk (about 0.5 MB in a DuckDB Parquet) from each row
#: group; at 1 MiB a one-column scan of a 5 GB file fetches 1.7 GB, at
#: 4 MiB the whole file.
BLOCK = 1 << 20
#: Descriptors of whole files kept open for reads, most recently used last.
FD_OPEN = 64
#: Free bytes left on the filesystem: this share of it, within these bounds.
RESERVE_SHARE = 0.05
RESERVE_MIN = 512 * 1024 * 1024
RESERVE_MAX = 3 * 1024 * 1024 * 1024
#: Binaries held at most, as a share of what the disk has for them: its free
#: bytes, and those they already take. A 20 GB dataset read twice is
#: downloaded once on a 50 GB disk; the rest is the person's own files'.
BUDGET_SHARE = 0.6
#: A filesystem larger than any computer's own disk is a machine's the
#: sandbox shares (Docker on someone's laptop), which this must not fill:
#: once the sandbox stops, nothing is left running to give the room back.
OWN_DISK_MAX = 128 * 1024 * 1024 * 1024
SHARED_BUDGET = 2 * 1024 * 1024 * 1024
GRACE_S = 60.0
#: A temp file older than this is a write cut short: no daemon writes one
#: for so long.
TMP_STALE_S = 600.0

_Unit = tuple[str, int | None]


def budget_for(total: int, room: int, *, shared: bool = False) -> int:
    """The binary budget on a filesystem of ``total`` bytes with ``room`` for
    binaries: what is free, and what they already take. ``shared``: the disk
    is a machine's, however small (Docker Desktop's is 64 GB)."""
    if shared or total > OWN_DISK_MAX:
        return min(SHARED_BUDGET, room // 5)
    return int(room * BUDGET_SHARE)


def drop_all(root: str) -> None:
    """Remove what a store holds, text too: a file here does not say which it
    is, and all of it can be fetched again. The folders stay, for a daemon a
    program still holds a file open on."""
    for folder, _, names in os.walk(os.path.join(root, "objects")):
        for name in names:
            with contextlib.suppress(OSError):
                os.unlink(os.path.join(folder, name))


def _reserve_of(st: os.statvfs_result) -> int:
    return min(max(RESERVE_MIN, int(st.f_blocks * st.f_frsize * RESERVE_SHARE)), RESERVE_MAX)


def _digest(sha: str) -> str:
    """``sha`` as a file name, only when it is a sha256: digests come from
    the server (``drive_tree.sha256_or_none`` checks them there too)."""
    if sha256_or_none(sha) is None:
        raise OSError(errno.EIO, "not a sha256")
    return sha


class _CalledOff(Exception):
    """A digest no longer worth finishing: the disk took back a block of it."""


class Item:
    """One sha256 held here, whole (``have`` is None) or in part."""

    __slots__ = ("sha", "size", "text", "path", "fd", "users", "used", "have", "dark", "fetching",
                 "using", "readahead", "finishing", "gone")

    def __init__(self, sha: str, size: int, path: str, used: float, have: bytearray | None = None,
                 fd: int | None = None) -> None:
        self.sha = sha
        self.size = size
        self.text = False
        self.path = path
        self.fd = fd
        #: Threads using ``fd`` now (a read's pread, a fetch's writes): it is
        #: closed only once none is.
        self.users = 0
        self.used = used
        #: Of a partial file, each block held (1) or not.
        self.have = have
        #: Bytes cut fetches left on a disk that cannot punch them out:
        #: counted held, freed only with the whole file (``_count_dark``).
        self.dark = 0
        #: Blocks being fetched, to the fetch (``drive_fetch``'s).
        self.fetching: dict[int, Any] = {}
        #: Blocks a read is between its wait and its pread of: never evicted.
        self.using: Counter[int] = Counter()
        #: Its readers' streams (``drive_readahead``).
        self.readahead: Any = None
        #: The check against its digest under way (``finish``). While it is,
        #: a block goes only to whatever else needs the disk, which calls the
        #: check off.
        self.finishing: object | None = None
        self.gone = False

    @property
    def whole(self) -> bool:
        return self.have is None


class Cache:
    def __init__(self, root: str, budget: int | None = None, reserve: int | None = None, *,
                 block: int = BLOCK, counts: Counter[str] | None = None, shared: bool = False) -> None:
        """``budget`` and ``reserve``: bytes, or None to go by the disk, which
        is a machine's own when ``shared``."""
        self.root = root
        self.counts: Counter[str] = counts if counts is not None else Counter()
        self.objects = os.path.join(root, "objects")
        self.partials = os.path.join(self.objects, "partial")
        self.tmp = os.path.join(root, "tmp")
        self._budget = budget
        self.block = block
        self._reserve = reserve
        self._shared = shared
        self.lock = threading.Lock()
        self._items: dict[str, Item] = {}
        #: Binary units by last use, least recent first: (sha, None) for a
        #: whole binary, (sha, i) for a block of a partial one.
        self._lru: OrderedDict[_Unit, None] = OrderedDict()
        #: Bytes of binaries held, whole and in blocks.
        self.binaries = 0
        #: Bytes claimed for fetches and writes not landed yet.
        self.claimed = 0
        #: Whole files with a descriptor open, least recently read first.
        self._open: OrderedDict[str, Item] = OrderedDict()
        self.missing_text = False
        #: Writes refused for room, since start.
        self.refused = 0

    def _path(self, sha: str) -> str:
        return os.path.join(self.objects, sha[:2], _digest(sha))

    # --- start ----------------------------------------------------------------

    def scan(self) -> None:
        """Learn what an earlier daemon left. A temp file is a write cut short;
        a partial file no running daemon holds is a read cut short."""
        for folder in (self.objects, self.partials, self.tmp):
            os.makedirs(folder, mode=0o700, exist_ok=True)
        now = time.time()
        for name in os.listdir(self.tmp):
            path = os.path.join(self.tmp, name)
            with contextlib.suppress(OSError):
                # A daemon this one replaces may still be writing a new one.
                if now - os.stat(path).st_mtime >= TMP_STALE_S:
                    os.unlink(path)
        for name in os.listdir(self.partials):
            path = os.path.join(self.partials, name)
            with contextlib.suppress(OSError):
                fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    os.unlink(path)
                except BlockingIOError:
                    pass  # a daemon this one replaces is still reading it
                finally:
                    os.close(fd)
        items = {item.sha: item for item in map(self._found, self._whole_files().values()) if item}
        with self.lock:
            self._items = items
            self._lru = OrderedDict(((s, None), None) for s, _ in sorted(items.items(), key=lambda kv: kv[1].used))
            self.binaries = sum(i.size for i in items.values())

    def _whole_files(self) -> dict[str, os.DirEntry]:
        found: dict[str, os.DirEntry] = {}
        for bucket in os.listdir(self.objects):
            if bucket == "partial":
                continue
            with contextlib.suppress(OSError), os.scandir(os.path.join(self.objects, bucket)) as it:
                found.update((entry.name, entry) for entry in it if sha256_or_none(entry.name))
        return found

    @staticmethod
    def _found(entry: os.DirEntry) -> Item | None:
        try:
            st = entry.stat(follow_symlinks=False)
        except OSError:
            return None
        return Item(entry.name, st.st_size, entry.path, st.st_mtime)

    def reconcile(self) -> None:
        """Hold what the disk does. The daemon this one replaced serves on for
        as long as a program keeps a file open on it, evicting and storing in
        the same folders: a file it removed would count as room still to give,
        and one it left would have no one to give it back. ``collect`` then
        sorts text from binaries."""
        with self.lock:
            known = [item for item in self._items.values() if item.have is None]
        found = self._whole_files()
        added = [item for sha, entry in found.items() if sha not in self._items and (item := self._found(entry))]
        with self.lock:
            for item in known:
                if item.sha not in found:
                    self._forget(item)
            for item in added:
                if item.sha not in self._items:
                    self._items[item.sha] = item
                    self._lru[(item.sha, None)] = None
                    self._lru.move_to_end((item.sha, None), last=False)
                    self.binaries += item.size

    def drop_partials(self) -> None:
        """The daemon ends: only its memory says which blocks these hold."""
        with self.lock:
            for item in [x for x in self._items.values() if x.have is not None]:
                self._drop(item)

    # --- what is held -------------------------------------------------------

    def has(self, sha: str | None) -> bool:
        item = self._items.get(sha) if sha is not None else None
        return item is not None and item.have is None

    def files(self) -> int:
        with self.lock:
            return sum(1 for i in self._items.values() if i.have is None)

    def bytes_held(self) -> int:
        with self.lock:
            return self.binaries + sum(i.size for i in self._items.values() if i.text)

    def _touch(self, item: Item, unit: _Unit) -> None:
        item.used = time.time()
        if not item.text and unit in self._lru:
            self._lru.move_to_end(unit)

    # --- room -----------------------------------------------------------------

    def reserve(self) -> int:
        if self._reserve is not None:
            return self._reserve
        try:
            st = os.statvfs(self.root)
        except OSError:
            return RESERVE_MIN
        return _reserve_of(st)

    @property
    def budget(self) -> int:
        """Binaries held at most: as the disk is now, so it grows when other
        files go."""
        if self._budget is not None:
            return self._budget
        try:
            st = os.statvfs(self.root)
        except OSError:
            return 0
        return budget_for(st.f_blocks * st.f_frsize, self.free() + self.binaries, shared=self._shared)

    def cushion(self) -> int:
        """Free bytes binaries leave, and give way to restore. Above the
        reserve, so a program writing fast has seconds of room left when its
        files are noticed, and so a save still finds the reserve untouched."""
        return 2 * self.reserve()

    def free(self) -> int:
        try:
            st = os.statvfs(self.root)
        except OSError:
            return 0
        return st.f_bavail * st.f_frsize

    def claim(self, size: int, *, binary: bool = True) -> bool:
        """Set ``size`` bytes aside for a write about to land, under the
        binary budget and the cushion (a binary's) or the disk's reserve (a
        text's), counted with every claim not landed yet, evicting what was
        used least recently to make room. False when there is no room even
        then; the caller writes nothing. Given back with ``unclaim``, or by
        ``landed``."""
        with self.lock:
            for _ in range(2):
                over = self.binaries + self.claimed + size - self.budget if binary else 0
                keep, left = self.reserve(), self.free() - self.claimed - size
                short = (self.cushion() if binary else keep) - left
                if over <= 0 and short <= 0:
                    self.claimed += size
                    return True
                self._evict(max(over, short), text=keep > left)
            return False

    def yield_room(self) -> int:
        """Give binaries back when the disk has less free than the cushion:
        something else on the computer is taking the room. Returns the bytes
        freed. Text stays: a search reads it all, and it is small."""
        with self.lock:
            short = self.cushion() + self.claimed - self.free()
            if short <= 0 or not self.binaries:
                return 0
            freed = self._evict(short, text=False, wanted=True)
        self.counts["yielded_bytes"] += freed
        return freed

    def reclaimable(self, where: str) -> int:
        """Bytes ``yield_room`` would give back, if asked for all, on the disk
        holding ``where``: none when the cache is on another."""
        return self.binaries if self._same_disk(where) else 0

    def unclaim(self, size: int) -> None:
        with self.lock:
            self.claimed = max(self.claimed - size, 0)

    def shortfall(self, size: int, where: str | None = None) -> int:
        """Make room for ``size`` bytes written outside the cache, at ``where``
        (a file being written here, in the journal); how many bytes are still
        missing (0: room). On the cache's own disk it gives back what it can
        first; on another, only that disk's free room counts."""
        if where is not None and not self._same_disk(where):
            try:
                st = os.statvfs(where)
            except OSError:
                return 0
            free = st.f_bavail * st.f_frsize
            return max(size + _reserve_of(st) - free, 0)
        with self.lock:
            short = size + self.reserve() + self.claimed - self.free()
            if short > 0:
                self._evict(short, text=True, wanted=True)
                short = size + self.reserve() + self.claimed - self.free()
            return max(short, 0)

    def _same_disk(self, where: str) -> bool:
        try:
            return os.stat(where).st_dev == os.stat(self.root).st_dev
        except OSError:
            return True

    def _evict(self, need: int, *, text: bool, wanted: bool = False) -> int:
        """Give back ``need`` bytes: binaries by last use, never a block a
        read is about to take or a fetch is filling; nor, unless the room is
        ``wanted`` by something other than this cache, a whole file used
        within ``GRACE_S`` or a block of one being checked; then, only when
        ``text``, text. Returns the bytes freed, as the disk freed them. With
        ``lock``."""
        now = time.time()
        freed = 0
        for unit in list(self._lru):
            if freed >= need:
                break
            sha, i = unit
            item = self._items.get(sha)
            if item is None:
                self._lru.pop(unit, None)  # dropped whole earlier in this pass
                continue
            if i is None:
                if not wanted and now - item.used < GRACE_S:
                    continue
                freed += self._drop(item)
                continue
            if item.using[i] or i in item.fetching or (item.finishing and not wanted):
                continue
            span = self.span(item, i)
            if punch(item.fd, i * self.block, span):
                item.have[i] = 0
                item.finishing = None
                del self._lru[unit]
                self.binaries -= span
                freed += span
                self.counts["block_evicted"] += 1
            elif not item.fetching and not +item.using:
                # No holes on this filesystem: only the whole file gives
                # its disk back, once nothing reads or fills it.
                self.counts["block_evicted"] += sum(item.have)
                freed += self._drop(item)
        for item in [x for x in self._items.values() if x.dark]:
            # Nothing of it may be held, so nothing above led here.
            if freed < need and not (item.fetching or +item.using or item.finishing):
                freed += self._drop(item)
        if text and freed < need:
            for item in sorted((x for x in self._items.values() if x.text and x.have is None), key=lambda x: x.used):
                if freed >= need:
                    break
                if now - item.used < GRACE_S:
                    continue
                self.missing_text = True
                freed += self._drop(item)
        return freed

    def _drop(self, item: Item) -> int:
        """Forget ``item`` and remove its file; the binary bytes that frees.
        With ``lock``."""
        if not item.gone:
            with contextlib.suppress(OSError):
                os.unlink(item.path)
        return self._forget(item)

    def _forget(self, item: Item) -> int:
        """Hold ``item`` no more; the binary bytes it counted. Its descriptor
        closes once no thread uses it. All there is to do for a file found
        gone: by now its name may be another daemon's new copy. With
        ``lock``."""
        if item.gone:
            return 0
        item.gone = True
        item.finishing = None  # a check still reading it would hold its disk
        if self._items.get(item.sha) is item:
            del self._items[item.sha]
        if item.have is None:
            freed = item.size
            self._lru.pop((item.sha, None), None)
            if not item.text:
                self.binaries -= item.size
        else:
            freed = item.dark + sum(self.span(item, i) for i, on in enumerate(item.have) if on)
            for i, on in enumerate(item.have):
                if on:
                    self._lru.pop((item.sha, i), None)
            self.binaries -= freed
        self._open.pop(item.sha, None)
        if item.fd is not None and item.users == 0:
            os.close(item.fd)
            item.fd = None
        return freed

    def span(self, item: Item, i: int) -> int:
        return min(self.block, item.size - i * self.block)

    # --- whole files ----------------------------------------------------------

    def put(self, sha: str, data: bytes, *, text: bool = False) -> bool:
        """Keep ``data`` under ``sha``. False when it is not that content, or
        there is no room for it (the caller serves it from memory then)."""
        if hashlib.sha256(data).hexdigest() != sha:
            return False
        with self.lock:
            item = self._items.get(sha)
            if item is not None and item.have is None:
                self._touch(item, (sha, None))
                return True
        if not self.claim(len(data), binary=not text):
            self.refused += 1
            if text:
                self.missing_text = True
            return False
        try:
            fd, tmp = tempfile.mkstemp(dir=self.tmp)
            try:
                with os.fdopen(fd, "wb") as f:
                    f.write(data)
                os.makedirs(os.path.dirname(self._path(sha)), mode=0o700, exist_ok=True)
                os.replace(tmp, self._path(sha))
            except BaseException:
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
                raise
        except OSError as exc:
            self.unclaim(len(data))
            if exc.errno not in (errno.ENOSPC, errno.EDQUOT):
                raise
            # The disk filled under the check (something else wrote).
            self.refused += 1
            if text:
                self.missing_text = True
            return False
        with self.lock:
            self.claimed = max(self.claimed - len(data), 0)
            self._add_whole(sha, len(data), text)
        return True

    def install(self, sha: str, path: str, size: int) -> bool:
        """Take a file already on this disk (a save's bytes, whole and named
        by their sha256) as the content of ``sha``, by a second name: no
        copy, no fetch back. Not one with holes: it takes less of the disk
        than its size, which is what every count here goes by."""
        with self.lock:
            if self.has(sha):
                return True
        try:
            if os.stat(path).st_blocks * 512 < size:
                return False
            os.makedirs(os.path.dirname(self._path(sha)), mode=0o700, exist_ok=True)
            os.link(path, self._path(sha))
        except FileExistsError:
            pass
        except OSError:
            return False
        with self.lock:
            self._add_whole(sha, size, False)
            over = self.binaries + self.claimed - self.budget
            if over > 0:
                self._evict(over, text=False)
        return True

    def _add_whole(self, sha: str, size: int, text: bool) -> None:
        """With ``lock``. A partial file of the same bytes stays its own
        until it finishes or goes."""
        old = self._items.get(sha)
        if old is not None and old.have is None:
            return
        if old is not None:
            self._drop(old)
        item = self._items[sha] = Item(sha, size, self._path(sha), time.time())
        item.text = text
        if not text:
            self._lru[(sha, None)] = None
            self.binaries += size

    def pread(self, sha: str, size: int, offset: int) -> bytes | None:
        """Bytes of the whole file ``sha``, or None when it is not here. Any
        number of threads at once."""
        with self.lock:
            item = self._items.get(sha)
            if item is None or item.have is not None:
                return None
            if item.fd is None:
                try:
                    item.fd = os.open(item.path, os.O_RDONLY | os.O_CLOEXEC)
                except FileNotFoundError:
                    self._forget(item)
                    return None
            closing = self._keep_open(item)
            item.users += 1
            self._touch(item, (sha, None))
        for fd in closing:
            os.close(fd)
        try:
            data = os.pread(item.fd, size, offset)
            if len(data) < size or offset + size >= item.size:
                # The kernel keeps what it read in the mount's own page cache;
                # a second copy of the same bytes here would only crowd it.
                with contextlib.suppress(OSError):
                    os.posix_fadvise(item.fd, 0, 0, os.POSIX_FADV_DONTNEED)
        finally:
            self.release(item)
        return data

    def _keep_open(self, item: Item) -> list[int]:
        """Keep ``item``'s descriptor among the ``FD_OPEN`` read last; the
        descriptors that falls out of it, for the caller to close outside
        ``lock``. With ``lock``."""
        closing: list[int] = []
        self._open[item.sha] = item
        self._open.move_to_end(item.sha)
        while len(self._open) > FD_OPEN:
            _, old = self._open.popitem(last=False)
            if old.users == 0 and old.fd is not None:
                closing.append(old.fd)
                old.fd = None
        return closing

    def release(self, item: Item) -> None:
        """A thread is done with ``item``'s descriptor."""
        with self.lock:
            item.users -= 1
            # A partial file's stays open for its fetches; a whole file's
            # while it is among the ``FD_OPEN`` read last.
            closes = item.gone or (item.whole and item.sha not in self._open)
            if item.users or item.fd is None or not closes:
                return
            fd, item.fd = item.fd, None
        os.close(fd)

    # --- partial files (``drive_fetch``) ---------------------------------------

    def item_for(self, sha: str, size: int) -> Item:
        """The item of ``sha``: whole, or partial, made empty here when it is
        not held at all. With ``lock``."""
        item = self._items.get(sha)
        if item is not None:
            return item
        path = os.path.join(self.partials, f"{_digest(sha)}.{secrets.token_hex(4)}")
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            os.ftruncate(fd, size)
        except BaseException:
            os.close(fd)
            with contextlib.suppress(OSError):
                os.unlink(path)
            raise
        item = self._items[sha] = Item(sha, size, path, time.time(), bytearray(-(-size // self.block)), fd)
        return item

    def use(self, item: Item, i: int) -> None:
        """A read found block ``i`` held. With ``lock``."""
        self._touch(item, (item.sha, None) if item.have is None else (item.sha, i))

    def landed(self, item: Item, first: int, last: int, claimed: int) -> bool:
        """A fetch wrote blocks ``first`` to ``last``: held now, in place of
        its claim. True when the file now holds every block. With ``lock``."""
        self.claimed = max(self.claimed - claimed, 0)
        if item.gone or item.have is None:
            return False
        for i in range(first, last + 1):
            if not item.have[i]:
                item.have[i] = 1
                self.binaries += self.span(item, i)
                self._lru[(item.sha, i)] = None
        item.used = time.time()
        if item.dark:
            self._count_dark(item)
        return all(item.have)

    def _count_dark(self, item: Item) -> None:
        """What the disk gives a partial file beyond the blocks it holds.
        With ``lock``."""
        held = sum(self.span(item, i) for i, on in enumerate(item.have) if on)
        dark = max(os.fstat(item.fd).st_blocks * 512 - held, 0)
        self.binaries += dark - item.dark
        item.dark = dark

    def cut(self, item: Item, first: int, last: int, owner: Any, claimed: int) -> None:
        """A fetch that did not finish: nothing it wrote stays held, and its
        blocks are let go in the same hold. A block it was cancelled off may
        have been fetched again since, even as the last of a file whole by
        now, so only a block no other fetch holds or has landed is punched.
        Where the disk cannot punch it out it is counted held until the whole
        file goes."""
        with self.lock:
            self.claimed = max(self.claimed - claimed, 0)
            fetching = item.fetching
            spans: list[list[int]] = []
            for i in range(first, last + 1):
                mine = fetching.get(i)
                if mine is owner:
                    del fetching[i]
                elif mine is not None:
                    continue
                if item.have is None or item.have[i]:
                    continue
                start = i * self.block
                stop = min(item.size, start + self.block)
                if spans and spans[-1][1] == start:
                    spans[-1][1] = stop
                else:
                    spans.append([start, stop])
            if item.gone or item.fd is None:
                return
            if not all([punch(item.fd, start, stop - start) for start, stop in spans]):
                self._count_dark(item)

    def finish(self, item: Item) -> bool:
        """A partial file whose every block arrived: checked against its
        digest and renamed into place, from then on a whole file. Its blocks
        are dropped, to be read again, when the bytes are not the file. Called
        off when the disk needs one of its blocks meanwhile: the rest stay,
        and the file is checked again once it is all here."""
        check = object()
        with self.lock:
            if item.gone or item.have is None or item.finishing or not all(item.have):
                return False
            item.users += 1
            item.finishing = check

        def still() -> None:
            if item.finishing is not check:
                raise _CalledOff

        digest = None
        try:
            digest = sha256_fd(item.fd, item.size, still)
        except (OSError, _CalledOff):
            pass
        finally:
            # Still ``finishing``: the digest is acted on below, under the
            # same hold of the lock that finds no block went since.
            self.release(item)
        with self.lock:
            if item.finishing is not check:
                return False
            item.finishing = None
            if item.gone or item.have is None:
                return False
            if digest != item.sha:
                self._drop(item)
                return False
            try:
                os.makedirs(os.path.dirname(self._path(item.sha)), mode=0o700, exist_ok=True)
                os.rename(item.path, self._path(item.sha))
            except OSError:
                return False
            for i in range(len(item.have)):
                self._lru.pop((item.sha, i), None)
            self.binaries += item.size - item.dark - sum(self.span(item, i) for i, on in enumerate(item.have) if on)
            item.have, item.dark, item.path = None, 0, self._path(item.sha)
            item.readahead = None
            self._lru[(item.sha, None)] = None
            closing = self._keep_open(item)
        for fd in closing:
            os.close(fd)
        return True

    # --- collecting -------------------------------------------------------------

    def collect(self, keep: set[str], text: set[str]) -> int:
        """Remove what no live entry names, then the least recently used
        binaries past the budget. Text is evicted only for room on the disk
        (``claim``): a search should not wait on the server. Content written
        within ``GRACE_S`` stays, and so does anything a read or fetch is on.
        Returns the bytes removed."""
        now = time.time()
        with self.lock:
            for item in self._items.values():
                if item.have is None and item.text != (item.sha in text):
                    item.text = item.sha in text
                    if item.text:
                        self._lru.pop((item.sha, None), None)
                        self.binaries -= item.size
                    else:
                        self._lru[(item.sha, None)] = None
                        self.binaries += item.size
            freed = 0
            for item in list(self._items.values()):
                if (item.sha not in keep and now - item.used >= GRACE_S and not item.users
                        and not item.fetching and not +item.using):
                    freed += self._drop(item)
            over = self.binaries + self.claimed - self.budget
            if over > 0:
                freed += self._evict(over, text=False)
            return freed
