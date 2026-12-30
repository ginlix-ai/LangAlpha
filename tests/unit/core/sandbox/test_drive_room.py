"""The Drive mount's cache and the rest of the computer's disk: how much of it
the cache takes, and how it gives that back when anything else needs it."""

from __future__ import annotations

import hashlib
import os
from collections import Counter
from types import SimpleNamespace

import pytest

from harness.core.sandbox.livefs_runtime import drive_cache, drive_daemon
from harness.core.sandbox.livefs_runtime.drive_cache import Cache
from harness.core.sandbox.livefs_runtime.drive_effects import Effects
from harness.core.sandbox.livefs_runtime.drive_fetch import Fetcher
from harness.core.sandbox.livefs_runtime.drive_reads import Reads
from harness.core.sandbox.livefs_runtime.drive_tree import Entry, Space
from tests.unit.core.sandbox.fake_drive_store import FakeSource, cache_on, settled

MiB = 1 << 20


def _on_a_disk(cache: Cache, size: int) -> list[int]:
    """Stand ``cache`` on a disk of ``size`` bytes with nothing else on it but
    what is put in the one cell answered: other programs' bytes."""
    others = [0]
    cache.free = lambda: size - others[0] - cache.binaries  # type: ignore[method-assign]
    return others


def _put(cache: Cache, size: int) -> str:
    data = os.urandom(size)
    sha = hashlib.sha256(data).hexdigest()
    assert cache.put(sha, data)
    return sha


def test_the_cache_gives_way_to_what_else_needs_the_disk(tmp_path):
    """Another program's files cut into the room the cache leaves: it gives
    back binaries read a moment ago, least recent first, until the cushion is
    whole again, and keeps the text. Its budget has nothing to do with it."""
    cache = Cache(str(tmp_path / "store"), 60 * MiB, reserve=5 * MiB)
    cache.scan()
    others = _on_a_disk(cache, 100 * MiB)
    text = b"searched every turn"
    assert cache.put(hashlib.sha256(text).hexdigest(), text, text=True)
    shas = [_put(cache, 10 * MiB) for _ in range(6)]
    assert cache.yield_room() == 0, "there is room for all of it"
    others[0] = 39 * MiB
    assert cache.yield_room() == 10 * MiB
    assert cache.free() >= cache.cushion() == 10 * MiB
    assert [cache.has(s) for s in shas] == [False, *[True] * 5]
    others[0] = 99 * MiB
    cache.yield_room()
    assert cache.binaries == 0 and cache.reclaimable(cache.root) == 0
    assert cache.has(hashlib.sha256(text).hexdigest())
    assert cache.yield_room() == 0, "nothing left to give"


def test_a_file_being_read_goes_too_and_its_reader_reads_on(tmp_path):
    """Room something else wants is not kept for a reader: the bytes it needs
    next are fetched again."""
    cache = Cache(str(tmp_path / "store"), 60 * MiB, reserve=5 * MiB)
    cache.scan()
    others = _on_a_disk(cache, 100 * MiB)
    source = FakeSource()
    data = os.urandom(16 * MiB)
    sha = source.add(data)
    fetcher = Fetcher(cache, source, cache.counts, connections=4)
    half = b"".join(fetcher.read(None, sha, len(data), MiB, at * MiB) for at in range(8))
    settled(fetcher)
    others[0] = 95 * MiB
    assert cache.yield_room() > 0
    settled(fetcher)
    assert cache.binaries == 0
    rest = b"".join(fetcher.read(None, sha, len(data), MiB, at * MiB) for at in range(8, 16))
    assert half + rest == data
    assert cache.binaries == 0, "kept again on a disk with no room for it"


def test_binaries_leave_a_cushion_and_a_save_may_use_it(tmp_path):
    cache = Cache(str(tmp_path / "store"), 100 * MiB, reserve=5 * MiB)
    cache.scan()
    others = _on_a_disk(cache, 100 * MiB)
    others[0] = 85 * MiB
    assert not cache.claim(6 * MiB), "a binary would cut into the cushion"
    assert cache.claim(5 * MiB)
    cache.unclaim(5 * MiB)
    assert cache.claim(6 * MiB, binary=False), "text keeps to the reserve"
    cache.unclaim(6 * MiB)
    assert cache.shortfall(10 * MiB) == 0 and cache.shortfall(11 * MiB) == MiB


def test_a_save_takes_the_room_of_a_file_read_a_moment_ago(tmp_path):
    cache = Cache(str(tmp_path / "store"), 60 * MiB, reserve=5 * MiB)
    cache.scan()
    _on_a_disk(cache, 100 * MiB)
    for _ in range(6):
        _put(cache, 10 * MiB)
    assert cache.shortfall(80 * MiB) == 0
    assert cache.binaries <= 20 * MiB


@pytest.mark.parametrize("total,room,budget", [
    (53, 50, 30),       # Extra Large on E2B Pro
    (22, 15, 9),
    (926, 400, 2),      # the disk of a laptop running Docker
    (926, 5, 1),
])
def test_the_budget_follows_a_computers_own_disk(total, room, budget):
    gib = 1 << 30
    assert drive_cache.budget_for(total * gib, room * gib) == budget * gib


@pytest.mark.parametrize("ask", ["read", "write"])
def test_a_small_file_given_up_as_soon_as_it_is_kept_is_still_read(tmp_path, ask):
    """Another program takes the disk between a file landing in the cache and
    the read it was fetched for: the read is answered from what came."""
    cache = Cache(str(tmp_path / "store"), 60 * MiB, reserve=5 * MiB)
    cache.scan()
    others = _on_a_disk(cache, 100 * MiB)
    put = cache.put

    def lost(*args, **kwargs):
        if not put(*args, **kwargs):
            return False
        others[0] = 99 * MiB
        assert cache.yield_room() == len(data)
        return True

    cache.put = lost  # type: ignore[method-assign]
    data = os.urandom(MiB)
    client = SimpleNamespace(content=lambda ref, sha: data)
    fetcher = Fetcher(cache, FakeSource(), Counter())
    reads = Reads(cache, client, None, Effects(), Counter(), fetcher)  # type: ignore[arg-type]
    entry = Entry(id="e1", path="a.bin", kind="file", size=len(data), sha256=hashlib.sha256(data).hexdigest(),
                  is_text=False, mtime_ns=0, seq=1)
    space = Space("personal", "personal")
    if ask == "read":
        assert reads.read_version(space, entry, 1000, 5) == data[5:1005]
    else:
        assert reads.head(space, entry) == data
    client.content = lambda ref, sha: b"another file's bytes"
    with pytest.raises(OSError):
        reads.read_version(space, entry, 1000, 5)


def test_a_machines_disk_is_not_filled_however_small(tmp_path, monkeypatch):
    """Docker Desktop's is 64 GB, under what tells a machine's disk from a
    computer's own by its size."""
    gib = 1 << 30
    assert drive_cache.budget_for(64 * gib, 50 * gib, shared=True) == 2 * gib
    monkeypatch.setattr(drive_cache, "OWN_DISK_MAX", 1 << 62)
    own, shared = (Cache(str(tmp_path), reserve=MiB, shared=s) for s in (False, True))
    for cache in (own, shared):
        _on_a_disk(cache, 100 * MiB)
    assert (own.budget, shared.budget) == (60 * MiB, 20 * MiB)


def test_the_budget_is_the_disks_as_it_is_now(tmp_path, monkeypatch):
    """A mount that started on a crowded disk grows into the room other files
    leave; what it holds itself never counts against it."""
    monkeypatch.setattr(drive_cache, "OWN_DISK_MAX", 1 << 62)
    cache = Cache(str(tmp_path / "store"), reserve=MiB)
    cache.scan()
    others = _on_a_disk(cache, 100 * MiB)
    others[0] = 90 * MiB
    assert cache.budget == 6 * MiB
    others[0] = 0
    assert cache.budget == 60 * MiB
    _put(cache, 10 * MiB)
    assert cache.budget == 60 * MiB


def test_a_cache_on_another_disk_frees_nothing_for_this_one(tmp_path, monkeypatch):
    cache = cache_on(tmp_path, 10 * MiB)
    _put(cache, MiB)
    assert cache.reclaimable(str(tmp_path)) == MiB
    monkeypatch.setattr(cache, "_same_disk", lambda where: False)
    assert cache.reclaimable(str(tmp_path)) == 0


def _whole(cache: Cache, data: bytes):
    """Every block of ``data`` landed, its digest not checked yet."""
    sha = hashlib.sha256(data).hexdigest()
    with cache.lock:
        item = cache.item_for(sha, len(data))
        os.pwrite(item.fd, data, 0)
        assert cache.landed(item, 0, len(item.have) - 1, 0)
    return item


def test_a_file_being_checked_gives_its_room_back_at_once(tmp_path, monkeypatch):
    """Hashing a file of gigabytes takes as long as another program needs to
    fill the disk. The check is called off, what is left stays readable, and
    the file is whole once its missing blocks are back."""
    cache = Cache(str(tmp_path / "store"), 60 * MiB, reserve=5 * MiB)
    cache.scan()
    others = _on_a_disk(cache, 100 * MiB)
    monkeypatch.setattr(drive_cache, "punch", lambda fd, at, n: os.pwrite(fd, bytes(n), at) == n)
    monkeypatch.setattr("harness.core.sandbox.livefs_runtime.drive_disk.HASH_CHUNK", MiB)
    data = os.urandom(32 * MiB)
    item = _whole(cache, data)
    yielded = []

    def pread(fd, n, at, real=os.pread):
        if at == 4 * MiB:
            others[0] = 63 * MiB
            yielded.append(cache.yield_room())
        assert at <= 4 * MiB, "the check went on after it was called off"
        return real(fd, n, at)

    with monkeypatch.context() as patched:
        patched.setattr(os, "pread", pread)
        assert not cache.finish(item)
    assert yielded == [5 * MiB] and cache.free() >= cache.cushion()
    assert not item.gone and list(item.have) == [0] * 5 + [1] * 27
    others[0] = 0
    os.pwrite(item.fd, data[: 5 * MiB], 0)
    with cache.lock:
        assert cache.landed(item, 0, 4, 0)
    assert cache.finish(item) and cache.has(item.sha) and os.pread(item.fd, len(data), 0) == data


def test_a_check_ends_when_the_whole_file_goes(tmp_path, monkeypatch):
    """Where holes cannot be punched the file goes whole: a check still
    reading it would keep its disk until the last byte was hashed."""
    monkeypatch.setattr(drive_cache, "punch", lambda *a: False)
    monkeypatch.setattr("harness.core.sandbox.livefs_runtime.drive_disk.HASH_CHUNK", MiB)
    cache = cache_on(tmp_path, 60 * MiB)
    item = _whole(cache, os.urandom(8 * MiB))
    read = []

    def pread(fd, n, at, real=os.pread):
        read.append(at)
        if at == 2 * MiB:
            with cache.lock:
                assert cache._evict(MiB, text=False, wanted=True) == 8 * MiB
        return real(fd, n, at)

    with monkeypatch.context() as patched:
        patched.setattr(os, "pread", pread)
        assert not cache.finish(item)
    assert read == [0, MiB, 2 * MiB] and item.fd is None and cache.binaries == 0


def test_a_check_called_off_never_judges_the_one_after_it(tmp_path, monkeypatch):
    """A block taken and fetched again while the first check still reads: only
    the second check, begun with the file whole, decides."""
    cache = cache_on(tmp_path, 60 * MiB)
    monkeypatch.setattr(drive_cache, "punch", lambda fd, at, n: os.pwrite(fd, bytes(n), at) == n)
    data = os.urandom(3 * MiB)
    item = _whole(cache, data)
    real, second = drive_cache.sha256_fd, []

    def hashed(fd, size, still):
        if not second:
            second.append(None)
            with cache.lock:
                cache._evict(MiB, text=False, wanted=True)
            os.pwrite(fd, data[:MiB], 0)
            with cache.lock:
                assert cache.landed(item, 0, 0, 0)
            second[0] = cache.finish(item)
            return "0" * 64
        return real(fd, size, still)

    monkeypatch.setattr(drive_cache, "sha256_fd", hashed)
    assert not cache.finish(item)
    assert second == [True] and cache.has(item.sha) and not item.gone


def test_the_reserve_stays_small_on_a_large_disk():
    def disk(gib):
        return SimpleNamespace(f_blocks=gib << 18, f_frsize=4096)

    assert drive_cache._reserve_of(disk(5)) == 512 * MiB
    assert drive_cache._reserve_of(disk(40)) == 2 << 30
    assert drive_cache._reserve_of(disk(926)) == 3 << 30


def test_a_mount_taken_down_leaves_nothing_behind(tmp_path):
    """No daemon is left to give the room back, and a small binary looks like
    any other file there. Started again, the store fills as a new one does."""
    cache = cache_on(tmp_path, 100 * MiB)
    binary, small = _put(cache, 2 * MiB), _put(cache, 1000)
    with cache.lock:
        cache.item_for("b" * 64, 5 * MiB)
    drive_cache.drop_all(cache.root)
    assert not os.path.exists(cache._path(binary)) and not os.path.exists(cache._path(small))
    again = cache_on(tmp_path, 100 * MiB)
    assert again.binaries == 0 and os.listdir(again.partials) == []


def test_a_daemon_outliving_the_stop_leaves_nothing_either(tmp_path):
    """A program still holds a file open when the Drive goes off: its daemon
    serves on, and what it caches goes when it ends. One that was replaced
    leaves the store to the next."""
    paths = drive_daemon.DrivePaths(private=str(tmp_path), mount=str(tmp_path / "mnt"))
    cache = Cache(paths.store, 100 * MiB, reserve=0)
    cache.scan()
    drive_cache.drop_all(paths.store)
    kept = _put(cache, 2 * MiB)
    with cache.lock:
        cache.item_for("b" * 64, 5 * MiB)
    os.symlink("elsewhere", paths.mount)
    drive_daemon.drop_if_off(paths)
    assert os.path.exists(cache._path(kept))
    os.unlink(paths.mount)
    drive_daemon.drop_if_off(paths)
    assert not os.path.exists(cache._path(kept)) and os.listdir(cache.partials) == []


def test_a_replaced_daemon_serving_on_keeps_no_room_and_hides_none(tmp_path):
    """A program holds a file open on the daemon that was replaced, which
    evicts and stores in the same folders, long after the new one started."""
    old = cache_on(tmp_path, 100 * MiB)
    gone, kept = _put(old, 4 * MiB), _put(old, 2 * MiB)
    new = cache_on(tmp_path, 100 * MiB)
    new.collect({gone, kept}, set())
    with old.lock:
        assert old._evict(MiB, text=False, wanted=True) == 4 * MiB
    late, text = _put(old, 3 * MiB), os.urandom(1000)
    text_sha = hashlib.sha256(text).hexdigest()
    assert old.put(text_sha, text, text=True)
    new.reconcile()
    new.collect({gone, kept, late, text_sha}, {text_sha})
    assert new.reclaimable(str(tmp_path)) == 5 * MiB and new.bytes_held() == 5 * MiB + 1000
    assert not new.has(gone) and new.has(kept) and new.has(late)
    with new.lock:
        assert new._evict(5 * MiB, text=False, wanted=True) == 5 * MiB
    assert not os.path.exists(new._path(late))


def test_a_file_found_gone_and_stored_again_meanwhile_stays(tmp_path, monkeypatch):
    cache = cache_on(tmp_path, 100 * MiB)
    sha = _put(cache, 2 * MiB)
    monkeypatch.setattr(cache, "_whole_files", dict)  # looked while it was gone
    cache.reconcile()
    assert not cache.has(sha) and cache.binaries == 0 and os.path.exists(cache._path(sha))
    monkeypatch.undo()
    cache.reconcile()
    assert cache.has(sha) and cache.binaries == 2 * MiB


def test_a_daemon_that_ends_leaves_no_file_read_in_part(tmp_path):
    cache = cache_on(tmp_path, 100 * MiB)
    kept = _put(cache, 2 * MiB)
    with cache.lock:
        cache.item_for("b" * 64, 5 * MiB)
    cache.drop_partials()
    assert os.listdir(cache.partials) == [] and cache.has(kept)


def test_only_the_daemon_the_mount_leads_to_says_what_is_free(tmp_path):
    """One replaced, or turned off, serves on beside it for as long as a
    program holds a file open: its own count would hide what is used."""
    paths = drive_daemon.DrivePaths(
        private=str(tmp_path), mount=str(tmp_path / "mnt"), reclaimable=str(tmp_path / "number"))
    cache = Cache(paths.store, 100 * MiB, reserve=0)
    cache.scan()
    _put(cache, 2 * MiB)

    def says(mount):
        host = drive_daemon.Host(SimpleNamespace(reads=SimpleNamespace(cache=cache)), SimpleNamespace(mount=mount),
                                 {}, paths, str(tmp_path))
        host.status = dict
        host.write_status()
        try:
            return (tmp_path / "number").read_text().strip()
        except FileNotFoundError:
            return None

    assert says("/run/new") is None
    os.symlink("/run/new", paths.mount)
    assert says("/run/old") is None
    assert says("/run/new") == str(2 * MiB)


def test_a_saved_file_with_holes_is_not_kept_as_if_it_filled_the_disk(tmp_path):
    """Its size would count as room the cache can give back, and hide that
    much of what other files use."""
    cache = cache_on(tmp_path, 100 * MiB)
    whole, holes = tmp_path / "whole", tmp_path / "holes"
    whole.write_bytes(os.urandom(4 * MiB))
    with open(holes, "wb") as f:
        f.truncate(64 * MiB)
    assert cache.install("a" * 64, str(whole), 4 * MiB)
    assert not cache.install("b" * 64, str(holes), 64 * MiB)
    assert cache.reclaimable(str(tmp_path)) == 4 * MiB and not cache.has("b" * 64)


def test_a_late_clean_up_never_blanks_a_file_whole_by_now(tmp_path, monkeypatch):
    """A fetch is cancelled and lets its block go; before it cleans up after
    itself, another fetches the block and the file is checked and whole."""
    monkeypatch.setattr(drive_cache, "punch", lambda fd, at, n: os.pwrite(fd, bytes(n), at) == n)
    cache = cache_on(tmp_path, 60 * MiB)
    data = os.urandom(3 * MiB)
    item = _whole(cache, data)
    assert cache.finish(item)
    cache.cut(item, 2, 2, object(), 0)
    assert os.pread(item.fd, len(data), 0) == data


def test_a_block_taken_just_before_the_check_leaves_the_rest(tmp_path, monkeypatch):
    monkeypatch.setattr(drive_cache, "punch", lambda fd, at, n: os.pwrite(fd, bytes(n), at) == n)
    cache = cache_on(tmp_path, 60 * MiB)
    item = _whole(cache, os.urandom(3 * MiB))
    with cache.lock:
        cache._evict(MiB, text=False, wanted=True)
    assert not cache.finish(item)
    assert not item.gone and list(item.have) == [0, 1, 1]


def test_what_cannot_be_punched_out_is_counted_once_and_goes(tmp_path, monkeypatch):
    """A disk with no hole punching keeps what a cut fetch wrote: counted as
    the disk counts it, however often the fetch fails, and given back."""
    monkeypatch.setattr(drive_cache, "punch", lambda *a: False)
    cache = Cache(str(tmp_path / "store"), 60 * MiB, reserve=5 * MiB)
    cache.scan()
    with cache.lock:
        item = cache.item_for("a" * 64, 8 * MiB)
    for _ in range(3):
        cache.cut(item, 0, 1, object(), 0)
    assert cache.binaries == 0, "nothing was written"
    os.pwrite(item.fd, os.urandom(MiB), 0)
    os.fsync(item.fd)
    for _ in range(3):
        cache.cut(item, 0, 1, object(), 0)
    assert MiB <= cache.binaries == os.fstat(item.fd).st_blocks * 512
    cache.free = lambda: 0  # type: ignore[method-assign]
    assert cache.yield_room() >= MiB and cache.binaries == 0 and item.gone
