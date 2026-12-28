"""A store of versions in memory, and the Drive mount's cache over it."""

from __future__ import annotations

import errno
import hashlib
import threading

from harness.core.sandbox.livefs_runtime.drive_cache import Cache
from harness.core.sandbox.livefs_runtime.drive_fetch import Fetcher
from harness.core.sandbox.livefs_runtime.drive_source import Gone

MiB = 1 << 20


class FakeSource:
    """Versions by sha256, read by range; ``fail_after`` cuts a fetch part
    way with an error once it has handed over that many bytes."""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.fail_after: int | None = None
        self.fetched = 0

    def add(self, data: bytes) -> str:
        sha = hashlib.sha256(data).hexdigest()
        self.files[sha] = data
        return sha

    def request_max(self, space, sha) -> int:
        return 8 * MiB

    def fetch(self, space, sha, start, end, sink, buf, *, wanted=None) -> None:
        data = self.files.get(sha)
        if data is None:
            raise Gone()
        at = start
        while at < end:
            n = min(len(buf), end - at)
            if self.fail_after is not None and at - start + n > self.fail_after:
                sink(at, memoryview(data[at : at + self.fail_after - (at - start)]))
                raise OSError(errno.ECONNRESET, "cut")
            sink(at, memoryview(data[at : at + n]))
            at += n
            self.fetched += n


def cache_on(tmp_path, budget: int) -> Cache:
    cache = Cache(str(tmp_path / "store"), budget, reserve=0)
    cache.scan()
    return cache


def settled(fetcher: Fetcher) -> None:
    """Wait for the fetches under way to finish."""
    cache = fetcher.cache
    for _ in range(200):
        with cache.lock:
            busy = any(i.fetching for i in cache._items.values())
        if fetcher._queue.empty() and cache.claimed == 0 and not busy:
            return
        threading.Event().wait(0.02)
