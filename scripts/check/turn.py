"""One large suite at a time on a machine, as far as that holds nobody up:
suites that share it slow each other until tests pass their time limits."""

from __future__ import annotations

import contextlib
import os
import stat
import time
from pathlib import Path

try:
    import fcntl
except ImportError:  # Windows
    fcntl = None


def lock_path() -> Path:
    if named := os.environ.get("CHECK_LOCK"):
        return Path(named)
    if os.name != "posix":
        return Path(os.environ.get("TEMP", ".")) / "langalpha-check.lock"
    # Not TMPDIR, which differs between an agent's shell and a terminal. Anyone can
    # write to /tmp, so the lock is in a folder only this user can.
    folder = Path(f"/tmp/langalpha-check-{os.getuid()}")
    folder.mkdir(mode=0o700, exist_ok=True)
    found = folder.lstat()
    if not stat.S_ISDIR(found.st_mode) or found.st_uid != os.getuid() or found.st_mode & 0o022:
        raise PermissionError(f"{folder} is not a folder of this user's alone")
    return folder / "lock"


def _locked(file) -> bool:
    try:
        fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


@contextlib.contextmanager
def alone(path: Path, waiting=lambda: None):
    """Hold ``path``, for as long as it takes to get it. A lock goes with its
    process, however that ends, and what the process starts does not inherit it."""
    if fcntl is None:
        yield
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        file = path.open("a+")
    except OSError:  # a sandbox may only read it, which is enough to lock it
        file = path.open()
    with file:
        if not _locked(file):
            waiting()
            fcntl.flock(file, fcntl.LOCK_EX)
        yield


class Turn:
    """The machine's one turn, for a run large enough to need it."""

    def __init__(self, root: Path, say, wait: float, path: Path | None = None) -> None:
        self.root, self.say, self.wait, self.path = root, say, wait, path
        self.file = None
        self.waited = 0.0

    def __enter__(self) -> Turn:
        return self

    def __exit__(self, *_) -> None:
        if self.file:
            self.file.close()

    def take(self) -> bool:
        """Whether no other suite runs beside this one, after at most ``wait``
        seconds, spent once."""
        if self.file or fcntl is None:
            return True
        try:
            file = (self.path or lock_path()).open("a+")
        except OSError as e:
            self.say(f"running without a turn, so another suite may run too: {e}")
            return True
        since = time.monotonic()
        while not _locked(file):
            passed = time.monotonic() - since
            if passed >= self.wait:
                file.close()
                self.wait, self.waited = 0, self.waited + passed
                self.say("starting beside the other suite")
                return False
            if not self.waited:
                file.seek(0)
                self.say(f"waiting up to {self.wait:.0f}s for the suite in {file.read().strip() or 'another checkout'} (CHECK_WAIT=0 starts now)")
                self.waited = 0.001
            time.sleep(min(1, self.wait))
        if self.waited:
            self.waited = time.monotonic() - since
            self.say(f"waited {self.waited:.0f}s")
        file.seek(0)
        file.truncate()
        file.write(f"{self.root} since {time.strftime('%H:%M:%S')} (pid {os.getpid()})")
        file.flush()
        self.file = file
        return True
