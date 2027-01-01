"""ripgrep over transcripts held in memory, on the server.

The server answers a Grep of past conversations from the rows
(``TranscriptFiles.search_as_rg``) by running the search's own rg command
over them, so its answer is rg's and no second engine has to agree with it.
The files lie on disk only while one batch is searched, in memory-backed
storage where the host has it, under the paths they have in the sandbox.
"""

from __future__ import annotations

import json
import os
import posixpath
import shutil
import subprocess
import tempfile
import threading
from collections.abc import Iterable

from harness.core.sandbox import TranscriptSearch

# Output of one batch held at most, a small part of what rg's may come to.
_MAX_OUTPUT_BYTES = 8 * 1024 * 1024
_SHM = "/dev/shm"
# ``--json`` events the caller renders, as its own pipe picks them.
_EVENTS = (b'"type":"match"', b'"type":"context"')


class RgFailed(Exception):
    """rg could not answer here, so the sandbox's has to."""


class Stop:
    """Ends a search from another thread: its time is up, or nobody waits."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._rg: subprocess.Popen[bytes] | None = None
        self._asked = False

    def ask(self) -> None:
        with self._lock:
            self._asked = True
            if self._rg is not None:
                self._rg.kill()

    def runs(self, rg: subprocess.Popen[bytes]) -> None:
        with self._lock:
            self._rg = rg
            if self._asked:
                rg.kill()

    def check(self) -> None:
        if self._asked:
            raise RgFailed("stopped")


def answerable(search: TranscriptSearch) -> bool:
    """Whether the host has rg, and a filter means the same to it here. One
    that begins with a dash stays in the sandbox: rg takes it as the filter's
    value, and this host's safety should not rest on that. Outside
    its working directory rg matches one that names folders against the whole
    path, which here starts with the temporary folder."""
    if shutil.which("rg") is None:
        return False
    values = zip(search.options, search.options[1:])
    if any(flag in ("--glob", "--type") and value.startswith("-") for flag, value in values):
        return False
    if f"{search.path}/".startswith(f"{search.cwd.rstrip('/')}/"):
        return True
    filters = (g for flag, g in zip(search.options, search.options[1:]) if flag == "--glob")
    return not any("/" in g.lstrip("!").removeprefix("**/") for g in filters)


def run_rg(
    search: TranscriptSearch, files: Iterable[tuple[str, bytes]], timeout: float, stop: Stop
) -> list[str]:
    """The entries rg prints for ``search`` over ``files`` (absolute path,
    bytes), in path order. Blocks, so call it off the event loop."""
    stop.check()
    with tempfile.TemporaryDirectory(
        prefix="transcripts-", dir=_SHM if os.access(_SHM, os.W_OK) else None
    ) as made:
        # A Mac's temporary folder is a link, and rg matches a glob that names
        # a folder against where its working directory really is.
        root = os.path.realpath(made)
        for path, data in files:
            stop.check()
            _inside(path)
            os.makedirs(root + posixpath.dirname(path), exist_ok=True)
            with open(root + path, "xb") as f:
                f.write(data)
        _inside(search.path)
        _inside(search.cwd)
        os.makedirs(root + search.cwd, exist_ok=True)
        stop.check()
        entries = _entries(
            # In order, so that a page of an answer follows the page before it.
            ["rg", "--no-config", "--no-ignore-parent", "--sort=path", *search.options,
             "-e", search.pattern, "--", root + search.path],
            root + search.cwd,
            timeout,
            stop,
            kinds=_EVENTS if search.output_mode == "content" else (b"",),
            bound=search.bound,
        )
        if search.output_mode == "content":
            named = json.dumps(root, ensure_ascii=False)[1:-1]
            return [e.replace(f'"path":{{"text":"{named}/', '"path":{"text":"/', 1) for e in entries]
        return [e.removeprefix(root) for e in entries]


def _inside(path: str) -> None:
    """Refuse a path that would leave the folder it is put under."""
    if posixpath.normpath(path) != path or not path.startswith("/"):
        raise RgFailed("a path outside the folder")


def _entries(
    command: list[str],
    cwd: str,
    timeout: float,
    stop: Stop,
    *,
    kinds: tuple[bytes, ...],
    bound: int | None,
) -> list[str]:
    """The first ``bound`` lines the command prints that hold one of ``kinds``."""
    entries: list[str] = []
    size = 0
    # Not asyncio's subprocess, whose spawn holds the event loop for longer the
    # more memory the process has.
    with subprocess.Popen(
        command,
        cwd=cwd,
        env={"PATH": os.environ.get("PATH", os.defpath)},
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ) as proc:
        stop.runs(proc)
        late = threading.Timer(max(timeout, 0), stop.ask)
        late.start()
        try:
            while line := proc.stdout.readline(_MAX_OUTPUT_BYTES + 1):
                if not any(kind in line for kind in kinds):
                    continue
                size += len(line)
                if size > _MAX_OUTPUT_BYTES:
                    proc.kill()
                    raise RgFailed("more output than is held")
                entries.append(line.removesuffix(b"\n").decode("utf-8", "replace"))
                if len(entries) == bound:
                    proc.kill()
                    return entries
        finally:
            late.cancel()
    # 0 found something, 1 nothing; the rest is an error or a kill.
    if proc.returncode not in (0, 1):
        raise RgFailed(f"rg ended with {proc.returncode}")
    return entries
