"""``--shard=1/3``: one of several parts of a suite, so CI runs it on several
machines at once.

A part is whole files, so a file's tests keep the order and the fixtures they
share, and the other parts' files are never imported: loading the unit suite
takes two minutes of every machine that loads all of it. A test file lands in
one part by its size, a fair stand-in for its time that needs no record of past
runs.
"""

from __future__ import annotations

from pathlib import Path

import pytest

TESTS = Path(__file__).resolve().parent


def split(sizes: dict[Path, int], parts: int) -> dict[Path, int]:
    """Each file's part, from 1: the largest file first, each to the part with
    the least so far."""
    loads = [0] * parts
    placed = {}
    for path in sorted(sizes, key=lambda p: (-sizes[p], p.as_posix())):
        part = loads.index(min(loads))
        loads[part] += sizes[path]
        placed[path] = part + 1
    return placed


def parse(value: str) -> tuple[int, int]:
    part, _, parts = value.partition("/")
    if not (part.isdecimal() and parts.isdecimal() and 1 <= int(part) <= int(parts)):
        raise pytest.UsageError(f"--shard takes a part and how many there are, such as 1/3, not {value!r}")
    return int(part), int(parts)


class _Shard:
    def __init__(self, part: int, parts: int) -> None:
        self.part = part
        self.placed: dict[Path, int] = {}
        # Each suite on its own: CI runs them in separate jobs.
        for suite in (p for p in TESTS.iterdir() if p.is_dir()):
            self.placed |= split({p: p.stat().st_size for p in suite.rglob("test_*.py")}, parts)

    def pytest_ignore_collect(self, collection_path: Path):
        # A file with no part runs in all of them rather than in none.
        return True if self.placed.get(collection_path, self.part) != self.part else None


def pytest_addoption(parser):
    parser.addoption("--shard", metavar="PART/PARTS", help="run one part of the suite, such as 1/3")


def pytest_configure(config):
    if value := config.getoption("--shard"):
        config.pluginmanager.register(_Shard(*parse(value)), "shard")
