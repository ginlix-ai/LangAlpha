"""What a Glob or Grep brings back from the sandbox, whole or cut.

Both print one entry per line and the server needs every entry (a count, a
listing, the matches it renders), so they run under the runtime's read cap
(``exec_read``) rather than a command's. A search can still print past it: a
workspace of millions of files, a pattern matching most lines of a large
file. The entries before the cut stand, each whole, and the result says it
was cut, so no caller presents a head as the whole answer.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from harness.core.sandbox.providers._output_cap import whole_lines
from harness.core.sandbox.retry import RetryPolicy
from harness.core.sandbox.runtime import ExecResult

if TYPE_CHECKING:
    from harness.core.sandbox.sandbox import Sandbox


@dataclass(frozen=True)
class GlobListing:
    """The paths a glob found. ``cut``: its output passed the read cap, so
    these are the first of more paths that match."""

    paths: list[str] = field(default_factory=list)
    cut: bool = False


@dataclass(frozen=True)
class GrepFound:
    """A grep's entries, paged as asked. ``cut_after``: its output passed the
    read cap after this many entries (counted before the page), so more
    matched; None when it came back whole, or when the cut fell past a page
    already full."""

    entries: list[Any] = field(default_factory=list)
    cut_after: int | None = None


async def read_search(sandbox: "Sandbox", command: str, timeout: int) -> ExecResult:
    """``command`` run under the runtime's read cap; safe to retry."""
    assert sandbox.runtime is not None
    runtime = sandbox.runtime
    return await sandbox._runtime_call(
        runtime.exec_read,
        command,
        timeout=timeout,
        retry_policy=RetryPolicy.SAFE,
        total_timeout=runtime.exec_deadline_s(timeout),
    )


def search_output(result: ExecResult) -> tuple[str, bool]:
    """A search's output stripped, holding only whole entries, and whether
    the read cap cut it."""
    cut = bool(getattr(result, "stdout_truncated", False))
    output = result.stdout or ""
    if cut:
        output = whole_lines(output)
    return output.strip(), cut


def parse_counts(output: str) -> list[tuple[str, int]]:
    """``rg -c --with-filename`` lines as ``(path, count)``; a line that
    names no count keeps 0."""
    counts: list[tuple[str, int]] = []
    for line in output.split("\n"):
        path, colon, count = line.rpartition(":")
        if not colon:
            counts.append((line, 0))
            continue
        try:
            counts.append((path, int(count)))
        except ValueError:
            counts.append((line, 0))
    return counts
