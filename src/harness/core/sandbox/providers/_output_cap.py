"""The cap on what one ``exec`` brings back into the server.

A command's output is whatever the sandbox writes, and code there can write
without end, so a server worker that other people's turns share holds at
most ``OUTPUT_CAP`` of it. The cap is counted here, on the bytes as they
arrive: a ``head -c`` in the command runs in the sandbox, where the agent can
replace it.
"""

from __future__ import annotations

from harness.core.sandbox.runtime import OUTPUT_CAP

# How the notice starts; what comes before it is what the cap kept.
_NOTICE_MARK = "\n[output truncated: "


def truncation_notice(total_bytes: int | None = None, *, cap: int = OUTPUT_CAP) -> str:
    """The line appended to output ``cap`` cut. ``total_bytes`` is how much the
    command wrote, where the rest was read and dropped; None where reading
    stopped at the cap."""
    kept = f"{cap // (1024 * 1024)} MiB" if cap >= 1024 * 1024 else f"{cap} bytes"
    if total_bytes is None:
        return f"{_NOTICE_MARK}kept the first {kept}; the rest was not read]"
    return f"{_NOTICE_MARK}kept the first {kept} of {total_bytes} bytes]"


def whole_lines(cut_output: str) -> str:
    """The whole lines of an output the cap cut, each ending in its newline:
    neither the line the cap ran through nor the notice after it, which a
    caller parsing lines would otherwise read as data."""
    kept, mark, _ = cut_output.rpartition(_NOTICE_MARK)
    if not mark:
        kept = cut_output
    return kept[: kept.rfind("\n") + 1]


class CappedOutput:
    """Output gathered up to ``cap`` bytes; ``add`` says when it passed."""

    def __init__(self, cap: int = OUTPUT_CAP) -> None:
        self.cap = cap
        self._parts: list[bytes] = []
        self._kept = 0
        self.over = False

    def add(self, data: bytes) -> bool:
        """Keep what of *data* fits; True once the output has passed the cap."""
        if self.over:
            return True
        room = self.cap - self._kept
        if len(data) > room:
            self._parts.append(data[:room])
            self._kept = self.cap
            self.over = True
            return True
        self._parts.append(data)
        self._kept += len(data)
        return False

    def bytes(self) -> bytes:
        return b"".join(self._parts)

    def text(self) -> str:
        """What was kept, decoded, with the notice when the cap cut it."""
        text = self.bytes().decode("utf-8", errors="replace")
        if self.over:
            text += truncation_notice(cap=self.cap)
        return text

