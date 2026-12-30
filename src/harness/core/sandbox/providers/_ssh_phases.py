"""What an install printed, by the phases its script reports."""

from __future__ import annotations

# Before a phase's name and the time it began.
PHASE_MARK = "__phase "


def phase_seconds(output: str) -> dict[str, float]:
    """How long each phase the script reported took, in order."""
    marks: list[tuple[str, float]] = []
    for line in output.splitlines():
        if line.startswith(PHASE_MARK):
            name, _, at = line[len(PHASE_MARK) :].partition(" ")
            try:
                marks.append((name, float(at)))
            except ValueError:
                continue
    return {
        name: round(max(0.0, marks[i + 1][1] - at), 1)
        for i, (name, at) in enumerate(marks[:-1])
    }


def last_phase(output: str) -> str | None:
    """The phase the script was in when it stopped."""
    for line in reversed(output.splitlines()):
        if line.startswith(PHASE_MARK):
            return line[len(PHASE_MARK) :].partition(" ")[0]
    return None


def failure_tail(output: str) -> str:
    """The end of a failed install's output, its phase marks taken out."""
    return "\n".join(
        line for line in output.splitlines() if not line.startswith(PHASE_MARK)
    ).strip()[-2000:]
