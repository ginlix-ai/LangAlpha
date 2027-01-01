"""The ``[guard:...]`` log lines a test expects a refusal to write."""

from __future__ import annotations


def guard_lines(caplog, guard: str) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith(f"[guard:{guard}]")
    ]
