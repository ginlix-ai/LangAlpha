"""One migration loaded by its file, with ``op`` stubbed so its SQL can be read."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from unittest.mock import MagicMock

_VERSIONS = Path(__file__).resolve().parents[3] / "migrations" / "versions"
BEGIN, COMMIT = "<autocommit>", "</autocommit>"


def load(filename: str):
    spec = importlib.util.spec_from_file_location(
        f"migration_{filename[:3]}", _VERSIONS / filename
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def one_line(sql) -> str:
    return " ".join(str(sql).split())


def stubbed(monkeypatch, filename: str):
    """The migration and the mock standing in for its ``op``."""
    module, op = load(filename), MagicMock()
    monkeypatch.setattr(module, "op", op)
    return module, op


def executed(op) -> str:
    """Every statement ``op`` was given, as one line."""
    return one_line(" ".join(str(c.args[0]) for c in op.execute.call_args_list))


def recorded(monkeypatch, filename: str):
    """The migration and a list its statements land in as they run."""
    module, op = stubbed(monkeypatch, filename)
    events: list[str] = []
    op.execute.side_effect = lambda sql: events.append(one_line(sql))
    return module, events


def mark_autocommit(module, events: list[str]) -> None:
    """Record where the statements leave the transaction and where they return."""
    block = module.op.get_context.return_value.autocommit_block.return_value
    block.__enter__.side_effect = lambda: events.append(BEGIN)
    block.__exit__.side_effect = lambda *_: events.append(COMMIT)
