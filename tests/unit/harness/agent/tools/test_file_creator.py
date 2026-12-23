"""The thread that writes a page or a Markdown report is recorded as its
creator, which is how a comment on it finds who made it. Code, scratch and
another workspace's folder are not."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from harness.agent.tools import file_ops


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("path", "recorded"),
    [
        ("/home/workspace/A/report.html", "report.html"),
        ("/home/workspace/A/notes/hbm.md", "notes/hbm.md"),
        ("/home/workspace/A/build.py", None),
        ("/home/workspace/A/.scratch/draft.md", None),
        ("/home/workspace/B/report.md", None),
    ],
)
async def test_only_what_a_reader_opens_here_names_its_creator(monkeypatch, path, recorded):
    records = SimpleNamespace(record_creator=AsyncMock())
    monkeypatch.setattr(file_ops, "host", lambda: SimpleNamespace(artifacts=records))
    monkeypatch.setattr(
        "langgraph.config.get_config",
        lambda: {"configurable": {"workspace_id": "ws", "thread_id": "th"}},
    )

    await file_ops._record_creator("/home/workspace/A", path)

    calls = [c.kwargs for c in records.record_creator.await_args_list]
    assert calls == ([{"workspace_id": "ws", "path": recorded, "thread_id": "th"}] if recorded else [])
