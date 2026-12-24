from __future__ import annotations

import pytest
from langchain_core.runnables.config import var_child_runnable_config

from src.server.agent_files import routes as agent_file_routes
from tests.unit.server.agent_files.drive_fakes import FakeDrive


@pytest.fixture
def fake(monkeypatch) -> FakeDrive:
    service = FakeDrive()
    monkeypatch.setattr(agent_file_routes, "drive_service", lambda: service)
    return service


@pytest.fixture
def run():
    """Calls made in a run: the main agent's, or a subagent's under its task,
    whose metadata keeps the turn's run id as LangGraph copies it down."""

    def _in(run_id: str, *, subagent: str | None = None, task: str = "abc123") -> dict:
        config = {
            "configurable": {
                "thread_id": "thread-1",
                "checkpoint_ns": f"tools:1|task:{task}" if subagent else "",
            },
            "metadata": {"run_id": run_id, **({"subagent_type": subagent} if subagent else {})},
        }
        var_child_runnable_config.set(config)
        return config

    token = var_child_runnable_config.set(None)
    yield _in
    var_child_runnable_config.reset(token)
