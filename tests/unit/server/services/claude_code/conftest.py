"""Fixtures shared by the Claude Code service tests."""

from unittest.mock import AsyncMock, patch

import pytest


@pytest.fixture(autouse=True)
def no_stored_task_runs():
    """No subagent run on the stored token unless a test says otherwise."""
    target = "src.server.services.claude_code.hosted.live_stored_task_runs"
    with patch(target, AsyncMock(return_value=[])) as runs:
        yield runs
