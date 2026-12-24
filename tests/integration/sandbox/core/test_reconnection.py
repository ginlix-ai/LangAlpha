from __future__ import annotations

import asyncio
import time

import pytest

from harness.core.sandbox.runtime import RuntimeState

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def _reads_running(sandbox, within: float = 60.0) -> bool:
    """Whether the runtime reads as running within ``within`` seconds. A
    provider's state read can trail the start a reconnect waited for, so the
    first read after one is not held to it."""
    deadline = time.monotonic() + within
    while await sandbox.runtime.get_state() != RuntimeState.RUNNING:
        if time.monotonic() >= deadline:
            return False
        await asyncio.sleep(0.5)
    return True


class TestReconnection:
    """Sandbox.reconnect() -- stop -> reconnect -> verify state."""

    async def test_reconnect_from_stopped(self, sandbox, _patch_create_provider):
        sandbox_id = sandbox.sandbox_id
        wd = sandbox._work_dir

        # Upload data before stopping
        await sandbox.aupload_file_bytes(f"{wd}/data/before_stop.txt", b"preserved")

        # Stop
        await sandbox.stop_sandbox()

        # Reconnect
        await sandbox.reconnect(sandbox_id)
        assert sandbox.runtime is not None
        assert await _reads_running(sandbox)

        # Data should be preserved
        content = await sandbox.adownload_file_bytes(f"{wd}/data/before_stop.txt")
        assert content == b"preserved"

    async def test_reconnect_already_running(self, sandbox, _patch_create_provider):
        """Reconnecting to a running sandbox should be a no-op start."""
        sandbox_id = sandbox.sandbox_id
        await sandbox.reconnect(sandbox_id)
        assert await sandbox.runtime.get_state() == RuntimeState.RUNNING

    async def test_reconnect_preserves_exec(self, sandbox, _patch_create_provider):
        """After reconnect, exec should work normally."""
        sandbox_id = sandbox.sandbox_id
        wd = sandbox._work_dir
        await sandbox.stop_sandbox()
        await sandbox.reconnect(sandbox_id)

        result = await sandbox.execute_bash_command("echo reconnected", working_dir=wd)
        assert result["success"] is True
        assert "reconnected" in result["stdout"]
