"""Sandbox's typed call helpers for fakes that stub only ``_runtime_call``.

Each passes the runtime method it wraps to the fake's ``_runtime_call`` with
the arguments the real helper passes, leaving the deadline out, so a fake that
dispatches on the method keeps working without the runtime's deadline rules.
"""

import asyncio
import subprocess
from typing import Any


class FakeSandboxCalls:
    """Mixed into a fake sandbox class that has ``runtime`` and ``_runtime_call``."""

    runtime: Any

    async def _runtime_call(self, func: Any, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    async def _exec_call(
        self,
        command: str,
        timeout: int = 60,
        *,
        root: bool = False,
        env: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> Any:
        if env is not None:
            kwargs["env"] = env
        func = self.runtime.exec_as_root if root else self.runtime.exec
        return await self._runtime_call(func, command, timeout=timeout, **kwargs)

    async def _upload_call(self, content: bytes, dest_path: str, **kwargs: Any) -> Any:
        return await self._runtime_call(self.runtime.upload_file, content, dest_path, **kwargs)

    async def _upload_files_call(self, files: Any, **kwargs: Any) -> Any:
        return await self._runtime_call(self.runtime.upload_files, files, **kwargs)


class LocalBash:
    """Mixed into a fake computer whose commands run in the local bash."""

    async def execute_bash_command(self, command, working_dir=None, timeout=60):
        done = await asyncio.to_thread(
            subprocess.run,
            ["bash", "-c", command],
            cwd=working_dir,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return {
            "success": done.returncode == 0,
            "stdout": done.stdout,
            "stderr": done.stderr,
            "exit_code": done.returncode,
        }


def with_call_helpers(box: Any) -> Any:
    """Give an instance (a SimpleNamespace, say) the helpers, bound to it."""
    for name in ("_exec_call", "_upload_call", "_upload_files_call"):
        setattr(box, name, getattr(FakeSandboxCalls, name).__get__(box))
    return box


def with_runtime_deadlines(runtime: Any) -> Any:
    """Give a mock runtime the base runtime's deadline rules, which the real
    helpers read, so a mock spec'd on ``SandboxRuntime`` answers them with
    numbers rather than mocks."""
    from harness.core.sandbox.runtime import SandboxRuntime

    runtime.exec_deadline_s = lambda timeout: SandboxRuntime.exec_deadline_s(runtime, timeout)
    runtime.transfer_deadline_s = lambda size: SandboxRuntime.transfer_deadline_s(runtime, size)
    runtime.upload_files_deadline_s = lambda sizes: SandboxRuntime.upload_files_deadline_s(
        runtime, sizes
    )
    return runtime
