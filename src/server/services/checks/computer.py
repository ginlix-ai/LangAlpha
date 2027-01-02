"""The computer one check runs on.

Opened when something of the check's first needs it, and held until the check
ends: no run marks the folder busy here, so the hold is what keeps a rename or
a move to another computer off it. A check the web settles never opens it.

What the checker writes goes in a folder of its own (``Where.folder``), made
empty as the computer opens, so a command a dead worker left running holds a
folder that is gone, and dropped as the check ends unless it found something.
A mark in it names the look (``Where.look``), so one tried again knows an
earlier try got that far and was never settled (``CheckComputer.cut_off``).
"""

from __future__ import annotations

import asyncio
import logging
import shlex
from dataclasses import dataclass
from typing import Any

from harness.agent.subagents.checker import Place, redactor
from harness.core.project_context import project_bound

logger = logging.getLogger(__name__)

_LOG = "[Checks]"

# How often a running check counts as use of its computer, well inside the
# shortest stay the idle sweep gives one nobody is at.
_KEEP_UP_S = 45.0
_MARK = ".look"


@dataclass(frozen=True)
class Where:
    """Whose look it is and where its code runs: the workspace, the folder in
    it that is the check's own, and the thread its paid calls are charged to,
    None for a check no thread set. ``owner_id`` is the workspace's owner,
    who in a shared one (``shared``) is not the person the look is for.
    ``look`` names this look, alike each time it is tried."""

    workspace_id: str
    folder: str
    owner_id: str
    look: str
    shared: bool = False
    thread_id: str | None = None


class CheckComputer:
    """``open`` it any number of times; ``close`` it once."""

    def __init__(self, where: Where, user_id: str) -> None:
        self._where, self._user_id = where, user_id
        self._hold: asyncio.Task[None] | None = None
        self._ready: asyncio.Future[Place] | None = None
        self._done = asyncio.Event()
        self._keep = False
        #: Whether an earlier try of this look ran there and was never settled.
        self.cut_off = False

    @property
    def opened(self) -> bool:
        return self._ready is not None

    async def open(self) -> Place:
        if self._ready is None:
            self._ready = asyncio.get_running_loop().create_future()
            # One task takes the hold and gives it back, whichever of the
            # check's own asks for the computer first.
            self._hold = asyncio.create_task(self._held(self._ready))
        return await asyncio.shield(self._ready)

    async def close(self, *, keep: bool) -> None:
        """Let the computer go, with the check's folder and its mark left
        there to ``keep``."""
        if self._hold is None:
            return
        self._keep = keep
        self._done.set()
        if self._ready is not None and not self._ready.done():
            # Still starting, for a check that ended meanwhile.
            self._hold.cancel()
        await asyncio.wait({self._hold})

    async def _held(self, ready: asyncio.Future[Place]) -> None:
        from src.server.services.home_placement import runs_in
        from src.server.services.thread_agent import project_on
        from src.server.services.vault_generation import read_vault
        from src.server.services.workspace_files import acquire_sandbox_to_change
        from src.server.services.workspace_manager import WorkspaceManager

        where = self._where
        try:
            # Where the thread's next turn would run, Home's stand-in included.
            workspace_id = await runs_in(self._user_id, where.workspace_id, make=True)
            async with acquire_sandbox_to_change(workspace_id, self._user_id, "wakeup") as (sandbox, _row):
                manager = WorkspaceManager.get_instance()
                session = await manager.get_session_for_workspace(workspace_id, user_id=self._user_id)
                project = await project_on(sandbox, workspace_id)
                folder, mark, look = map(shlex.quote, (where.folder, f"{where.folder}/{_MARK}", where.look))
                with project_bound(project):
                    made = await sandbox.execute_bash_command(
                        f'[ "$(cat {mark} 2>/dev/null)" = {look} ] && echo {_MARK}; '
                        f"rm -rf {folder} && mkdir -p {folder} && echo {look} > {mark}"
                    )
                    if not made["success"]:
                        raise RuntimeError(f"no folder could be made for the check: {made['stderr'] or made['stdout']}")
                    self.cut_off = _MARK in made["stdout"]
                    registry = manager.tool_view(session, workspace_id).mcp_registry
                    leaks = redactor(registry, *await read_vault(where.owner_id))
                    ready.set_result(Place(sandbox, session, registry, project, where.folder, leaks))
                    while not await self._over():
                        await self._keep_up(manager, workspace_id, sandbox)
                    if not self._keep:
                        await sandbox.execute_bash_command(f"rm -rf {folder}")
        except BaseException as e:
            if not ready.done():
                ready.set_exception(e if isinstance(e, Exception) else RuntimeError("the check ended"))
                # Read here, or an opening nobody waits for any more warns.
                ready.exception()
            elif isinstance(e, Exception):
                logger.warning(f"{_LOG} letting go of a check's computer failed", exc_info=True)
            if isinstance(e, asyncio.CancelledError):
                raise

    async def _over(self) -> bool:
        """Wait for the check to end, or for its computer to need counting as
        used again."""
        try:
            await asyncio.wait_for(self._done.wait(), _KEEP_UP_S)
        except TimeoutError:
            return False
        return True

    async def _keep_up(self, manager: Any, workspace_id: str, sandbox: Any) -> None:
        """Count the check as use of its computer, which the idle sweep sees
        no run on and would stop under it."""
        try:
            await manager.keep_sandbox_alive(workspace_id, sandbox.sandbox_id, runtime=sandbox.runtime, use="unattended")
        except Exception as e:  # noqa: BLE001 - the next beat tries again
            logger.warning(f"{_LOG} keeping the computer of workspace {workspace_id} up failed: {e}")


def thread_folder(thread_id: str, name: str) -> str:
    """The folder of the check ``name`` a thread set, which goes with the thread's own."""
    from harness.core.paths import WorkspaceLayout

    return WorkspaceLayout.thread_subdir(thread_id[:8], "checks", name)


def files_in(where: Where, names: list[str]) -> str:
    return ", ".join(n if n.startswith("/") else f"{where.folder}/{n}" for n in names)

