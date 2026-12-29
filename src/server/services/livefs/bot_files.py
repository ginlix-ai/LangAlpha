"""What the mount serves of the bots' own memories: a folder per bot of the
computer's owner, which any agent there reads and only that bot's own turn
writes. The file tools mount the one folder of the turn's bot in process, and
reach the others through this.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from typing import Any

from harness.agent.bot_memory import MEMORY_PREFIX, NOT_THE_BOT, BotMemory, folder_name
from harness.core.paths import SandboxLayout
from harness.core.sandbox.livefs_runtime.protocol import Refusal
from src.server.services.livefs.routes import (
    InlineBudget,
    LivefsError,
    MountRoute,
    Removed,
    Saved,
    not_found,
)

_MEMORY = MEMORY_PREFIX.rstrip("/")


class BotsRoute:
    """``.agents/bots``. Everything in a bot's folder is listed as writable,
    since a listing is asked with no word of whose call it is: the save is
    where one that is not the bot's is refused. What the bot's own turn may
    not save is refused before this (``file_refusal``)."""

    def __init__(
        self,
        user_id: str,
        root: str,
        files: Callable[[BotMemory], MountRoute],
        *,
        bot_id: str | None,
    ) -> None:
        """``files`` serves one bot's folder. ``bot_id`` is the bot whose own
        turn the call is for, None for any other agent's."""
        self._user_id = user_id
        self._files = files
        self._bot_id = bot_id
        self.root_prefix = f"{root.rstrip('/')}/{SandboxLayout.BOTS_DIR}/"

    def _folder(self, path: str) -> str:
        return path[len(self.root_prefix) :].partition("/")[0]

    async def _folders(self) -> dict[str, str]:
        """Each bot's id by its folder; two that share a name have neither."""
        from src.server.database.bots import bot_ids

        ids = await bot_ids(self._user_id)
        names = Counter(folder_name(i) for i in ids)
        return {folder_name(i): i for i in ids if names[folder_name(i)] == 1}

    async def _bot(self, path: str) -> MountRoute | None:
        from src.server.database.shared_workspaces import is_holder

        folder = self._folder(path)
        bot_id = (await self._folders()).get(folder) if folder else None
        if bot_id is None:
            return None
        return self._files(BotMemory(bot_id, shared=is_holder(self._user_id)))

    async def _writable(self, path: str) -> MountRoute:
        if self._bot_id is None or folder_name(self._bot_id) != self._folder(path):
            raise LivefsError(Refusal.READ_ONLY, NOT_THE_BOT, path)
        files = await self._bot(path)
        if files is None:
            raise not_found(path)
        return files

    def is_writable(self, path: str) -> bool:
        return bool(self._folder(path))

    async def movable(self, path: str) -> bool:
        await self._writable(path)
        return True

    async def list(self, path: str) -> list[dict[str, Any]] | None:
        if not self._folder(path):
            return [{"name": name, "type": "dir"} for name in sorted(await self._folders())]
        files = await self._bot(path)
        if files is None:
            return None
        listed = await files.list(path)
        # There before the bot's first save, for a command to save into.
        inside = path[len(self.root_prefix) :].partition("/")[2].strip("/")
        if not inside and not any(entry["name"] == _MEMORY for entry in listed or ()):
            return [*(listed or ()), {"name": _MEMORY, "type": "dir"}]
        return [] if listed is None and inside == _MEMORY else listed

    async def list_tree(self, path: str, inline: InlineBudget) -> None:
        return None

    async def read(self, path: str) -> tuple[str, str] | None:
        files = await self._bot(path)
        return None if files is None else await files.read(path)

    async def write(self, path: str, content: str, version: str | None) -> Saved:
        return await (await self._writable(path)).write(path, content, version)

    async def delete(self, path: str, version: str | None = None) -> Removed | None:
        return await (await self._writable(path)).delete(path, version)

    async def rename(self, path: str, to: str) -> None:
        return None
