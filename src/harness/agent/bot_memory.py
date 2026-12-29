"""What a bot keeps for itself: its memory, how it should do its job, and
its open work, across all its tasks. A thread's scratchpad holds one task, and
a workspace's agent.md describes the workspace, so neither says what a bot that
works on several things over time is in the middle of.

The memory is a third tier beside the user's and the workspace's. The store
namespace is the bot's id alone, so it follows the bot through a rename or a
move, and its folder is named after that id rather than the handle, since the
path is frozen in a conversation that outlives a rename. Only the bot's own turns
write it: every other agent on the computer reads it at most.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass

from harness.agent.wire import store_label
from harness.core.paths import (
    MEMORY_INDEX_FILENAME,
    MEMORY_USER_DIR,
    SandboxLayout,
    WorkspaceLayout,
    name_fold,
)

#: What a turn's refusals name: the memory tiers, the bot's two among them,
#: and a workspace's agent.md.
USER_TIER = "user"
WORKSPACE_TIER = "workspace"
BOT_TIER = "bot"
OPEN_WORK_TIER = "open_work"
AGENT_MD = "agent_md"
#: Before a name, the refusal holds for the turn's own workspace alone.
_HERE = "here:"
#: Its store keys: the index, whose detail files sit beside it, and the open work.
MEMORY_PREFIX = "memory/"
INDEX_KEY = f"{MEMORY_PREFIX}{MEMORY_INDEX_FILENAME}"
OPEN_WORK_KEY = "open_work.md"

_SHORT_ID_CHARS = 8

#: What a save to a bot's folder gets outside that bot's own turn.
NOT_THE_BOT = "Not saved: only the bot itself writes here, from its own conversation."
#: And one of a file that is neither its open work nor in its memory.
OUTSIDE = (
    f"Not saved: a bot's folder holds only `{OPEN_WORK_KEY}`, its open work, and "
    f"`{MEMORY_PREFIX}`, how it does its job."
)


def folder_name(bot_id: str) -> str:
    """The bot's folder under ``SandboxLayout.BOTS_DIR``."""
    return re.sub(r"[^A-Za-z0-9]", "", bot_id)[:_SHORT_ID_CHARS]


def bot_memory_namespace(bot_id: str) -> tuple[str, ...]:
    return ("bots", store_label(bot_id), "memory")


def refusals_in(refusals: Mapping[str, str] | None, *, here: bool) -> dict[str, str]:
    """A turn's ``refusals`` as one workspace's files meet them, by tier:
    ``here`` for the turn's own workspace, else any other on the computer."""
    given = refusals or {}
    kept = {tier: said for tier, said in given.items() if not tier.startswith(_HERE)}
    ours = {t.removeprefix(_HERE): said for t, said in given.items() if t.startswith(_HERE)}
    return {**ours, **kept} if here else kept


def file_refusal(
    path: str, refusals: Mapping[str, str], *, workspace_dir: str, computer_root: str
) -> str | None:
    """Why the turn may not write ``path``, or None: the one rule, asked by the
    backend its tools write through and by the file mount, for its commands.
    Asked of the path, not of a memory's route: a turn has routes for its own
    files alone, and another workspace's reach the disk or the mount, where
    the save would name no turn to refuse. A stray file in a bot's folder is
    refused always: no conversation is shown it, so it would only look kept."""
    if tier := _workspace_tier(_below(workspace_dir, path)):
        return refusals_in(refusals, here=True).get(tier)
    elsewhere = refusals_in(refusals, here=False)
    rest = _below(computer_root, path)
    if rest.startswith(f"{MEMORY_USER_DIR}/"):
        return elsewhere.get(USER_TIER)
    if rest.startswith(f"{SandboxLayout.BOTS_DIR}/"):
        own = rest.removeprefix(f"{SandboxLayout.BOTS_DIR}/").partition("/")[2]
        # As it is spelled: the store keeps the name, and reads only its own.
        own = "/".join(path.split("/")[-own.count("/") - 1 :])
        if own == OPEN_WORK_KEY:
            return elsewhere.get(OPEN_WORK_TIER)
        return elsewhere.get(BOT_TIER) if own.startswith(MEMORY_PREFIX) else OUTSIDE
    tier = _workspace_tier(rest.partition("/")[2])
    return elsewhere.get(tier) if tier else None


def _below(root: str, path: str) -> str:
    """``path`` from ``root``, folded as a Mac's disk compares names; empty
    where it is not inside it."""
    base, folded = f"{name_fold(root).rstrip('/')}/", name_fold(path)
    return folded.removeprefix(base) if folded.startswith(base) else ""


def _workspace_tier(name: str) -> str | None:
    """The tier of the file ``name`` of a workspace's folder, if it has one."""
    if name == WorkspaceLayout.AGENT_MD_FILE:
        return AGENT_MD
    return WORKSPACE_TIER if name.startswith(f"{WorkspaceLayout.MEMORY_DIR}/") else None


@dataclass(frozen=True)
class BotMemory:
    """The bot a turn runs as, for what it keeps for itself."""

    bot_id: str
    #: It works in no one workspace, so its turns run in Home, whose agent.md
    #: and memory are the Chief of Staff's and are not shown to it.
    in_home: bool = False
    #: Many people call it, and only its editors teach it (``refusals``).
    shared: bool = False

    @property
    def folder(self) -> str:
        return f"{SandboxLayout.BOTS_DIR}/{folder_name(self.bot_id)}"

    @property
    def namespace(self) -> tuple[str, ...]:
        return bot_memory_namespace(self.bot_id)

    def refusals(self, given: Mapping[str, str] | None) -> dict[str, str]:
        """What its turn may not save to, by tier, each with what a save is
        told: ``given``, and for a bot in Home, Home's memory and agent.md. A
        conversation from before bots kept their own still names those as its."""
        ours = {}
        if self.in_home:
            ours[_HERE + WORKSPACE_TIER] = (
                f"Not saved: that memory is not yours. Yours is `{self.folder}/{MEMORY_PREFIX}`."
            )
            ours[_HERE + AGENT_MD] = (
                "Not saved: that `agent.md` is kept by the user's other chats in Home. "
                f"Yours is `{self.folder}/{OPEN_WORK_KEY}`, the work you have open."
            )
        return {**ours, **(given or {})}

    def prompt_vars(self) -> dict[str, bool]:
        return {"bot_in_home": self.in_home, "bot_shared": self.shared}
