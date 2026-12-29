"""What a bot keeps for itself, its memory and its open work
(``harness.agent.bot_memory``): who may add to it, how an older bot starts with
what it kept in Home, and its files as the settings page reads and edits them.
The rows are the long-term store's, under the bot's id alone, so a rename or a
move leaves them where they are.
"""

from __future__ import annotations

import logging
import posixpath
import re
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any, Optional

from fastapi import HTTPException

from harness.agent.bot_memory import (
    AGENT_MD,
    BOT_TIER,
    INDEX_KEY,
    MEMORY_PREFIX,
    OPEN_WORK_KEY,
    OPEN_WORK_TIER,
    bot_memory_namespace,
)
from harness.core.paths import WorkspaceLayout
from src.server import runtime
from src.server.utils import store_files
from src.server.database import bots as bots_db
from src.server.models.bot import BotMemoryFile, BotMemoryOut

if TYPE_CHECKING:
    from harness.core.project_context import ProjectContext
    from src.server.services.agent_profiles import TurnBot

logger = logging.getLogger(__name__)

#: What a save is told on a teammate's call to a person's bot.
TEAMMATE_REFUSAL = (
    "Not saved. This turn comes from a teammate's call, and what you keep comes only from the "
    "person you belong to. Answer the call, and if the teammate asked you to remember this or "
    "follow it up later, tell them you cannot. If the person you belong to asked for it here, ask "
    "them to say it again once this turn is over."
)
#: What a write to a workspace's agent.md is told on the same call.
TEAMMATE_AGENT_MD_REFUSAL = (
    "Not saved. This turn comes from a teammate's call, and through you only the person you belong "
    "to changes a project's `agent.md`. Answer the call, and tell the teammate to ask them."
)
#: What a save to a shared bot's own memory is told on a non-editor's turn.
NOT_AN_EDITOR = (
    "Not saved. Only your editors, the workspace's managers and whoever made you, can change "
    "your own memory, and the person on this turn is not one of them. Tell them to ask an editor."
)
#: What a save to a shared bot's open work is told in a member's private chat.
PRIVATE_CHAT = (
    "Not saved. Everyone in the workspace can read your `open_work.md`, and this chat is private. "
    "What was said here stays in this conversation, where you can pick it up again."
)


async def refusals(
    bot: TurnBot, *, sender: Optional[str], teammate: Optional[str]
) -> dict[str, str] | None:
    """What a turn of ``bot`` may not save to, by tier, each with what a save
    is told. A ``teammate``'s call to a person's bot, and what it set off
    (``teammate_turns``), runs as its owner, whose memory and projects are not
    the caller's to write. A shared bot
    learns its job from its editors alone, and notes open work on anyone's
    turn but in a private chat (one for no group chat): all may read it."""
    if bot.bot is None or bot.bot.memory is None:
        return None
    if not bot.bot.memory.shared:
        if teammate:
            kept = ("user", "workspace", BOT_TIER, OPEN_WORK_TIER)
            return {**dict.fromkeys(kept, TEAMMATE_REFUSAL), AGENT_MD: TEAMMATE_AGENT_MD_REFUSAL}
        return None
    refused = {OPEN_WORK_TIER: PRIVATE_CHAT} if bot.chat is None else {}
    if not await _teaches(bot.bot.memory.bot_id, sender):
        refused[BOT_TIER] = NOT_AN_EDITOR
    return refused or None


async def _teaches(bot_id: str, sender: Optional[str]) -> bool:
    """Whether ``sender`` edits the shared bot. Rights that cannot be read
    count as none: the save is refused, and the turn goes on."""
    from src.server.database.shared_bots import get_workspace_bot
    from src.server.services.bots.shared_rights import audience_of

    if not sender:
        return False
    try:
        viewer = await audience_of(sender)
        row = await get_workspace_bot(bot_id) if viewer is not None else None
        return row is not None and await viewer.may_edit(row)
    except Exception:
        logger.warning("[bots] editor rights unread bot_id=%s", bot_id, exc_info=True)
        return False


async def copy_from_home(
    session: Any,
    bot_id: str,
    *,
    owner_id: str,
    home_id: str,
    project: ProjectContext | None,
    away: bool = False,
) -> None:
    """Give a bot that worked in Home before bots had a memory of their own a
    copy of what it kept there. Home's memory comes first, off the store, then
    Home's agent.md as its open work, off Home's disk, which a turn on Home's
    stand-in (``away``) or a failed read leaves owed. Until both are in, the
    bot may save files of its own, which are added to and never replaced.
    What is owed is asked under the lock a clear and a delete take, so
    neither is undone."""
    from src.server.services.computer_manager._types import STARTER_AGENT_MDS

    store = runtime.store
    if store is None:
        return
    namespace = bot_memory_namespace(bot_id)
    try:
        async with store_files.write_lock(store, namespace):
            if await bots_db.owed_from_home(bot_id) == "all":
                await _copy_memory(store, store_files.workspace_memory(owner_id, home_id), namespace)
                await bots_db.set_owed_from_home(bot_id, "open_work")
        if away:
            return
        name = WorkspaceLayout.AGENT_MD_FILE
        folder = project.dir_name if project is not None else None
        agent_md = await session.sandbox.aread_file_text(f"{folder}/{name}" if folder else name)
        async with store_files.write_lock(store, namespace):
            if await bots_db.owed_from_home(bot_id) is None:
                return
            if agent_md and agent_md not in STARTER_AGENT_MDS:
                await _add_text(store, namespace, OPEN_WORK_KEY, agent_md)
            await bots_db.set_owed_from_home(bot_id, None)
    except Exception:
        logger.warning("[bots] Home's memory not all copied bot_id=%s", bot_id, exc_info=True)
        return
    logger.info("[bots] copied Home's memory bot_id=%s", bot_id)


async def _copy_memory(store: Any, home: tuple[str, ...], namespace: tuple[str, ...]) -> None:
    """Copy the files the bot has none of, and into an index it already began
    the lines of Home's that link to one: a file no line names is never opened."""
    files: dict[str, Any] = {}
    index, offset = "", 0
    while page := await store_files.asearch(store, home, limit=100, offset=offset):
        offset += len(page)
        for item in page:
            key = f"{MEMORY_PREFIX}{item.key}"
            if key == INDEX_KEY:
                index = _file(key, item.value).content
            elif await store_files.aget(store, namespace, key) is None:
                files[item.key] = item.value
    if (own := await store_files.aget(store, namespace, INDEX_KEY)) is not None:
        named = _linked(_file(INDEX_KEY, own.value).content)
        index = "".join(
            line for line in index.splitlines(keepends=True) if _linked(line) & (files.keys() - named)
        )
    # The index first: stopped partway, the next copy finds the files missing.
    if index.strip():
        await _add_text(store, namespace, INDEX_KEY, index)
    for name, value in files.items():
        await store_files.aput(store, namespace, f"{MEMORY_PREFIX}{name}", value)


async def _add_text(store: Any, namespace: tuple[str, ...], key: str, text: str) -> None:
    """Put ``text`` after what the file ``key`` holds, unless it is there."""
    item = await store_files.aget(store, namespace, key)
    was = item.value if item is not None else None
    held = _file(key, was).content.rstrip()
    if text.strip() in held:
        return
    joined = f"{held}\n{text}" if held else text
    await store_files.aput(store, namespace, key, store_files.text_value(joined, was))


async def drop_removed(removed: Iterable[Mapping[str, Any]]) -> None:
    """Delete what each deleted bot kept, once its delete has committed. The
    store may be another database than the bots', so it is not one
    transaction; a row left behind is under an id nothing reads again."""
    for bot in removed:
        try:
            if runtime.store is not None:
                await clear(str(bot["bot_id"]))
        except Exception:
            logger.warning("[bots] memory not deleted bot_id=%s", bot["bot_id"], exc_info=True)


# --- as the settings page reads and edits it

_FRONTMATTER = re.compile(r"\A---\n(.*?)\n---", re.DOTALL)
_FIELD = re.compile(r"^(name|description):(.*)$", re.MULTILINE)


def _checked_key(key: str) -> str:
    """A file the bot keeps: its open work, or one in its memory folder."""
    store_files.validate_key(key)
    if key != OPEN_WORK_KEY and not key.startswith(MEMORY_PREFIX):
        raise HTTPException(status_code=400, detail=f"Invalid key: {key!r}")
    return key


def _file(key: str, value: Any) -> BotMemoryFile:
    value = value if isinstance(value, dict) else {}
    return BotMemoryFile(
        key=key,
        content=store_files.stored_text(value),
        modified_at=store_files.coerce_str(value.get("modified_at")) or None,
    )


async def read(bot_id: str) -> BotMemoryOut:
    """Everything the bot keeps: its open work, then its index, then the rest
    by name."""
    store = store_files.require_store(runtime.store)
    files, truncated = await store_files.paginate_namespace(
        store, bot_memory_namespace(bot_id), _file
    )
    first = {OPEN_WORK_KEY: 0, INDEX_KEY: 1}
    files.sort(key=lambda f: (first.get(f.key, 2), f.key))
    return BotMemoryOut(files=files, truncated=truncated)


async def write(bot_id: str, key: str, content: str, modified_at: Optional[str]) -> BotMemoryFile:
    """Replace one file the caller read at ``modified_at``. A new file of
    its memory gets a line in the index, without which the bot never opens it."""
    from src.server.services.bots.shared import require_unchanged

    store = store_files.require_store(runtime.store)
    listed = modified_at is None and key.startswith(MEMORY_PREFIX) and key != INDEX_KEY
    value = await store_files.write_text(
        store, bot_memory_namespace(bot_id), _checked_key(key), content,
        check=lambda changed_at: require_unchanged(changed_at, modified_at),
        after=(lambda: _index(store, bot_id, key.removeprefix(MEMORY_PREFIX), content))
        if listed else None,
    )
    return _file(key, value)


async def _index(store: Any, bot_id: str, name: str, content: str) -> None:
    """Add the index's line for the file ``name`` where it has none, under
    the namespace's lock, which the caller holds."""
    front = _FRONTMATTER.match(content)
    said = {k: v.strip() for k, v in _FIELD.findall(front.group(1))} if front else {}
    title = said.get("name") or posixpath.splitext(posixpath.basename(name))[0]
    hook = f" — {said['description']}" if said.get("description") else ""
    namespace = bot_memory_namespace(bot_id)
    item = await store_files.aget(store, namespace, INDEX_KEY)
    text = _file(INDEX_KEY, item.value if item is not None else None).content
    if _without_links_to(text, name) == text:
        await _add_text(store, namespace, INDEX_KEY, f"- [{title}]({name}){hook}\n")


async def delete(bot_id: str, key: str) -> None:
    """Delete one file, and the index's lines that link to it, which would
    send the bot to a file that is gone."""
    store = store_files.require_store(runtime.store)
    namespace = bot_memory_namespace(bot_id)
    _checked_key(key)
    async with store_files.write_lock(store, namespace):
        await store_files.adelete(store, namespace, key)
        if key == INDEX_KEY or not key.startswith(MEMORY_PREFIX):
            return
        index = await store_files.aget(store, namespace, INDEX_KEY)
        text = _file(INDEX_KEY, index.value).content if index is not None else ""
        kept = _without_links_to(text, key.removeprefix(MEMORY_PREFIX))
        if kept != text:
            await store_files.aput(
                store, namespace, INDEX_KEY, store_files.text_value(kept, index.value)
            )


def _linked(text: str) -> set[str]:
    return {posixpath.normpath(t) for t in re.findall(r"\]\(\s*<?([^)>\s]+)", text)}


def _without_links_to(index: str, name: str) -> str:
    return "".join(line for line in index.splitlines(keepends=True) if name not in _linked(line))


async def clear(bot_id: str) -> None:
    """Delete everything the bot keeps. What a bot from before still had to
    copy from Home is not copied after, or a cleared bot would remember."""
    store = store_files.require_store(runtime.store)
    namespace = bot_memory_namespace(bot_id)
    await bots_db.set_owed_from_home(bot_id, None)
    async with store_files.write_lock(store, namespace):
        while page := await store_files.asearch(store, namespace, limit=100, offset=0):
            for item in page:
                await store_files.adelete(store, namespace, item.key)
