"""Post-commit cleanup shared by explicit and automatic thread deletion."""

from typing import Any

import src.packs as packs
from src.server.database.conversation import thread_exists_key
from src.server.database.conversation.thread_reach import NOBODY
from src.server.services.thread_feed import publish_thread_deleted
from src.server.services.workspace_manager import prune_thread_dirs_soon
from src.utils.cache.redis_cache import get_cache_client


#: Why a group chat is not deleted now.
BOT_ANSWERING = (
    "A bot is still answering in this chat. Wait for it to finish, then delete the chat."
)


async def delete_user_thread(thread_id: str, user_id: str, workspace_id: str, *, shared: bool) -> None:
    """Detach other authors' chats inside the deletion fence, then notify each
    author privately. The parent itself may already be private.

    A group chat's delete takes every conversation a workspace bot answered
    it in with it, in its transaction, since they hold what the chat said and
    nobody could delete them after. Refused (``MutationConflict``) while a
    turn runs in one, as the delete of a thread with a turn running is; a
    call still queued goes with its conversation."""
    from src.server.database import shared_bots
    from src.server.database.thread_fork import close_side_chats
    from src.server.ports.thread_lifecycle_feed import EVENT_VERSION, publish_user_event
    from src.server.services import pending_work
    from src.server.services.commands.control import delete_thread_ending_commands
    from src.server.services.thread_mutation import ThreadMutationRunner

    # Whose list changed, by the workspace it is of.
    told: set[tuple[str, str]] = set()
    conversations: list[dict[str, Any]] = []

    async def prepare(conn):
        authors = await close_side_chats(conn, thread_id, user_id, shared=shared)
        told.update((author, workspace_id) for author in authors)
        await pending_work.thread_deleted(thread_id, conn=conn)
        for found in await shared_bots.conversations_for(conn, thread_id):
            await ThreadMutationRunner.get_instance().hold_too(
                conn, found["thread_id"], busy=BOT_ANSWERING
            )
            authors = await close_side_chats(conn, found["thread_id"], user_id, shared=True)
            told.update((author, found["workspace_id"]) for author in authors)
            await pending_work.thread_deleted(found["thread_id"], conn=conn)
            conversations.append(found)
        return [found["thread_id"] for found in conversations]

    await delete_thread_ending_commands(thread_id, before_delete=prepare)
    for found in conversations:
        await thread_deleted(
            user_id=found["holder_id"],
            thread_id=found["thread_id"],
            workspace_id=found["workspace_id"],
            shared_org=found["org_id"],
            private_to=None if found["shared"] else NOBODY,
        )
    for author, of in told:
        await publish_user_event(author, {
            "v": EVENT_VERSION, "type": "thread_list_changed", "workspace_id": of,
        })


async def thread_deleted(
    *,
    user_id: str,
    thread_id: str,
    workspace_id: str | None,
    private_to: str | None,
    shared_org: str | None = None,
) -> None:
    # A recreated thread id must not inherit the old thread's caches.
    cache = get_cache_client()
    if cache.enabled and cache.client:
        try:
            await cache.client.delete(
                thread_exists_key(thread_id), *packs.thread_cache_keys(thread_id)
            )
        except Exception:
            pass
    if workspace_id:
        prune_thread_dirs_soon(workspace_id)
    await publish_thread_deleted(
        user_id=user_id,
        thread_id=thread_id,
        workspace_id=workspace_id,
        shared_org=shared_org,
        private_to=private_to,
    )
