"""Post-commit cleanup shared by explicit and automatic thread deletion."""

import src.packs as packs
from src.server.database.conversation import thread_exists_key
from src.server.services.thread_feed import publish_thread_deleted
from src.server.services.workspace_manager import prune_thread_dirs_soon
from src.utils.cache.redis_cache import get_cache_client


async def delete_user_thread(thread_id: str, user_id: str, workspace_id: str, *, shared: bool) -> None:
    """Detach other authors' chats inside the deletion fence, then notify each
    author privately. The parent itself may already be private."""
    from src.server.database.thread_fork import close_side_chats
    from src.server.ports.thread_lifecycle_feed import EVENT_VERSION, publish_user_event
    from src.server.services import pending_work
    from src.server.services.commands.control import delete_thread_ending_commands

    authors: set[str] = set()

    async def prepare(conn):
        authors.update(await close_side_chats(conn, thread_id, user_id, shared=shared))
        await pending_work.thread_deleted(thread_id, conn=conn)

    await delete_thread_ending_commands(thread_id, before_delete=prepare)
    for author in authors:
        await publish_user_event(author, {
            "v": EVENT_VERSION, "type": "thread_list_changed", "workspace_id": workspace_id,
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
