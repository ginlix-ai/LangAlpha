"""A thread's usage: tokens, charges and list value, by model and by agent."""

from src.server.database.pool import DATABASE_UNAVAILABLE
from src.server.dependencies.principal import ReadUserId
from src.server.models.thread_usage import ThreadUsageResponse
from src.server.services.shared_workspaces.access import thread_access
from src.server.services.thread_usage import read_thread_usage
from src.server.utils.api import database_unavailable
from src.server.utils.pg_sanitize import normalize_uuid

from ._deps import logger, router


@router.get("/{thread_id}/usage", response_model=ThreadUsageResponse)
async def get_thread_usage(thread_id: str, x_user_id: ReadUserId):
    """Everything the thread's model calls and tools used, cut turns included."""
    try:
        await thread_access(thread_id, x_user_id)
        # The access check reads any spelling of the id; the usage read
        # binds it as a uuid, so it gets the canonical one.
        return await read_thread_usage(normalize_uuid(thread_id), x_user_id)
    except DATABASE_UNAVAILABLE as e:
        raise database_unavailable(f"reading usage of thread {thread_id}", logger, e)
