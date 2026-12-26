"""Bots: named colleagues a person makes, each with one conversation, and
their mentions and answers in shared threads."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton


def _http() -> HttpPart:
    from src.server.app.bot_group_chats import router as bot_group_chats_router
    from src.server.app.bots import router as bots_router
    from src.server.app.thread_posts import router as thread_posts_router
    from src.server.app.workspace_bots import router as workspace_bots_router

    return HttpPart(
        routers=(
            bots_router,  # /api/v1/bots/* - A person's bots, behind the bots feature
            workspace_bots_router,  # /api/v1/workspace-bots/* - Bots made in a shared workspace (flag workspace_bots)
            thread_posts_router,  # /api/v1/threads/{id}/posts, /api/v1/shared-workspaces/{id}/bots (flag bots_in_shared_workspaces)
            bot_group_chats_router,  # /api/v1/group-chats - `la groups`, read by the bot that runs it (same flag)
        ),
    )


def _mentions() -> None:
    from src.server.services.report_back import mention
    from src.server.services.thread_posts import fallback

    mention.register_outbox_executors()
    fallback.register_outbox_executors()


PACK = Pack(
    name="server.bots",
    server=ServerPart(
        http=_http,
        outbox_executors=(_mentions,),
        services=(
            # Puts group chats' files in their workspaces' folders once those run;
            # a claim on each file's row in Postgres dedups it across workers.
            singleton("PostFilePlacer", "src.server.services.thread_posts.placing"),
        ),
    ),
)
