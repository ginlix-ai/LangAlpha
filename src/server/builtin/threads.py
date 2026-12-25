"""Threads: their messages and control, their lifecycle feed, and the
summary an idle thread gets while its prompt cache is warm, and the next
message suggested after a turn."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton


def _http() -> HttpPart:
    from src.server.app.client_timings import router as client_timings_router
    from src.server.app.threads import router as threads_router
    from src.server.app.user_events import router as user_events_router

    return HttpPart(
        routers=(
            threads_router,  # /api/v1/threads/* - Thread CRUD, messages, control
            user_events_router,  # /api/v1/users/me/thread-events - Thread lifecycle SSE feed
            client_timings_router,  # /api/v1/client-timings/* - Browser-measured timings, as metrics
        ),
    )


def _idle_compaction() -> None:
    from src.server.services import idle_compaction

    idle_compaction.register_outbox_executors()


def _prompt_suggestion() -> None:
    from src.server.handlers import prompt_suggestion

    prompt_suggestion.register_outbox_executors()


PACK = Pack(
    name="server.threads",
    server=ServerPart(
        http=_http,
        outbox_executors=(_idle_compaction, _prompt_suggestion),
        services=(singleton("SideChatSweeper", "src.server.services.forks.cleanup"),),
    ),
)
