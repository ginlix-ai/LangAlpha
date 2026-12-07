"""Runs: a turn's lifecycle, its event streams, and the outbox that carries
out what a run leaves to do."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton


def _http() -> HttpPart:
    from src.server.app.sessions import router as sessions_router

    return HttpPart(
        routers=(
            sessions_router,  # /api/v1/sessions - Active session stats
        ),
    )


def _restart_resume() -> None:
    from src.server.services.report_back import restart

    restart.register_outbox_executors()


def _steers() -> None:
    from src.server.services.report_back import steer_executor

    steer_executor.register_outbox_executors()


def _user_feed() -> None:
    from src.server.services.runs import user_feed

    user_feed.register_outbox_executors()


async def _stop_outbox_drainer() -> None:
    from src.server.services.hook_outbox import HookOutboxDrainer

    await HookOutboxDrainer.get_instance().stop()


PACK = Pack(
    name="server.runs",
    server=ServerPart(
        http=_http,
        outbox_executors=(_restart_resume, _steers, _user_feed),
        services=(
            # A run that dies before its terminal never stamps a TTL, so its event
            # stream would stay resident forever.
            singleton("StreamRetentionSweeper", "src.server.services.stream_retention_sweep"),
        ),
        # The drainer posts the turns of report-backs, resumes and steers.
        turn_starters=(("HookOutboxDrainer", _stop_outbox_drainer),),
    ),
)
