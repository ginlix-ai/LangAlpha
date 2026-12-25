"""Timings only the browser can take, recorded as metrics.

The web app has no metrics exporter of its own, so it posts a measurement here
and the server records it beside its own. A body holds a number and labels from
closed sets, and nothing that says which thread or what it held.
"""

from typing import Annotated

from fastapi import APIRouter
from pydantic import BaseModel, Field

from src.observability import record_thread_open
from src.observability.tracing import ReplayRebuild, ThreadOpenStart
from src.server.utils.api import CurrentUserId

router = APIRouter(prefix="/api/v1/client-timings", tags=["Client timings"])

# Past this a reading is a sleeping laptop, not a slow thread.
_MAX_OPEN_MS = 600_000


class ThreadOpenTiming(BaseModel):
    duration_ms: Annotated[float, Field(ge=0, le=_MAX_OPEN_MS, allow_inf_nan=False)]
    start: ThreadOpenStart
    rebuild: ReplayRebuild


@router.post("/thread-open", status_code=204)
async def report_thread_open(body: ThreadOpenTiming, _user_id: CurrentUserId) -> None:
    """Record how long a thread took to open. The app sends this only when the
    replay it opened with asked for it (``replay_done.rebuild``)."""
    record_thread_open(body.duration_ms, start=body.start, rebuild=body.rebuild)
