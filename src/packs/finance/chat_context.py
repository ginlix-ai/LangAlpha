"""What a chat request sent from a chart adds to its turn: the selections
made on the chart, and the charts on screen."""

from __future__ import annotations

from typing import Any

from src.server.pack_api.chat import ChatTurnContext
from src.server.utils.chart_selection_context import (
    build_chart_selection_reminder,
    parse_chart_selection_contexts,
    serialize_chart_selections_for_metadata,
)
from src.server.utils.chart_view_context import chart_views_env, on_screen_reminder


def read(request: Any) -> ChatTurnContext:
    """Raises pydantic's ``ValidationError`` for a selection that does not
    hold."""
    selections = parse_chart_selection_contexts(request.additional_context)
    metadata = (
        {"chart_selections": serialize_chart_selections_for_metadata(selections)}
        if selections
        else {}
    )
    on_screen = on_screen_reminder(request.chart_views, request.additional_context)
    reminder = "".join(filter(None, (on_screen, build_chart_selection_reminder(selections)))) or None
    job_env = chart_views_env(request.chart_views)
    # The CLI can offer layouts even when this turn starts outside a chart.
    job_env["LANGALPHA_MARKET_LAYOUTS"] = "1"
    return ChatTurnContext(metadata=metadata, reminder=reminder, job_env=job_env)
