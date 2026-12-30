"""The chart views a turn's request carries, for its sandbox jobs.

A message sent from a surface showing a chart names the view (symbol,
interval, theme, visible range, size) in the request's ``chart_views``, so a
chart snapshot the agent takes in that turn looks like what the user sees.
The model reads which charts are open in one line; the views themselves ride the turn's graph config (``command_handoff.JOB_ENV_KEY``), which every tool call
of the turn, a subagent's included, inherits, to every Bash and ExecuteCode
job as chartkit's ``CHART_VIEWS_ENV`` (``command_env`` spells it). ``snapshot()`` reads it and bounds the
sizes itself, since it must check the variable anyway.
"""

import json
from collections.abc import Sequence
from typing import Any, Optional

from chartkit.protocol import CHART_VIEWS_ENV
from src.server.models.chart_layer import make_chart_id
from src.server.models.chart_view import ChartView
from src.server.models.additional_context import WidgetContext
from src.server.utils.widget_context import parse_widget_contexts

#: The latest ones kept.
MAX_CHART_VIEWS = 8


def _open_charts(views: Optional[Sequence[ChartView]]) -> list[ChartView]:
    """The latest view of each chart in the order last seen, at most
    ``MAX_CHART_VIEWS``. A layout and a single chart of one ticker and
    timeframe are two charts."""
    latest: dict[tuple[str, bool], ChartView] = {}
    for view in views or ():
        key = (make_chart_id(view.symbol, view.timeframe), view.layout is not None)
        latest.pop(key, None)
        latest[key] = view
    return list(latest.values())[-MAX_CHART_VIEWS:]


def chart_views_env(views: Optional[Sequence[ChartView]]) -> dict[str, str]:
    """The environment the request's chart views add to its turn's jobs, as a
    compact JSON list; nothing when it has none."""
    kept = [view.model_dump(exclude_none=True) for view in _open_charts(views)]
    return {CHART_VIEWS_ENV: json.dumps(kept, separators=(",", ":"))} if kept else {}


#: The ``widget_type`` of a chart's picture attached beside the chat (``CHART_CONTEXT_TYPE`` in the web app).
CHART_PICTURE_TYPE = "chat.chart"

#: The skills MarketView sends with an instruction naming the chart on screen.
_CHART_SKILLS = frozenset({"chart-annotation", "chart-layout"})


def _named_by_the_page(context: Any) -> bool:
    read = context.get if isinstance(context, dict) else lambda key: getattr(context, key, None)
    return read("type") == "skills" and read("name") in _CHART_SKILLS and bool(read("instruction"))


def _pictured(view: ChartView, cards: Sequence[WidgetContext]) -> bool:
    """Whether a picture of this chart came with the message. Told to capture
    one it already has, the agent does. A chart keeps its id across intervals,
    and its picture is of the ones it was taken at."""
    shown = (view.layout.id, view.layout.timeframes) if view.layout else (view.id, [view.timeframe])
    return any(shown == (card.data.get("view"), card.data.get("timeframes")) for card in cards)


def on_screen_reminder(
    views: Optional[Sequence[ChartView]], additional_context: Optional[Sequence[Any]]
) -> Optional[str]:
    """Which charts sit beside the chat as the user sends, so "this chart" has
    a meaning and the agent knows there is something to look at. None where
    the page already says so. A view with no id is an older page's, which
    cannot be captured."""
    if any(_named_by_the_page(c) for c in additional_context or ()):
        return None
    cards = [c for c in parse_widget_contexts(list(additional_context or ())) if c.widget_type == CHART_PICTURE_TYPE]
    names, to_capture = [], False
    for view in _open_charts(views):
        if not (view.layout or view.id):
            continue
        name = f"{view.symbol} {view.timeframe} {'layout' if view.layout else 'chart'}"
        if _pictured(view, cards):
            name += " (picture attached)"
        else:
            to_capture = True
        names.append(name)
    if not names:
        return None
    capture = " `la charts inspect` captures what they see." if to_capture else ""
    return (
        "\n\n<system-reminder>\n"
        f"On the user's screen when they sent this message: {', '.join(names)}.{capture}\n"
        "</system-reminder>"
    )
