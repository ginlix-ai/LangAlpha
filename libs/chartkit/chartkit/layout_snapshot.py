"""Private layout rendering for la. The bundled MarketView validates every draft."""

import json
import re
import sys
from uuid import uuid4

from .schema import TIMEFRAMES
from ._bars_source import ChartBars
from ._renderer import RENDERER, SnapshotJob, SnapshotUnavailable
from ._snapshot import _out_path
from ._util import tz_for_symbol
from ._view import Frame, choose_look, user_locale, user_view, user_views


def snapshot(
    layout, *, symbol=None, view=None, width=None, height=None, theme=None, select=None
):
    if not isinstance(layout, dict):
        raise ValueError("Expected a layout JSON object.")
    views = user_views()
    if not symbol and views:
        symbol = views[-1].symbol
    if not symbol or not re.fullmatch(r"[A-Z0-9^][A-Z0-9.^=_:-]{0,39}", symbol):
        raise ValueError("Supply --symbol TICKER.")
    timeframe = layout.get("timeframe", "1day")
    if timeframe not in TIMEFRAMES:
        raise ValueError("Choose a supported chart timeframe.")
    # With every pane pinned, the first pane supplies the chart view's clock.
    panes = layout.get("panes")
    if isinstance(panes, list) and panes and all(isinstance(p, dict) and p.get("timeframe") in TIMEFRAMES for p in panes):
        if all(p["timeframe"] != timeframe for p in panes):
            timeframe = panes[0]["timeframe"]
    user, others = user_view(symbol, timeframe, layout=True)
    if view == "mobile":
        width, height = width or 390, height or 500
    elif view == "desktop":
        width, height = width or 1100, height or 740
    elif view == "user":
        if not user:
            raise ValueError(
                f"No {timeframe} view for this symbol. Omit --view or specify --width and --height."
            )
    elif view is not None:
        raise ValueError("Choose --view user, desktop or mobile.")
    look = choose_look("snapshot", symbol, timeframe, user, others, theme, width, height)
    window = None
    if view == "user" and user:
        window = user.layout or {"windows": [user.window], "linked": True}
    if select is not None and not re.fullmatch(
        r"(monthly-returns:[0-9]{4}-(0[1-9]|1[0-2])|(similar-periods|big-moves|drawdowns|squeezes|opening-range|custom-[a-z0-9-]{1,32}):[1-9][0-9]{0,2})",
        select,
    ):
        raise ValueError(
            "Use --select PANEL:CHOICE with a month (YYYY-MM) or 1-based button number."
        )
    out = _out_path(None, f"layout-{uuid4().hex[:12]}.png", "snapshot")
    tz = tz_for_symbol(symbol)
    job = SnapshotJob(
        symbol=symbol,
        timeframe=timeframe,
        tz=tz,
        layer=None,
        path=str(out),
        theme=look.theme,
        width=look.width,
        height=look.height,
        locale=user_locale() or "en-US",
        bars=ChartBars(symbol, timeframe, tz, None),
        frame=Frame("default"),
        layout=layout,
        select=select,
        layout_view=window,
    )
    result = RENDERER.run(job)
    if result.page_errors:
        raise SnapshotUnavailable(result.page_errors[0])
    lines = [look.line, result.report["text"]]
    return {"path": str(out), "report": "\n".join(lines)}


if __name__ == "__main__":
    try:
        print(json.dumps(snapshot(**json.load(sys.stdin))))
    except (ValueError, SnapshotUnavailable, OSError) as exc:
        sys.exit(str(exc))
