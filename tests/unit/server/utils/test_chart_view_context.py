"""The chart views a request carries, as its turn's jobs get them: the latest
view of each chart, at most eight, as compact JSON in
``LANGALPHA_CHART_VIEWS``."""

import json

import pytest

from chartkit.protocol import CHART_VIEWS_ENV
from src.server.models.chat import ChatRequest
from src.server.utils.chart_view_context import chart_views_env, on_screen_reminder


def _view(symbol: str = "NVDA", timeframe: str = "1day", **extra) -> dict:
    return {
        "symbol": symbol,
        "timeframe": timeframe,
        "theme": "dark",
        "from": "2026-01-02",
        "to": "2026-10-30",
        "width": 1200,
        "height": 600,
        **extra,
    }


def _request(*views: dict) -> ChatRequest:
    return ChatRequest(
        workspace_id="w",
        messages=[{"role": "user", "content": "hi"}],
        chart_views=list(views),
    )


def _views(*views: dict) -> list[dict]:
    env = chart_views_env(_request(*views).chart_views)
    assert list(env) == [CHART_VIEWS_ENV]
    return json.loads(env[CHART_VIEWS_ENV])


class TestChartViewsEnv:
    def test_the_latest_view_of_each_chart_in_the_order_last_seen(self):
        views = _views(
            _view("NVDA", theme="dark"),
            _view("AAPL"),
            _view("nvda", theme="light"),
        )

        assert [(v["symbol"], v["theme"]) for v in views] == [
            ("AAPL", "dark"),
            ("nvda", "light"),
        ]
        assert views[0] == _view("AAPL")

    def test_compact_json(self):
        env = chart_views_env(_request(_view()).chart_views)
        assert " " not in env[CHART_VIEWS_ENV]

    def test_the_language_is_passed_when_sent(self):
        assert _views(_view(locale="zh-CN"))[0]["locale"] == "zh-CN"
        assert "locale" not in _views(_view())[0]

    def test_the_size_is_passed_as_sent(self):
        """chartkit bounds it, where the variable is read."""
        assert _views(_view(width=9000, height=50))[0]["width"] == 9000

    def test_one_chart_per_interval(self):
        assert len(_views(_view("NVDA", "1day"), _view("NVDA", "5min"))) == 2

    def test_one_chart_per_listing_whichever_spelling(self):
        """Keyed as the chart is (``make_chart_id``), so two spellings of one
        listing are one chart."""
        views = _views(_view("600519.SS"), _view("600519.sh", theme="light"))
        assert [(v["symbol"], v["theme"]) for v in views] == [("600519.sh", "light")]

    def test_a_layout_and_a_chart_of_one_listing_are_two(self):
        views = _views(_view(id=VIEW_ID), _view(layout=LAYOUT))
        assert [v.get("layout", {}).get("id") for v in views] == [None, LAYOUT["id"]]

    def test_an_id_no_tab_answers_to_costs_only_the_id(self):
        assert "id" not in _views(_view(id="../../x"))[0]

    def test_at_most_the_latest_eight(self):
        views = _views(*(_view(f"S{i}") for i in range(12)))
        assert [v["symbol"] for v in views] == [f"S{i}" for i in range(4, 12)]

    def test_nothing_without_views(self):
        assert chart_views_env(None) == {}
        assert chart_views_env(_request().chart_views) == {}


def test_independent_layout_windows_follow_the_turn():
    layout = {
        "id": "cf331af9-8511-470a-8171-099be7a25377",
        "linked": False,
        "selection": {"panel": "monthly-returns", "from": 1767312000, "to": 1769731200},
        "manual": [False, True],
        "timeframes": ["1day", "15min"],
        "windows": [["2026-01-02", "2026-02-12"], ["2026-04-01", "2026-07-01"]],
    }
    assert _views(_view(layout=layout))[0]["layout"] == layout
    partial = {**layout, "windows": [layout["windows"][0], None]}
    assert _views(_view(layout=partial))[0]["layout"] == partial
    no_primary = {**_view(), "from": None, "to": None}
    assert not _request(no_primary).chart_views
    partial["windows"] = [None, layout["windows"][1]]
    assert _views({**no_primary, "layout": partial})[0]["layout"] == partial
    assert not _request(_view(layout={**layout, "windows": layout["windows"] * 3})).chart_views


def test_layout_comparison_keeps_the_matched_session_and_lookback():
    layout = {
        "id": "cf331af9-8511-470a-8171-099be7a25377",
        "linked": True,
        "windows": [["2026-01-02", "2026-02-17"]],
        "selection": {
            "panel": "similar-periods",
            "from": 1767312000,
            "to": 1771286400,
            "match": {"time": 1770076800, "length": 20},
        },
    }
    assert _views(_view(layout=layout))[0]["layout"] == layout
    layout["selection"]["match"]["length"] = 99
    assert not _request(_view(layout=layout)).chart_views


VIEW_ID = "8e12689e-7d11-4b4b-b866-5ed93fbb438c"
LAYOUT = {
    "id": "69bff363-d125-4057-9ab6-8a013fd09928",
    "linked": True,
    "windows": [["2026-01-02", "2026-10-30"]] * 3,
}


class TestOnScreenReminder:
    def test_names_each_chart_and_how_to_see_it(self):
        views = _request(_view(id=VIEW_ID), _view("AAPL", "1hour", layout=LAYOUT)).chart_views
        assert on_screen_reminder(views, None) == (
            "\n\n<system-reminder>\n"
            "On the user's screen when they sent this message: NVDA 1day chart, AAPL 1hour layout. "
            "`la charts inspect` captures what they see.\n"
            "</system-reminder>"
        )

    def test_offers_no_capture_of_a_chart_whose_picture_came_along(self):
        def card(**data):
            return {"type": "widget", "widget_type": "chat.chart", "widget_id": "w", "label": "NVDA", "text": "x", "data": data}

        open_layout = {**LAYOUT, "timeframes": ["1day", "1hour"]}
        views = _request(_view(id=VIEW_ID), _view(layout=open_layout)).chart_views
        chart = card(view=VIEW_ID, timeframes=["1day"])
        layout = card(view=LAYOUT["id"], timeframes=["1day", "1hour"], layout="Trend")
        both = on_screen_reminder(views, [chart, layout])
        assert "NVDA 1day chart (picture attached), NVDA 1day layout (picture attached).\n" in both
        assert "la charts inspect" not in both
        one = on_screen_reminder(views, [chart])
        assert "NVDA 1day chart (picture attached), NVDA 1day layout. `la charts inspect`" in one
        # One pane's interval changed since.
        assert one == on_screen_reminder(views, [chart, card(view=LAYOUT["id"], timeframes=["1day", "5min"])])

    @pytest.mark.parametrize("data", [
        {"view": VIEW_ID, "timeframes": ["5min"]},
        {"view": LAYOUT["id"], "timeframes": ["1day"]},
        {},
    ])
    def test_a_picture_from_before_the_user_moved_on_is_not_of_the_open_chart(self, data):
        views = _request(_view(id=VIEW_ID)).chart_views
        card = {"type": "widget", "widget_type": "chat.chart", "widget_id": "w", "label": "NVDA", "text": "x", "data": data}
        assert "attached" not in on_screen_reminder(views, [card])

    def test_silent_where_the_page_already_says_it(self):
        views = _request(_view(id=VIEW_ID)).chart_views
        page = {"type": "skills", "name": "chart-annotation", "instruction": "The user is viewing"}
        picked = {"type": "skills", "name": "chart-annotation"}
        assert on_screen_reminder(views, [page]) is None
        assert on_screen_reminder(views, [picked]) is not None

    def test_silent_with_nothing_to_capture(self):
        assert on_screen_reminder(None, None) is None
        assert on_screen_reminder(_request(_view()).chart_views, None) is None
