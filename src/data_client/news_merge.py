"""One news list out of several, with room in it for every ticker asked for."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from market_protocol import display_spelling

_OLDEST = datetime.min.replace(tzinfo=timezone.utc)  # an unparseable time reads as oldest


def instant(text: Any) -> datetime | None:
    """An ISO 8601 date or date-time as an instant; one with no zone reads as UTC."""
    try:
        at = datetime.fromisoformat(str(text or ""))
    except ValueError:
        return None
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def _published(article: dict[str, Any]) -> datetime:
    """The publication instant: sources differ in offset, so text does not sort."""
    return instant(article.get("published_at")) or _OLDEST


def in_window(
    articles: list[dict[str, Any]], after: str | None, before: str | None
) -> list[dict[str, Any]]:
    """The *articles* published in the window, for a source that cannot filter by time."""
    lo, hi = instant(after), instant(before)
    return [
        a for a in articles
        if (lo is None or _published(a) >= lo) and (hi is None or _published(a) <= hi)
    ]


def merge_news(
    feeds: list[list[dict[str, Any]]],
    *,
    tickers: list[str],
    limit: int,
    newest_first: bool = True,
) -> list[dict[str, Any]]:
    """At most *limit* stories of *feeds* in time order, an equal share kept for each ticker.

    By time alone one busy ticker, with dozens of stories a day, would push every
    story on the others off the list. What a ticker's share leaves empty goes to
    the next stories by time; with more tickers than *limit*, the shares go by time
    too. A share is taken from what *feeds* hold: a source that cut its own list by
    time has already dropped a quiet ticker's stories.

    A story several feeds carry is one row, naming the tickers of each.
    """
    by_id: dict[str, dict[str, Any]] = {}
    for article in (a for feed in feeds for a in feed):
        row = by_id.setdefault(article["id"], {**article, "tickers": []})
        row["tickers"] += [t for t in article.get("tickers") or [] if t not in row["tickers"]]
    ordered = sorted(by_id.values(), key=_published, reverse=newest_first)

    # Sources spell a listing their own way (600519.SS, 600519.SH).
    asked = {display_spelling(t) for t in tickers}
    share = max(limit // max(len(asked), 1), 1)
    room = dict.fromkeys(asked, share)
    shared: set[str] = set()
    for article in ordered:
        for ticker in {display_spelling(t) for t in article["tickers"]} & asked:
            if room[ticker] > 0:
                room[ticker] -= 1
                shared.add(article["id"])
    # Stable, so each part stays in time order: shares first, then the rest.
    kept = {a["id"] for a in sorted(ordered, key=lambda a: a["id"] not in shared)[:limit]}
    return [a for a in ordered if a["id"] in kept]
