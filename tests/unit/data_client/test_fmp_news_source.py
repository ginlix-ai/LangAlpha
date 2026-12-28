"""FMP news: New York times read as such, and the window and order applied."""

from unittest.mock import AsyncMock, patch

import pytest

from src.data_client.fmp.news_source import FMPNewsSource


@pytest.mark.asyncio
async def test_a_window_is_exact_and_oldest_first_starts_at_its_oldest():
    client = AsyncMock()
    client.__aenter__.return_value = client
    client.get_stock_news.return_value = [
        {"url": at, "title": at, "publishedDate": f"2026-12-{at}:00"}
        for at in ("19 21:00", "19 18:00", "15 12:00", "09 20:00", "09 18:00")
    ]
    with patch("src.data_client.fmp.news_source.FMPClient", return_value=client):
        page = await FMPNewsSource().get_news(
            tickers=["RY.TO"], limit=2, order="asc",
            published_after="2026-12-10T00:00:00Z", published_before="2026-12-20T00:00:00Z",
        )

    # Midnight UTC is the evening before in New York.
    asked = client.get_stock_news.await_args.kwargs
    assert (asked["from_date"], asked["to_date"]) == ("2026-12-09", "2026-12-19")
    assert [a["published_at"] for a in page["results"]] == [
        "2026-12-10T01:00:00Z", "2026-12-15T17:00:00Z",
    ]
