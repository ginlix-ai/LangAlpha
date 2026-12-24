---
channel: kalshi.markets
summary: Kalshi prediction markets by keyword or volume, with bid/ask, last price and volume · $0.0085
aliases: [kalshi, prediction market, event odds, election odds, fed odds, implied probability, event contracts, betting odds, 预测市场, 事件合约]
inputs:
  search: {type: string}
  status: {type: string}
  sort: {type: string}
  limit: {type: integer, minimum: 1}
  pagination_key: {type: string}
fields: [ticker, event_ticker, series_ticker, event_title, title, yes_subtitle, status, result, open_time, close_time, expected_expiration_time, rules_primary, outcomes, last_price, volume, open_interest, updated_at]
---
What a regulated US exchange prices for a macro, political or company event, and how much trades on it.

- Each strike is its own market (`KXRATECUTCOUNT-26DEC31-T0` is "exactly 0 cuts"); `event_ticker` groups them under `event_title`. Read the ladder, not one row.
- Prices are dollars 0 to 1, read as the implied probability of Yes. `updated_at` is the freshness of a row.
- `status: open` and `sort: volume` worked.
- `ticker` is what kalshi.trades takes. Pass a result's `next` as `pagination_key` for the next page.
- `outcomes` is a list of `{label, bid, ask}` for Yes and No. `volume` and `open_interest` count contracts. `result` is null until the market settles. Times are ISO strings.

Inputs: {"status": "open", "sort": "volume", "limit": 10}

Sample:
{"ticker": "KXSB-27-CHI", "event_ticker": "KXSB-27", "series_ticker": "KXSB", "event_title": "2027 Pro Football Champion", "title": "Will Chicago win the 2027 Pro Football Championship?", "yes_subtitle": "Chicago", "status": "open", "result": null, "open_time": "2026-02-08T20:00:00Z", "close_time": "2029-02-13T23:30:00Z", "expected_expiration_time": "2027-02-14T23:30:00Z", "rules_primary": "If Chicago wins the 2027 Pro Football Championship, then the market resolves to Yes.", "outcomes": [{"label": "Yes", "bid": 0.1, "ask": 0.11}, {"label": "No", "bid": 0.89, "ask": 0.9}], "last_price": 0.11, "volume": 40873244, "open_interest": 26210455, "updated_at": "2026-12-17T17:33:02.276945Z"}

Checked 2026-12-17: 2 of 2 runs usable · 3.2 s · $0.0085 a call.
