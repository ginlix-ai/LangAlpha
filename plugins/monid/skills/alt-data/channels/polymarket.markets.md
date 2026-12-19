---
channel: polymarket.markets
summary: Polymarket markets by keyword or volume, outcome prices, condition ids, 1d/7d/30d volume · $0.0085
aliases: [polymarket, prediction market, event odds, election odds, crypto odds, implied probability, betting odds, crowd forecast, 预测市场, 概率]
inputs:
  search: {type: string}
  status: {type: string}
  sort: {type: string}
  limit: {type: integer, minimum: 1}
  pagination_key: {type: string}
fields: [condition_id, market_id, market_slug, title, description, status, winning_side, start_time, end_time, event_slug, event_title, outcomes, total_volume_usd, liquidity_usd, tags, is_neg_risk, rolling_metrics]
---
The crowd's odds on an event and how much money backs them, from the largest crypto prediction market.

- `condition_id` is what polymarket.trades and polymarket.candles take. `event_slug` ties a market to its polymarket.events row.
- `status: open` and `sort: volume` worked here (polymarket.events wants `volume_7d` and the like).
- Pass a result's `next` as `pagination_key` for the next page.
- `outcomes` is a list of `{label, token_id, price}`, `price` the implied probability of that outcome. `winning_side` is `UNKNOWN` until the market resolves. `tags` is a list of strings. `rolling_metrics` holds volume, buy and sell volume, trades and open-interest change over 1d, 7d and 30d (`volume_7d`, `oi_change_1d`, ...) and `computed_at`.

Inputs: {"status": "open", "sort": "volume", "limit": 10}

Sample:
{"condition_id": "0x0b4cc3b739e1dfe5d73274740e7308b6fb389c5af040c3a174923d928d134bee", "market_id": "703258", "market_slug": "will-jesus-christ-return-before-2027", "title": "Will Jesus Christ return before 2027?", "description": "This market will resolve to \"Yes\" if The Second Coming of Jesus Christ occurs by December 31, 2026,…", "status": "open", "winning_side": "UNKNOWN", "start_time": "2025-11-25T18:08:21.296000Z", "end_time": "2027-01-01T04:59:00Z", "event_slug": "will-jesus-christ-return-before-2027", "event_title": "Will Jesus Christ return before 2027?", "outcomes": [{"label": "Yes", "token_id": "69324317355037271422943965141382095011871956039434394956830818206664869608517", "price": 0.0030000000000000027}, {"label": "No", "token_id": "51797157743046504218541616681751597845468055908324407922581755135522797852101", "price": 0.997}], "total_volume_usd": 58424942.987383, "liquidity_usd": 2449564.950312, "tags": ["Culture", "Parent For Derivative"], "is_neg_risk": false, "rolling_metrics": {"volume_1d": 37516.99269799888, "volume_7d": 206712.68873799592, "volume_30d": 1700991.2196089998, "buy_volume_1d": 19002.49634899944, "buy_volume_7d": 111870.47436899692, "buy_volume_30d": 861816.8178000003, "sell_volume_1d": 18514.49634899944, "sell_volume_7d": 94842.21436900273, "sell_volume_30d": 839174.4018089995, "trades_1d": 104, "trades_7d": 2496, "trades_30d": 5826, "buys_1d": 39, "buys_7d": 1208, "buys_30d": 2793, "sells_1d": 65, "sells_7d": 1288, "sells_30d": 3033, "oi_change_1d": 17707.080000000075, "oi_change_7d": 13988.259999999776, "oi_change_30d": 21940.13299100008, "computed_at": "2026-12-17T16:00:04Z"}}

Checked 2026-12-17: 2 of 2 runs usable · 3.1 s · $0.0085 a call.
