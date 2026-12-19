---
channel: polymarket.events
summary: Top Polymarket events by 1d/7d/30d volume, open interest or trades, with market counts · $0.0085
aliases: [polymarket events, prediction market, hottest markets, event odds, election odds, crowd forecast, open interest, 预测市场, 热门事件]
inputs:
  status: {type: string}
  sort: {type: string, enum: [created, created_asc, start_date, start_date_asc, end_date, end_date_desc, title, relevance, volume_1d, volume_7d, volume_30d, volume_all_time, open_interest, trades_1d, trades_7d, trades_30d]}
  limit: {type: integer, minimum: 1}
  pagination_key: {type: string}
fields: [id, slug, title, description, tags, end_date, status, neg_risk, market_count, total_volume_usd, trades_all_time, liquidity_usd, current_oi_usd, rolling_metrics]
---
Where prediction-market money is moving: the events drawing the most volume or open interest.

- An event groups several markets (`market_count`) and carries no odds: get the markets and their odds from polymarket.markets with `search` on the event `title`, matching `event_slug` to this `slug`.
- Pass a result's `next` as `pagination_key` for the next page.
- `tags` is a list of `{slug, label}`. `rolling_metrics` holds volume, buy and sell volume, trades, buys, sells and open-interest change over 1d, 7d and 30d (`volume_7d`, `oi_change_1d`, ...) and `computed_at`. `neg_risk` true means the markets are mutually exclusive outcomes of one question.

Inputs: {"status": "open", "sort": "volume_7d", "limit": 10}

Sample:
{"id": "1488034", "slug": "what-price-will-bitcoin-hit-in-december-2026", "title": "What price will Bitcoin hit in December?", "description": "What price will Bitcoin hit in December?", "tags": [{"slug": "bitcoin", "label": "Bitcoin"}, {"slug": "monthly", "label": "Monthly"}], "end_date": "2027-01-01T05:00:00Z", "status": "open", "neg_risk": false, "market_count": 45, "total_volume_usd": 8669183.016437, "trades_all_time": 122912, "liquidity_usd": 2284708.6699719997, "current_oi_usd": 2274215.239242, "rolling_metrics": {"volume_1d": 1045750.6470580001, "volume_7d": 4387006.892329, "volume_30d": 8669183.016437, "buy_volume_1d": 806855.932153, "buy_volume_7d": 3516536.214678, "buy_volume_30d": 6971075.747326, "sell_volume_1d": 238894.714905, "sell_volume_7d": 870470.677651, "sell_volume_30d": 1698107.269111, "trades_1d": 9515, "trades_7d": 46352, "trades_30d": 122912, "buys_1d": 7098, "buys_7d": 35519, "buys_30d": 92071, "sells_1d": 2417, "sells_7d": 10833, "sells_30d": 30841, "oi_change_1d": 143271.89373799998, "oi_change_7d": 855007.855013, "oi_change_30d": 2329918.856835, "computed_at": "2026-12-17T16:09:42.951169Z"}}

Checked 2026-12-17: 1 of 1 runs usable · 2.2 s · rolling metrics 0.7 h old · $0.0085 a call.
