---
channel: kalshi.trades
summary: Recent trades on one Kalshi market by ticker, newest first, size and taker side · $0.0085
aliases: [kalshi trades, prediction market trades, event contract trades, order flow, taker flow, implied probability, 预测市场成交, 事件合约成交]
inputs:
  ticker: {type: string, required: true}
  limit: {type: integer, minimum: 1}
  pagination_key: {type: string}
fields: [trade_id, ticker, count, yes_price, no_price, taker_side, created_time]
---
Who is buying which side of a Kalshi market right now, and how hard.

- `ticker` is a market ticker such as `KXRATECUTCOUNT-26DEC31-T0`, not an event ticker: take it from kalshi.markets `ticker` or a prediction-markets.search row with venue kalshi (`market_id`).
- `yes_price` and `no_price` are rounded to the cent: a market trading under 1 cent shows 0 and 1, and small fills show `count` 0. Read the probability from kalshi.markets.
- Pass a result's `next` as `pagination_key` for older trades.
- `count` is contracts; `created_time` is epoch seconds.

Inputs: {"ticker": "KXALIENS-27", "limit": 20}

Sample:
{"trade_id": "07286c8f-6f79-966a-31ba-5133ce52b5fc", "ticker": "KXALIENS-27", "count": 4, "yes_price": 0, "no_price": 1, "taker_side": "no", "created_time": 1797518951}

Checked 2026-12-17: 2 of 2 runs usable · 3.0 s · newest trade 0.9 to 6.4 h old · $0.0085 a call.
