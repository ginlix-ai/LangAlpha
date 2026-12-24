---
channel: crypto.long-short-ratio
summary: Long/short ratio history for one perpetual pair on one exchange, 1h to 1d bars · $0.006
aliases: [long/short ratio, long short ratio, positioning, perps, perpetual, crowded trade, Binance, OKX, Bybit, Bitget, 多空比, 多空持仓比]
inputs:
  pair: {type: string, required: true}
  exchange: {type: string, enum: [binance, okx, bybit, bitget]}
  interval: {type: string, enum: [1h, 4h, 1d]}
  limit: {type: integer, minimum: 1, maximum: 500}
  from: {type: string}
fields: [exchange, pair, long_short_ratio, timestamp]
---
How crowded one side of a perp is on one venue, and how that changed.

- `pair` is base/quote with a slash: `BTC/USDT`. `exchange` is lowercase and defaults to binance.
- Without `from`, returns the latest `limit` bars, oldest first. `from` takes Unix seconds or `YYYY-MM-DD` and starts the window. Binance keeps only about 30 days.
- Longer history: set `from` earlier than the first `timestamp` you have, by about `limit` bars. Passing the last `timestamp` moves forward to newer bars. Some exchanges ignore `from` and return recent data only.
- A cross-exchange ratio for every token at once is in crypto.futures.
- `timestamp` is epoch seconds (bar start).

Inputs: {"pair": "BTC/USDT", "exchange": "binance", "interval": "4h", "limit": 20}

Sample:
{"exchange": "binance", "pair": "BTC/USDT", "long_short_ratio": 2.499, "timestamp": 1797336000}

Checked 2026-12-17: 1 of 1 runs usable · 1.3 s · newest bar 1.2 h old · $0.006 a call.
