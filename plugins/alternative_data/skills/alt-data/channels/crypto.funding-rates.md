---
channel: crypto.funding-rates
summary: Funding rate history for one perpetual pair on one exchange, per settlement · $0.006
aliases: [funding rate, funding history, perps, perpetual, carry, basis, annualized funding, Binance, OKX, Bybit, Hyperliquid, 资金费率, 资金费率历史]
inputs:
  pair: {type: string, required: true}
  exchange: {type: string, enum: [binance, okx, bybit, bitget, gate, htx, mexc, bitfinex, bitmex, hyperliquid]}
  limit: {type: integer, minimum: 1, maximum: 500}
  from: {type: string}
fields: [exchange, pair, timestamp, funding_rate, funding_rate_1h, funding_rate_8h, funding_rate_annualized, funding_interval_hours]
---
How funding on a perp has trended: persistent positive funding means paid-up longs, negative means crowded shorts.

- `pair` is base/quote with a slash (`BTC/USDT`); for hyperliquid use a USDC pair (`BTC/USDC`). `exchange` is lowercase, default binance.
- Without `from`, returns the latest `limit` settlements (default 100), oldest first; 20 on an 8h venue is about a week.
- `from` takes Unix seconds or `YYYY-MM-DD` and starts the window: rows run oldest first from it.
- Longer history: set `from` earlier than the first `timestamp` you have, by about `limit` settlements. Passing the last `timestamp` moves forward to newer rows. Some venues ignore `from`.
- The current rate and next settlement: crypto.perp.
- `timestamp` is epoch seconds (the settlement). Rates are fractions: `funding_rate` per settlement, `funding_rate_1h` and `funding_rate_8h` rescaled to those periods, `funding_rate_annualized` per year.

Inputs: {"pair": "BTC/USDT", "exchange": "binance", "limit": 20}

Sample:
{"exchange": "binance", "pair": "BTC/USDT", "timestamp": 1797148800, "funding_rate": -2.2e-06, "funding_rate_1h": -2.75e-07, "funding_rate_8h": -2.2e-06, "funding_rate_annualized": -0.002409, "funding_interval_hours": 8}

Checked 2026-12-17: 2 of 2 runs usable · 2.3 s · newest settlement 4.2 h old · $0.006 a call.
