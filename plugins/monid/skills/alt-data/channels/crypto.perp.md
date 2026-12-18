---
channel: crypto.perp
summary: Live perp snapshot for one pair on one exchange (one call per venue to compare venues), with funding, next settlement, OI, mark price · $0.006
aliases: [perp, perpetual, perps, funding rate, open interest, OI, mark price, basis, Binance, OKX, Bybit, Hyperliquid, 永续合约, 资金费率, 持仓量]
inputs:
  pair: {type: string, required: true}
  exchange: {type: string, enum: [binance, okx, bybit, bitget, htx, bitfinex, bitmex, hyperliquid]}
fields: [exchange, pair, funding_rate, funding_rate_1h, funding_rate_8h, funding_rate_annualized, funding_interval_hours, next_funding, mark_price, index_price, open_interest_amount, open_interest_usd, timestamp]
---
The current funding and open interest of one perp, the cheapest check on leverage in a name.

- `pair` is base/quote with a slash (`BTC/USDT`); the settle suffix is added for you. Hyperliquid is USDC-settled: `BTC/USDC`.
- `exchange` is lowercase, default binance. The result is one record.
- Funding rates are fractions (`funding_rate_annualized` 0.076 is 7.6%). OKX returned null `mark_price` and `index_price`.
- History: crypto.funding-rates; every token at once: crypto.futures.
- `next_funding` is the next settlement as an ISO time. `open_interest_amount` is in the base asset, `open_interest_usd` in USD, both read at `timestamp` (epoch seconds).

Inputs: {"pair": "BTC/USDT", "exchange": "binance"}

Sample:
{"exchange": "binance", "pair": "BTC/USDT", "funding_rate": 5.049e-05, "funding_rate_1h": 6.31125e-06, "funding_rate_8h": 5.049e-05, "funding_rate_annualized": 0.055286550000000004, "funding_interval_hours": 8, "next_funding": "2026-12-18T00:00:00.000Z", "mark_price": 46258.51578261, "index_price": 46272.51695652, "open_interest_amount": 114016.055, "open_interest_usd": 5274213479.688429, "timestamp": 1797528653}

Checked 2026-12-17: 3 of 3 runs usable · 1.9 s · open interest 0.2 h old · $0.006 a call.
