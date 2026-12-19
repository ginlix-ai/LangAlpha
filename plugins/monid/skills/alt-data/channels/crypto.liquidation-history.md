---
channel: crypto.liquidation-history
summary: Long and short liquidation volume over time for one token on one exchange, 1m to 1w bars · $0.012
aliases: [liquidation history, liquidation chart, liquidations, long liquidations, short liquidations, squeeze, Binance, Bybit, Hyperliquid, 爆仓, 爆仓历史, 强平]
inputs:
  symbol: {type: string, required: true}
  exchange: {type: string, enum: [Binance, OKX, Bybit, Bitget, Hyperliquid, Gate, HTX, Bitmex, Bitfinex, CoinEx, Aster, Lighter]}
  interval: {type: string, enum: [1m, 3m, 5m, 15m, 30m, 1h, 4h, 6h, 8h, 12h, 1d, 1w]}
  limit: {type: integer, minimum: 1, maximum: 4500}
  from: {type: string}
  to: {type: string}
fields: [timestamp, long_liquidation_usd, short_liquidation_usd, contributing_exchanges]
---
A liquidation series to line up with price: when longs or shorts were flushed, and how hard.

- `symbol` is the base asset (`ETH`). One exchange per call, default Binance, capitalised as listed; add venues one call each.
- Without `from`/`to`, returns the latest `limit` bars (default 500), oldest first. `from`/`to` take Unix seconds or `YYYY-MM-DD`.
- For all venues summed over the last day use crypto.liquidations-by-exchange.
- `timestamp` is epoch seconds (bar start); `contributing_exchanges` lists the venue names counted in the bar.

Inputs: {"symbol": "ETH", "exchange": "Binance", "interval": "1h", "limit": 24}

Sample:
{"timestamp": 1797451200, "long_liquidation_usd": 4909.4, "short_liquidation_usd": 156913.8, "contributing_exchanges": ["Binance"]}

Checked 2026-12-17: 1 of 1 runs usable · 1.1 s · newest bar 1.2 h old · $0.012 a call.
