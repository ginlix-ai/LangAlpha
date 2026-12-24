---
channel: crypto.liquidations-by-exchange
summary: Long and short liquidation totals by exchange for one token over 1h to 24h · $0.012
aliases: [liquidations, liquidation totals, long liquidations, short liquidations, rekt, Binance, Bybit, OKX, Hyperliquid, CoinGlass, 爆仓, 爆仓统计, 强平]
inputs:
  symbol: {type: string}
  time_range: {type: string, enum: [1h, 4h, 12h, 24h]}
fields: [exchange, liquidation_usd, long_liquidation_usd, short_liquidation_usd]
---
Which side got flushed and where, as one snapshot, to read positioning after a sharp move.

- `symbol` is the base asset (`BTC`, `ETH`); `time_range` defaults to 24h. One snapshot, no time series and no paging.
- The first row, `exchange: "All"`, is the total across venues; the rest are ranked by `liquidation_usd`.
- Over time use crypto.liquidation-history; single orders, crypto.liquidation-orders.

Inputs: {"symbol": "BTC", "time_range": "24h"}

Sample:
{"exchange": "Bitfinex", "liquidation_usd": 68691.89074437, "long_liquidation_usd": 0, "short_liquidation_usd": 68691.89074437}

Checked 2026-12-17: 2 of 2 runs usable · 1.8 s · 11 rows a call · $0.012 a call.
