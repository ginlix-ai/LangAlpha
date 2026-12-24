---
channel: crypto.futures
summary: "Futures snapshot of about 100 tokens at once, each blended across exchanges (no per-venue split): open interest, funding, long/short, volume · $0.012"
aliases: [futures, perps, open interest, OI, funding rate, long/short ratio, derivatives screener, crowded trades, 合约, 持仓量, 资金费率, 多空比]
inputs:
  sort_by: {type: string, enum: [open_interest, funding_rate, volume_24h, long_short_ratio]}
  order: {type: string, enum: [asc, desc]}
fields: [symbol, open_interest, funding_rate, long_short_ratio, volume_24h, volume_change_24h, updated_at, project_id]
---
A cross-market derivatives screen: which tokens carry the most leverage, the richest or most negative funding, the most lopsided positioning.

- No symbol filter and no paging: one call returns the whole list (about 100 rows); pick a token out locally.
- Aggregated across exchanges. `funding_rate` is a fraction per funding period, not a percent.
- The list includes tokenised stocks and commodities (NVDA, XAU, SOXL) next to crypto.
- One pair on one venue: crypto.perp; a funding series: crypto.funding-rates.
- `open_interest`, `volume_24h` and `volume_change_24h` are USD; `updated_at` is epoch seconds. `project_id` (the token's id for crypto.token-unlocks) was set on 21 of 100 rows, the major coins, and is null on the rest.

Inputs: {"sort_by": "open_interest", "order": "desc"}

Sample:
{"symbol": "BTC", "open_interest": 36732948970.1899, "funding_rate": 5.143e-05, "long_short_ratio": 1.0371, "volume_24h": 68322154303.039604, "volume_change_24h": 4169130006.1128993, "updated_at": 1797528609, "project_id": "25c6612a-395c-4974-94eb-3b5f9f4b2ed7"}

Checked 2026-12-17: 2 of 2 runs usable · 1.7 s · updated 0.3 h before the call · $0.012 a call.
