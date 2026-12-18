---
channel: crypto.defi-metrics
summary: Daily history of one DeFi protocol's TVL, fees, revenue, volume or users, by name or id · $0.012
aliases: [TVL, total value locked, protocol fees, protocol revenue, DeFi, Aave, Uniswap, Lido, Maker, users, DeFi指标, 锁仓量, 协议收入]
inputs:
  q: {type: string}
  id: {type: string}
  metric: {type: string, enum: [tvl, fees, revenue, volume, users]}
  chain: {type: string, enum: [ethereum, polygon, bsc, arbitrum, optimism, base, avalanche, fantom, solana]}
  from: {type: string}
  to: {type: string}
  limit: {type: integer, minimum: 1, maximum: 100}
  offset: {type: integer, minimum: 0}
fields: [timestamp, value, project_id, project_name, symbol]
---
A protocol's fundamentals over time: TVL trend, fee and revenue run rate, user growth.

- `q` is a fuzzy name match: check `project_name` on the records. Prefer `id` from crypto.defi-ranking.
- Covers DeFi protocols (aave, uniswap, lido) and some stablecoin issuers (Tether); `metric` defaults to tvl.
- Newest day first, at most 100 points a call: page with `offset` + `limit`, or bound with `from`/`to` (Unix seconds or `YYYY-MM-DD`).
- `timestamp` is epoch seconds (one point a day); `value` is USD, or a count for `users`. `project_id`, `project_name` and `symbol` name the protocol matched, the same on every record; `symbol` is null for a protocol without a token. `total` is the number of points available to page through.

Inputs: {"id": "eb3a077e-c7a8-4738-b273-377b33052dfa", "metric": "tvl", "from": "2026-11-17", "limit": 20}

Sample:
{"timestamp": 1797120000, "value": 174359232073.4006, "project_id": "eb3a077e-c7a8-4738-b273-377b33052dfa", "project_name": "Tether", "symbol": "USDT"}

Checked 2026-12-17: 1 of 1 runs usable · 2.2 s · newest point 52 h old · $0.012 a call.
