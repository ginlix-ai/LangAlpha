---
channel: crypto.defi-ranking
summary: DeFi protocol leaderboard ranked by TVL, fees, revenue, volume or users · $0.012
aliases: [DeFi ranking, TVL ranking, top protocols, protocol revenue, protocol fees, DeFi leaderboard, Aave, Uniswap, Lido, DeFiLlama-style, DeFi排行, 锁仓量排行]
inputs:
  metric: {type: string, required: true, enum: [tvl, revenue, fees, volume, users]}
  limit: {type: integer, minimum: 1, maximum: 100}
  offset: {type: integer, minimum: 0}
fields: [id, slug, name, symbol, tvl, fees, revenue, volume, users]
---
Where DeFi value and earnings concentrate right now, and a protocol's rank among its peers.

- A current snapshot, no history. Page with `offset` + `limit`.
- `id` is the protocol's id for crypto.defi-metrics; use it instead of a fuzzy name there. It was null on 1 of 20 rows.
- Issuers such as Tether rank as protocols; `symbol` is null for those without a token.
- `tvl`, `fees`, `revenue` and `volume` are USD, `users` a count; each is null where the protocol does not report it (`volume` was set on 3 of 20 rows ranked by tvl).

Inputs: {"metric": "tvl", "limit": 20}

Sample:
{"id": "eb3a077e-c7a8-4738-b273-377b33052dfa", "slug": "tether", "name": "Tether", "symbol": null, "tvl": 174214270629.34103, "fees": 17392516.344111234, "revenue": 17392516.344111234, "volume": null, "users": null}

Checked 2026-12-17: 1 of 1 runs usable · 1.5 s · $0.012 a call.
