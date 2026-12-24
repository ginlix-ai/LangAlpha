---
channel: crypto.bridge-ranking
summary: Cross-chain bridge protocols ranked by USD volume over 7d to all time · $0.012
aliases: [bridge volume, bridges, cross-chain, bridge ranking, capital flows, Wormhole, LayerZero, Stargate, 跨链桥, 跨链, 链上数据]
inputs:
  time_range: {type: string, enum: [7d, 30d, 90d, 180d, 1y, all]}
  limit: {type: integer, minimum: 1, maximum: 100}
  offset: {type: integer, minimum: 0}
fields: [project, volume_usd, tx_count]
---
Which bridges carry the most value, as one ranked snapshot per window.

- Coverage is thin: a 30d call returned 4 bridges. Treat it as a partial leaderboard, not the whole market.
- `time_range` defaults to 30d. One snapshot, no time series; page with `offset` + `limit`.
- `volume_usd` and `tx_count` are totals over `time_range`.

Inputs: {"time_range": "30d", "limit": 20}

Sample:
{"project": "usdt0", "volume_usd": 2383659441.926139, "tx_count": 8525}

Checked 2026-12-17: 1 of 1 runs usable · 1.3 s · 4 rows for 30d · $0.012 a call.
