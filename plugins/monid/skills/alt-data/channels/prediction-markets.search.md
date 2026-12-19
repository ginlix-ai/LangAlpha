---
channel: prediction-markets.search
summary: Find prediction markets on Polymarket, Kalshi, Limitless, Opinion and Predict.Fun by keyword · $0.0085
aliases: [prediction market, prediction markets search, event odds, election odds, fed odds, implied probability, betting odds, polymarket, kalshi, 预测市场, 事件概率]
inputs:
  q: {type: string, required: true}
  status: {type: string}
  limit: {type: integer, minimum: 1}
fields: [venue, title, status, condition_id, market_id, market_slug, price, volume, end_time]
---
The first call for any event question: which venues have a market on it, and the ids to dig further.

- A query with no match is still charged $0.0085, though the docs say free: use plain topic words (`Fed rate cut`, `NVIDIA`, `bitcoin`).
- Polymarket rows give `condition_id` and `market_slug` (for polymarket.trades and polymarket.candles) and `volume`, with `market_id` and `price` null. Kalshi rows give the Kalshi ticker as `market_id` (for kalshi.trades), `price` and `volume`, with `condition_id` and `market_slug` null. Other venues' ids work with neither.
- `price` is the Yes price, 0 to 1; `end_time` is an ISO time.

Inputs: {"q": "Fed rate cut", "status": "open", "limit": 10}

Sample:
{"venue": "polymarket", "title": "Will 6 Fed rate cuts happen in 2026?", "status": "open", "condition_id": "0x4914bfdd892a48c341b5e0f41ec10475a815f2277273110b16f95e21084bfe75", "market_id": null, "market_slug": "will-6-fed-rate-cuts-happen-in-2026", "price": null, "volume": 3176349.06202, "end_time": "2027-01-01T04:59:00+00:00"}

Checked 2026-12-17: 3 of 4 runs usable · 5.9 s · $0.0085 a call, no match included.
