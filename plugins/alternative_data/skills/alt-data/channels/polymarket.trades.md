---
channel: polymarket.trades
summary: Recent trades on one Polymarket market by condition_id, side, outcome, price and USD size · $0.0085
aliases: [polymarket trades, prediction market trades, order flow, whale trades, smart money, implied probability, 预测市场成交, 大单]
inputs:
  condition_id: {type: string, required: true}
  limit: {type: integer, minimum: 1}
  pagination_key: {type: string}
fields: [timestamp, side, outcome_label, is_yes_side, price, shares_normalized, amount_usd, fee_usd, title, market_slug, condition_id, token_id, tx_hash]
---
Live order flow on a Polymarket market: which outcome is being bought, at what price, in what size.

- `condition_id` comes from polymarket.markets or a prediction-markets.search row with venue polymarket. A condition id from another venue (limitless, predict) is not a Polymarket market.
- One fill can show as two rows, one per side (same `tx_hash` and `amount_usd`, BUY and SELL): count it once when summing volume.
- Pass a result's `next` as `pagination_key` for older trades.
- `timestamp` is epoch seconds. `shares_normalized` is the number of shares; `price` is per share (0 to 1).

Inputs: {"condition_id": "0x0b4cc3b739e1dfe5d73274740e7308b6fb389c5af040c3a174923d928d134bee", "limit": 20}

Sample:
{"timestamp": 1797524050, "side": "BUY", "outcome_label": "No", "is_yes_side": false, "price": 0.997, "shares_normalized": 10, "amount_usd": 9.97, "fee_usd": 0, "title": "Will Jesus Christ return before 2027?", "market_slug": "will-jesus-christ-return-before-2027", "condition_id": "0x0b4cc3b739e1dfe5d73274740e7308b6fb389c5af040c3a174923d928d134bee", "token_id": "51797157743046504218541616681751597845468055908324407922581755135522797852101", "tx_hash": "0x6bedf3beb6ac6c81ff5a598e8f06d8fff351ed8a30499f005fbb9fab1f5cb71b"}

Checked 2026-12-17: 2 of 2 runs usable · 3.5 s · newest trade 0.5 h old · $0.0085 a call.
