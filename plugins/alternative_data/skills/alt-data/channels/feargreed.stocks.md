---
channel: feargreed.stocks
summary: CNN stock-market Fear & Greed now, with its seven components and 7d/30d change · $0.05
aliases: [CNN fear and greed, fear & greed, stock market sentiment, put/call, junk bond demand, safe haven demand, market momentum, 恐惧贪婪指数, 美股情绪, 市场情绪]
fields: [score, label, timestamp, previousClose, trend7d, trend30d, components, vix]
---
US equity sentiment: CNN's Fear & Greed score and what drives it.

- The only source of CNN's index here, from an unknown vendor at $0.05 a call: call it once per question.
- The current reading only, with 7d and 30d change and the previous close. No history.
- For crypto sentiment use feargreed.crypto.
- `score`, `previousClose` and each component's `score` run 0 to 100; `timestamp` is ISO 8601 UTC. `trend7d` and `trend30d` are `{from, to, change}`. `components` maps market_momentum_sp500, stock_price_strength, stock_price_breadth, put_call_options, market_volatility_vix, junk_bond_demand and safe_haven_demand to `{score, rating}`. `vix` came back `{available: false, reason}` (rate limited) on every run.

Inputs: {}

Sample:
{"score": 31.43, "label": "fear", "timestamp": "2026-12-17T17:28:37+00:00", "previousClose": 22.57, "trend7d": {"from": 24.49, "to": 31.43, "change": 6.94}, "trend30d": {"from": 25.95, "to": 31.43, "change": 5.48}, "components": {"market_momentum_sp500": {"score": 8, "rating": "extreme fear"}, "stock_price_strength": {"score": 36.4, "rating": "fear"}, "stock_price_breadth": {"score": 38.4, "rating": "fear"}, "put_call_options": {"score": 22.6, "rating": "extreme fear"}, "market_volatility_vix": {"score": 50, "rating": "neutral"}, "junk_bond_demand": {"score": 14.4, "rating": "extreme fear"}, "safe_haven_demand": {"score": 50.2, "rating": "neutral"}}, "vix": {"available": false, "reason": "upstream_rate_limited"}}

Checked 2026-12-17: 3 of 3 runs usable · 3.3 s · newest reading 4.3 h old · $0.05 a call.
