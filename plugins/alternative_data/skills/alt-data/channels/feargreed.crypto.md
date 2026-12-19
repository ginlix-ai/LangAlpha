---
channel: feargreed.crypto
summary: Crypto (Bitcoin) Fear & Greed Index, daily 0 to 100 with label and BTC price, since 2018 · $0.012
aliases: [fear and greed, fear & greed, crypto fear and greed, bitcoin sentiment, alternative.me, market sentiment, extreme fear, 恐惧贪婪指数, 加密货币恐惧贪婪, 市场情绪]
inputs:
  from: {type: string}
  to: {type: string}
fields: [value, classification, price, timestamp]
---
Crypto crowd sentiment as one daily number, to set a move against fear or euphoria.

- This is the Bitcoin index (alternative.me), not CNN's stock-market index; for stocks use feargreed.stocks.
- Without `from`, every day since 2018 comes back (3,219 rows); set `from` (Unix seconds or `YYYY-MM-DD`).
- One point a day, newest first.
- `value` runs 0 to 100; `price` is BTC in USD; `timestamp` is epoch seconds.

Inputs: {"from": "2026-11-17"}

Sample:
{"value": 4, "classification": "Extreme Fear", "price": 45630, "timestamp": 1797294001}

Checked 2026-12-17: 4 of 4 runs usable · 2.2 s · newest point 3.9 h old · $0.012 a call.
