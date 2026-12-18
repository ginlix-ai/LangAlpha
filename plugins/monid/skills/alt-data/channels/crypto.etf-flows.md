---
channel: crypto.etf-flows
summary: Daily spot crypto ETF net flows with per-ticker breakdown (IBIT, FBTC, ETHA) for BTC, ETH, SOL · $0.012
aliases: [spot ETF flows, ETF flows, bitcoin ETF, ether ETF, IBIT, FBTC, GBTC, ETHA, institutional flows, inflows, outflows, ETF资金流, 比特币ETF, 加密货币]
inputs:
  symbol: {type: string, required: true, enum: [BTC, ETH, XRP, SOL, HYPE]}
  from: {type: string}
  to: {type: string}
fields: [timestamp, symbol, flow_usd, price_usd, settled, etfs, project_id]
---
Institutional demand through US spot ETFs: daily net creations and redemptions, by fund.

- Without `from`, the whole history comes back (753 days for BTC); set `from` (Unix seconds or `YYYY-MM-DD`) for a recent window.
- Newest day first. Data is daily and lands about a day late: the newest row can have `settled` false and zero flows, which are not yet reported, not a flat day.
- `timestamp` is epoch seconds (the day). `etfs` is a list of `{ticker, flow_usd}`, every fund that day, zeros included; `flow_usd` is the day's net total in USD. `project_id` is the token's id for crypto.token-unlocks.

Inputs: {"symbol": "BTC", "from": "2026-11-17"}

Sample:
{"timestamp": 1797379200, "symbol": "BTC", "flow_usd": -281600000, "price_usd": 44281.3, "settled": true, "etfs": [{"ticker": "IBIT", "flow_usd": -120800000}, {"ticker": "FBTC", "flow_usd": -137900000}], "project_id": "25c6612a-395c-4974-94eb-3b5f9f4b2ed7"}

Checked 2026-12-17: 2 of 2 runs usable · 2.2 s · newest day 28 h old · $0.012 a call.
