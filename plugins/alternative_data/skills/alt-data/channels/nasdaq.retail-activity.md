---
channel: nasdaq.retail-activity
summary: Nasdaq retail flow tracker, the top 5 stocks by share of retail equity flow, daily, no input · $0.01
aliases: [nasdaq rtat, retail flow, retail buying, retail trading activity, robinhood crowd, retail sentiment, meme stocks, 散户资金流, 散户情绪]
fields: [symbol, name, activity, sentiment, deltaIndicator, url, date]
---
Which stocks retail investors are piling into or selling, as Nasdaq measures it.

- Top 5 only, one row each, one snapshot a day as of the prior session (`date`): no lookup by ticker, no history. Call it once a day at most.
- `activity` is the change in retail activity as text (`+4.82%`); `sentiment` is net buy or sell with a strength (`BUY +3`, `SELL -5`).
- `date` is the snapshot as text (`Data as of Dec 16, 2026`), the same on every row; `url` is a nasdaq.com path; `deltaIndicator` is up or down.

Inputs: {}

Sample:
{"symbol": "NVDA", "name": "NVIDIA Corporation Common Stock", "activity": "+4.82%", "sentiment": "BUY +3", "deltaIndicator": "up", "url": "/market-activity/stocks/nvda", "date": "Data as of Dec 16, 2026"}

Checked 2026-12-17: 3 of 3 runs usable · 4.2 s · data as of the prior session · $0.01 a call.
