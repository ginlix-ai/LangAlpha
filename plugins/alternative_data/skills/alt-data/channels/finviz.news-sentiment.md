---
channel: finviz.news-sentiment
summary: About 100 recent headlines for a ticker from Finviz, with source, link and a keyword sentiment label · $0.01
aliases: [finviz, news sentiment, headlines, stock news, news flow, headline sentiment, bullish bearish news, 新闻情绪, 个股新闻, 新闻标题]
inputs:
  ticker: {type: string, required: true}
fields: [ticker, date, time, headline, url, source, sentiment]
---
The news flow on one US stock in one call: the latest ~100 headlines, hours deep for a busy ticker, weeks for a quiet one.

- `sentiment` is a keyword label (Positive, Negative, Neutral) with no score and often wrong: judge tone from the headlines yourself.
- Skip the few rows with `headline` "N/A" (source "Loading…") that every run carries.
- The quote page mixes in market-wide and other companies' stories: filter for the company before counting.
- An unknown ticker fails with nothing charged.
- `date` is "Today" or like `Dec-10-26`, `time` like `01:57PM`. `url` is absolute or a finviz.com path.

Inputs: {"ticker": "NVDA"}

Sample:
{"ticker": "NVDA", "date": "Today", "time": "12:00PM", "headline": "Lutnick says Megaspeed smuggled 'some' Nvidia chips to China", "url": "https://www.youtube.com/shorts/-v1JK7Q6sZY", "source": "(CNBC TV)", "sentiment": "Neutral"}

Checked 2026-12-17: 3 of 4 runs usable · 6.1 s · newest headline 4 h old · $0.01 a call.
