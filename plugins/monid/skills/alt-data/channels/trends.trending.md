---
channel: trends.trending
summary: Searches trending on Google right now in one country, with traffic and linked news · $0.00015
aliases: [google trends, trending searches, trending now, hot searches, search spikes, what people are searching, 谷歌趋势, 热搜, 搜索热点]
inputs:
  geo: {type: string}
  limit: {type: integer, minimum: 1, maximum: 100}
fields: [query, traffic, started_at, articles]
---
What the public is searching for at this moment, to spot a spike in a name, product or event.

- A snapshot of now, not a time series: for a term's history use trends.interest.
- `geo` is an uppercase two-letter code (`US`, `GB`). Both runs returned 10 items with `limit` 20.
- `traffic` is a bucket as text (`2000+`). Both runs were mostly sports and celebrities.
- `started_at` is an RFC 2822 date with the local offset. `articles` is a list of `{title, link, source}` news stories on the search (`published_at` and `source_url` came back null).

Inputs: {"geo": "US", "limit": 20}

Sample:
{"query": "buffalo bills dell pettus signing", "traffic": "200+", "started_at": "Thu, 17 Dec 2026 09:00:00 -0800", "articles": [{"title": "Bills signing Patriots safety who burned them on a fake punt", "link": "https://www.syracuse.com/buffalo-bills/2026/12/bills-signing-ex-patriots-s-dell-pettus.html", "published_at": null, "source": "Syracuse.com", "source_url": null}, {"title": "Minor NFL Transactions: 12/15/26", "link": "https://www.profootballrumors.com/2026/12/minor-nfl-transactions-12-15-26", "published_at": null, "source": "NFL Rumors - ProFootballRumors.com", "source_url": null}]}

Checked 2026-12-17: 2 of 2 runs usable · 5.6 s · newest trend under 1 h old · $0.00015 a call.
