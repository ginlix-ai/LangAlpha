---
channel: x.trends
summary: Current X (Twitter) trends for a country, city or worldwide, in rank order · $0.00012
aliases: [twitter trends, x trends, trending topics, hashtags, what is trending, 推特热搜, 热门话题, 趋势]
inputs:
  location: {type: string}
  limit: {type: integer, minimum: 1, maximum: 50}
fields: [rank, name, query, isHashtag, promoted, url]
---
Whether a company, product or event has broken into mass attention on X right now.

- `location` is a country name, city name or ISO country code (`US`); omit it for worldwide.
- Mostly non-finance topics. Pass a trend's `query` to x.search to read the posts behind it.
- Distinct ranks can carry the same `name`; skip the `promoted` ones.

Inputs: {"location": "US", "limit": 20}

Sample:
{"rank": 6, "name": "Massie", "query": "Massie", "isHashtag": false, "promoted": false, "url": "http://twitter.com/search?q=Massie"}

Checked 2026-12-17: 2 of 2 runs usable · 5.5 s · snapshot under 20 min old · $0.00012 a call.
