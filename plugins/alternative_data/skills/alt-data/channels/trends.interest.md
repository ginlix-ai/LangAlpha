---
channel: trends.interest
summary: Google Trends search interest over time for 1 to 5 terms, by country, resolution set by the time window · $0.0088
aliases: [google trends, search interest, search volume, interest over time, consumer demand, brand interest, search popularity, 谷歌趋势, 搜索热度, 搜索指数]
inputs:
  keywords: {type: array, required: true}
  time_window: {type: string, enum: [day, week, month, quarter, year, five_years]}
  country: {type: string}
  search_type: {type: string, enum: [web, news, youtube, images, shopping]}
fields: [time, date_from, date_to, values, partial]
---
Whether attention to a product, brand or theme is rising, and against which rivals.

- Values are relative, 0 to 100 against the highest point across all terms in the call, not search counts: compare terms only within one call.
- `country` is a two-letter code such as `us`; leave it out for worldwide. `time_window` defaults to year; `month` and `quarter` give daily points.
- The last point is today and `partial`; drop it before reading a trend.
- 1 of 4 runs failed busy (not charged): retry once.
- `values` maps each keyword to its 0 to 100 value for the point.

Inputs: {"keywords": ["NVIDIA", "AMD"], "time_window": "quarter", "country": "us"}

Sample:
{"time": "2026-09-18T00:00:00Z", "date_from": "2026-09-18", "date_to": "2026-09-18", "values": {"NVIDIA": 4, "AMD": 5}, "partial": false}

Checked 2026-12-17: 3 of 4 runs usable · 4.9 s · today included, partial · $0.0088 a call.
