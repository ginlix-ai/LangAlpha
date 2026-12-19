---
channel: weibo.hot-search
summary: Weibo real-time hot search list (热搜), about 50 topics with heat · $0.001
aliases: [weibo, 微博, 热搜, 微博热搜, 热搜榜, hot search, trending china, 热点, 舆情, china social trends]
fields: [rank, realpos, word, num, label_name, flag_desc]
---
What China is talking about right now, and whether a company or theme made the list.

- No inputs. The list changes by the minute; one call is a snapshot.
- A paid placement has `realpos` null; skip it.
- `rank` starts at 0; `realpos` is the 1-based position on the list.
- To read the posts behind a topic, pass its `word` to weibo.search as `q`.
- `num` is the heat. `label_name` is 新, 热 or 爆, empty on most entries; `flag_desc` is a category (综艺, 剧集) on entertainment entries, null on the rest.

Inputs: {}

Sample:
{"rank": 13, "realpos": 14, "word": "Viper EDG", "num": 139784, "label_name": "", "flag_desc": null}

Checked 2026-12-17: 1 of 1 runs usable · 1.9 s · $0.001 a call.
