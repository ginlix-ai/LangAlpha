---
channel: xiaohongshu.notes
summary: Xiaohongshu (RedNote) notes for a keyword, sorted by time or engagement, 20 a call · $0.01
aliases: [xiaohongshu, 小红书, rednote, xhs, 小红书笔记, 笔记, 种草, 消费者情绪, consumer sentiment, 口碑, 舆情, china social sentiment]
inputs:
  keyword: {type: string, required: true}
  sort_type: {type: string, required: true, enum: [time_descending, popularity_descending, comment_descending, collect_descending]}
fields: [id, title, desc, type, timestamp, liked_count, comments_count, collected_count, shared_count, xsec_token]
---
What Chinese consumers post about a product or brand: reviews, purchase stories, complaints.

- Fails often with a 502 (not charged): 4 of 6 probe runs. The default `general` sort failed every time, so it is not offered; `time_descending` worked. `英伟达` failed with every sort: retry once, then try another keyword.
- Newest-first notes are minutes old with likes near 0: they show what people are posting, not what spread. The other sorts were not checked.
- There is no time filter (upstream ignores one); compare each note's `timestamp` yourself.
- `desc` is cut to about 50 to 120 characters. For the full note pass its `id` and `xsec_token` to xiaohongshu.note; for its comments pass `id` to xiaohongshu.comments.
- `type` is normal (images) or video; `timestamp` is epoch s.

Inputs: {"keyword": "小米SU7", "sort_type": "time_descending"}

Sample:
{"id": "6b23c6e9000000000d031950", "title": "小米SU7提车", "desc": "提小米了！#小米SU7  #小米  #汽车", "type": "video", "timestamp": 1797506793, "liked_count": 18, "comments_count": 0, "collected_count": 4, "shared_count": 2, "xsec_token": "YB2G0wgp8xMZdYFwhVvsepqCoxm6ULhshUnvLeBe6yIr8="}

Checked 2026-12-17: 2 of 6 runs usable · 7.0 s · newest note under 20 min old · $0.01 a call, failures free.
