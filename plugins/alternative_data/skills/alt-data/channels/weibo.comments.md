---
channel: weibo.comments
summary: Top-level comments on a Weibo post by id, about 20 a page · $0.001
aliases: [weibo, 微博, 微博评论, 评论, 网友评论, comments, 散户情绪, 舆情, china social sentiment]
inputs:
  id: {type: string, required: true}
  max_id: {type: string}
fields: [id, created_at, text_raw, like_counts, floor_number, reply_count]
---
How people react to one Weibo post.

- `id` is a post's `weibo_id` from weibo.search; check its `comments_count` with weibo.post first.
- `next` comes back as a number: pass it as `max_id`, as a string, for the next page. It is 0 after the last page.
- `created_at` is Beijing time text (`Thu Dec 17 17:02:18 +0800 2026`). `reply_count` counts a comment's replies, which are not returned. `total` is the post's comment count, replies included.

Inputs: {"id": "5377148586298464"}

Sample:
{"id": 5377173880833859, "created_at": "Thu Dec 17 18:00:19 +0800 2026", "text_raw": "莲花Su7Ultra", "like_counts": 1, "floor_number": 9, "reply_count": 0}

Checked 2026-12-17: 1 of 1 runs usable · 2.2 s · newest comment 0.8 h old · $0.001 a call.
