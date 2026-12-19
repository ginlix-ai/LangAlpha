---
channel: weibo.post
summary: One Weibo post by id with full text and repost, comment and like counts · $0.001
aliases: [weibo, 微博, 微博详情, 微博正文, 转发, 点赞, 评论数, weibo engagement, 舆情, china social sentiment]
inputs:
  id: {type: string, required: true}
fields: [idstr, mblogid, created_at, text_raw, reposts_count, comments_count, attitudes_count, pic_num]
---
How far one Weibo post spread: its full text and engagement counts.

- `id` is a post's `weibo_id` from weibo.search.
- weibo.search returns no counts, so this is where reposts, comments and likes come from: `reposts_count`, `comments_count`, `attitudes_count` (likes).
- `idstr` is the post id; `created_at` is Beijing time text (`Thu Dec 17 16:19:48 +0800 2026`); `pic_num` counts attached images.

Inputs: {"id": "5377148586298464"}

Sample:
{"idstr": "5377148586298464", "mblogid": "RwmZcqqw8", "created_at": "Thu Dec 17 16:19:48 +0800 2026", "text_raw": "目前纽北电车圈速TOP4\n\n腾势Z\n保时捷Taycan Turbo GT\n仰望U9 Xtreme\n小米SU7 Ultra ​ ​​​", "reposts_count": 0, "comments_count": 27, "attitudes_count": 71, "pic_num": 4}

Checked 2026-12-17: 1 of 1 runs usable · 1.9 s · $0.001 a call.
