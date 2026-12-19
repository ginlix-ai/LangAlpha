---
channel: xiaohongshu.comments
summary: Comments on a Xiaohongshu (RedNote) note by note id, newest or most liked first · $0.01
aliases: [xiaohongshu, 小红书, rednote, xhs, 小红书评论, 评论, 种草, 消费者情绪, consumer sentiment, 口碑]
inputs:
  note_id: {type: string, required: true}
  sort_strategy: {type: string, enum: [latest_v2, like_count]}
  cursor: {type: string}
  index: {type: integer, minimum: 0}
fields: [id, content, like_count, time, sub_comment_count]
---
How readers respond to one Xiaohongshu note.

- `note_id` is a note's `id` from xiaohongshu.notes. Every call is charged, even on a note with 0 comments or a wrong id: call only notes whose `comments_count` is above 0.
- `sort_strategy` latest_v2 (the default) is newest first.
- `next` is a JSON string (`contextId`, `cursor`, `index`). Pass it whole as `cursor`; a second page came back with different comments and `next` advanced.
- `time` is epoch s. `sub_comment_count` counts a comment's replies, which are not returned. `total` is the note's comment count, replies included.

Inputs: {"note_id": "6b0589ad000000002a01bdd3"}

Sample:
{"id": "6b1b5dc8000000002d002946", "content": "很厉害啦", "like_count": 1, "time": 1796955593, "sub_comment_count": 0}

Checked 2026-12-17: 1 of 1 runs usable · 5.9 s · newest comment 0.6 h old · $0.01 a call.
