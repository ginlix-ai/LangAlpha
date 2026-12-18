---
channel: zhihu.comments
summary: Comments on a Zhihu answer by answer id, hottest or newest first, 10 a page · $0.001
aliases: [zhihu, 知乎, 知乎评论, 评论, 热评, 问答, comments, 舆情, 散户情绪, china social sentiment]
inputs:
  answer_id: {type: string, required: true}
  order_by: {type: string, enum: [score, ts]}
  offset: {type: string}
fields: [id, content, like_count, dislike_count, created_time, hot, child_comment_count]
---
How readers push back on or agree with one Zhihu answer.

- `answer_id` is an answer's `id` from zhihu.search or zhihu.question-answers.
- `order_by` score (the default) is hottest first, ts newest first.
- `next` is a URL: pass its `offset` value (like `416734639_11637942317_0`) back unchanged as `offset`.
- `created_time` is epoch s; `hot` marks a hot comment. `child_comment_count` counts a comment's replies, which are not returned. `total` is the answer's comment count.

Inputs: {"answer_id": "2058157213697552624"}

Sample:
{"id": "11528671952", "content": "<p>“人均”</p>", "like_count": 19, "dislike_count": 1, "created_time": 1783851328, "hot": false, "child_comment_count": 0}

Checked 2026-12-17: 1 of 1 runs usable · 4.3 s · newest comment 1.6 h old · $0.001 a call.
