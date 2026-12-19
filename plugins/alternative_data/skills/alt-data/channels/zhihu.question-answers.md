---
channel: zhihu.question-answers
summary: Answers to a Zhihu question by question id, full text, 5 a page · $0.001
aliases: [zhihu, 知乎, 知乎回答, 回答, 问答, 全部回答, 投资者观点, 舆情, china social sentiment]
inputs:
  question_id: {type: string, required: true}
  order: {type: string, enum: [default, updated]}
  cursor: {type: string}
  offset: {type: integer, minimum: 0}
  session_id: {type: string}
fields: [id, content, excerpt, created_time, updated_time, voteup_count, down_vote_count, comment_count, favlists_count, thanks_count]
---
The range of views on one Zhihu question, with each answer's full text and upvotes.

- `question_id` comes from zhihu.search (`question_id`) or zhihu.hot-list (the number after `Q_` in `card_id`).
- `order` default is Zhihu's ranking, updated newest first.
- `next` is a URL: pass its `cursor`, `offset` and `session_id` back unchanged with the same `order`; never add to `offset` yourself. Per the docs the session expires 15 minutes after the last page.
- An answer's `id` goes to zhihu.comments.
- `content` is the full HTML; `excerpt` is plain text, cut short. `created_time` and `updated_time` are epoch s.

Inputs: {"question_id": "2043119200626030403"}

Sample:
{"id": "2058152176720032229", "content": "<p data-pid=\"BSuiPZye\">抛开行业种类的差异谈</p><p data-pid=\"qouNminF\">薪资/净利润 比重就是在搞笑，按这个算法富士康的比例能到200%以上</p><…", "excerpt": "抛开行业种类的差异谈 薪资/净利润 比重就是在搞笑，按这个算法富士康的比例能到200%以上 岂不是成了天堂企业", "created_time": 1783481717, "updated_time": 1783481717, "voteup_count": 169, "down_vote_count": 1, "comment_count": 12, "favlists_count": 7, "thanks_count": 0}

Checked 2026-12-17: 1 of 1 runs usable · 2.1 s · $0.001 a call.
