---
channel: zhihu.question
summary: One Zhihu question by id with its detail, answer, view and follower counts, topics · $0.001
aliases: [zhihu, 知乎, 知乎问题, 问题, 问答, 浏览量, 关注, topic, 舆情, china social sentiment]
inputs:
  question_id: {type: string, required: true}
fields: [id, title, detail, excerpt, created, updated_time, answer_count, visit_count, comment_count, follower_count, topics]
---
How much attention a Zhihu question draws: views, followers and answers, with its topics.

- `question_id` comes from zhihu.search (`question_id`) or zhihu.hot-list (the number after `Q_` in `card_id`).
- For the answers themselves use zhihu.question-answers.
- `detail` is HTML; `excerpt` is its plain text, cut short. `created` and `updated_time` are epoch s. `topics` is a list of topics with a `name`, empty on some questions.

Inputs: {"question_id": "2043119200626030403"}

Sample:
{"id": "2043119200626030403", "title": "为何宁德时代员工薪资占比长期高于SK海力士，但网络舆论却长期一边倒的指责宁德时代？是否有失偏颇？", "detail": "<p>财报我找到了一些，并且可以迭代一下算法，算劳动分配率，计算公式就是员工薪酬除以企业增加值（大企业用相加法），这个足够权威，结论仍然是宁德时代的分配率高，大家可以自己算一下，实践是检验真理的唯一…", "excerpt": "财报我找到了一些，并且可以迭代一下算法，算劳动分配率，计算公式就是员工薪酬除以企业增加值（大企业用相加法），这个足够权威，结论仍然是宁德时代的分配率高，大家可以自己算一下，实践是检验真理的唯一标准嘛…", "created": 1779897576, "updated_time": 1783639098, "answer_count": 74, "visit_count": 477314, "comment_count": 9, "follower_count": 142, "topics": []}

Checked 2026-12-17: 1 of 1 runs usable · 2.6 s · $0.001 a call.
