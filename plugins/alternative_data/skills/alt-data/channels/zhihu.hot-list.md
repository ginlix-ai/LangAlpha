---
channel: zhihu.hot-list
summary: Zhihu hot list (热榜), 30 trending questions with heat · $0.001
aliases: [zhihu, 知乎, 知乎热榜, 热榜, 热搜, 热点, trending china, hot list, 舆情, china social trends]
fields: [card_id, title, excerpt, heat, created, answer_count, follower_count]
---
Which questions China's Q&A site is debating right now.

- No inputs; one call returns the 30 entries.
- The question id is the number after `Q_` in `card_id`: pass it to zhihu.question or zhihu.question-answers.
- Upstream sometimes answers 400 "Request failed. Please retry" (not charged); retry later before treating the list as empty.
- `heat` is display text (`497 万热度`); `created` is epoch s; `excerpt` is empty on some entries.

Inputs: {}

Sample:
{"card_id": "Q_2116860130474070039", "title": "如何评价综艺《后会友期》第十期？", "excerpt": "", "heat": "157 万热度", "created": 1797478784, "answer_count": 25, "follower_count": 32}

Checked 2026-12-17: 2 of 2 runs usable · 2.8 s · newest question 5 h old · $0.001 a call.
