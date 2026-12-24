---
channel: zhihu.answer
summary: One Zhihu answer by id with full text, upvotes, comments and its question · $0.001
aliases: [zhihu, 知乎, 知乎回答, 回答, 问答, 赞同, 投资者观点, 舆情, china social sentiment]
inputs:
  answer_id: {type: string, required: true}
fields: [id, content, excerpt, created_time, updated_time, voteup_count, comment_count, favlists_count, thanks_count, question_id, question_title]
---
The full text and reception of one Zhihu answer.

- `answer_id` is an answer's `id` from zhihu.search or zhihu.question-answers, or the number after `/answer/` in a Zhihu link.
- zhihu.question-answers already returns full `content` for each answer; call this only for a single answer.
- `content` is HTML; `excerpt` is plain text, cut short. `created_time` and `updated_time` are epoch s.

Inputs: {"answer_id": "2058157213697552624"}

Sample:
{"id": "2058157213697552624", "content": "<p data-pid=\"ghIu6Ecj\">宁德时代是最抽象的，和比亚迪一样号称血汗工厂</p><p data-pid=\"AO8plXeE\">但是比亚迪那是真没办法，比亚迪有90w人，去年人均净利…", "excerpt": "宁德时代是最抽象的，和比亚迪一样号称血汗工厂 但是比亚迪那是真没办法，比亚迪有90w人，去年人均净利3.88w，人均薪资14w（含社保），宁德18w人，人均薪资20w（含社保），去年722亿利润，人…", "created_time": 1783482918, "updated_time": 1783482918, "voteup_count": 593, "comment_count": 109, "favlists_count": 45, "thanks_count": 10, "question_id": "2043119200626030403", "question_title": "为何宁德时代员工薪资占比长期高于SK海力士，但网络舆论却长期一边倒的指责宁德时代？是否有失偏颇？"}

Checked 2026-12-17: 1 of 1 runs usable · 4.4 s · $0.001 a call.
