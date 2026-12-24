---
channel: zhihu.search
summary: Zhihu answers and articles for a keyword, 20 a page · $0.001
aliases: [zhihu, 知乎, 知乎搜索, 问答, 知乎回答, 知乎文章, chinese q&a, 舆情, 投资者观点, china social sentiment, 散户情绪]
inputs:
  keyword: {type: string, required: true}
  offset: {type: string}
  search_hash_id: {type: string}
  vertical: {type: string, enum: [answer, article, zvideo]}
  sort: {type: string, enum: [upvoted_count, created_time]}
  time_interval: {type: string, enum: [a_day, a_week, a_month, three_months, half_a_year, a_year]}
fields: [type, id, title, excerpt, content, voteup_count, comment_count, favorites_count, zfav_count, created_time, updated_time, question_id]
---
Long-form Chinese opinion on a company, stock or theme: answers to investing questions and analysis articles.

- Use a Chinese-only keyword: one mixing Latin and Chinese has been rejected. Upstream sometimes answers 400 "Request failed. Please retry" (not charged); retry later before treating it as no results.
- Use the `answer` and `article` rows. Skip `hot_timing` and `people` (a user profile) rows, and rows with `type` null (related-query suggestions, about 2 in 20).
- An answer's `id` goes to zhihu.answer and zhihu.comments; its `question_id` to zhihu.question and zhihu.question-answers.
- `next` is a URL: pass its `offset` and `search_hash_id` back for the next page. The filters come from the docs and were not checked.
- An answer's `title` is its question. `excerpt` marks matches with `<em>`; `content` is the full HTML. `favorites_count` is set on answers, `zfav_count` on articles. `created_time` and `updated_time` are epoch s.

Inputs: {"keyword": "宁德时代"}

Sample:
{"type": "answer", "id": "2058157213697552624", "title": "为何宁德时代员工薪资占比长期高于SK海力士，但网络舆论却长期一边倒的指责宁德时代？是否有失偏颇？", "excerpt": "比亚迪有90w人,去年人均净利3.88w,人均薪资14w(含社保),宁德18w人,<em>人均薪资20w(含社保),</em>去年722亿利润,人均净利40w,同时大量新能源车企亏损,其他电池企业压…", "content": "<p data-pid=\"ghIu6Ecj\">宁德时代是最抽象的，和比亚迪一样号称血汗工厂</p><p data-pid=\"AO8plXeE\">但是比亚迪那是真没办法，比亚迪有90w人，去年人均净利…", "voteup_count": 593, "comment_count": 109, "favorites_count": 45, "zfav_count": null, "created_time": 1783482918, "updated_time": 1783482918, "question_id": "2043119200626030403"}

Checked 2026-12-17: 3 of 3 runs usable · 4.4 s · newest item 1 h to 9 days old · $0.001 a call.
