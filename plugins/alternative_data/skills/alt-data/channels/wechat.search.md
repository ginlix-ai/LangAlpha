---
channel: wechat.search
summary: WeChat official-account articles for a keyword (搜一搜), about 37 a page · $0.01
aliases: [wechat, weixin, 微信, 公众号, 微信公众号, 微信文章, 搜一搜, 公众号文章, 财经自媒体, 舆情, china media sentiment]
inputs:
  keyword: {type: string, required: true}
  sort: {type: string, enum: [default, latest, hot]}
  publish_time: {type: string, enum: [all, day, week, half_year]}
  cursor: {type: string}
fields: [docID, title, desc, doc_url, date, account]
---
What Chinese financial media and commentators publish about a company or theme on WeChat.

- Search in Chinese; results were on topic and under an hour old.
- Pass an article's `doc_url` to wechat.article for the full text and the account's `user_name`, or to wechat.comments.
- Pass `next` as `cursor` with the same `sort` and `publish_time` for the next page. `sort` default is relevance and latest is newest first; `hot` and `publish_time` come from the docs and were not checked.
- `title` and `desc` mark matches with `<em class="highlight">`. `date` is epoch s; `account` is the publishing account's name. `total` is WeChat's count of matching results.

Inputs: {"keyword": "比亚迪", "sort": "latest"}

Sample:
{"docID": "10542185235102002292", "title": "全新大汉", "desc": "长途自驾喜欢轿车的可以来感受一下#<em class=\"highlight\">比亚迪</em>大汉EV#D+级旗舰", "doc_url": "http://mp.weixin.qq.com/s?__biz=MzY4NDM4NjE5MQ==&mid=2247484435&idx=1&sn=e015fdbb6f368832b24c2cda63…", "date": 1797513392, "account": "小丁学卖车"}

Checked 2026-12-17: 3 of 3 runs usable · 4.9 s · newest article under 30 min old · $0.01 a call.
