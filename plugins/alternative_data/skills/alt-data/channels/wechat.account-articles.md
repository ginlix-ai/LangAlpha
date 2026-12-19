---
channel: wechat.account-articles
summary: Recent articles of a WeChat official account by its gh_ username, with reads and likes · $0.01
aliases: [wechat, weixin, 微信, 公众号, 微信公众号, 公众号文章, 历史文章, 阅读量, 财经自媒体, official account, china media]
inputs:
  username: {type: string, required: true}
  offset: {type: string}
fields: [title, digest, contentUrl, sendTime, itemIndex, showDesc]
---
What one WeChat official account (a broker, a media outlet, a company) has published lately, with reads.

- `username` is the account's `gh_` id: take `user_name` from wechat.article. Per the docs the account's WeChat ID (`alias` from wechat.article, like `nbdnews`) also works; not checked.
- One push may carry several articles; each record is one article, and `itemIndex` is its place in the push (1 is the lead).
- The number of pushes per page is set by the account (10 in the probe). Pass `next` as `offset` for older pushes.
- Pass an article's `contentUrl` to wechat.article or wechat.comments.
- `sendTime` is epoch s. `showDesc` is text with reads and likes between Unicode spaces (`Reads:  1290  Likes:  2`), empty on new articles: take a number with `re.search(r"Reads:\s*(\d+)", showDesc)`, which matches those spaces.

Inputs: {"username": "gh_2912a4ab0862"}

Sample:
{"title": "机油尺什么时候看？熄火10‑15分钟，别被修理厂坑！", "digest": "其实我不愿意去写这个话题，因为10个人里有8个都会犯同样的错误。", "contentUrl": "http://mp.weixin.qq.com/s?__biz=MzcwOTQ3MTIxMQ==&mid=2247483884&idx=1&sn=285a1541028a2e303ce284fc94…", "sendTime": 1797178140, "itemIndex": 1, "showDesc": ""}

Checked 2026-12-17: 1 of 1 runs usable · 6.9 s · newest article 24 min old · $0.01 a call.
