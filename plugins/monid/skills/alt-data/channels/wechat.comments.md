---
channel: wechat.comments
summary: Featured comments on a WeChat official-account article by URL · $0.01
aliases: [wechat, weixin, 微信, 公众号, 微信评论, 公众号评论, 精选留言, 留言, 评论, 读者反应, china media sentiment]
inputs:
  url: {type: string, required: true}
  comment_id: {type: string}
  buffer: {type: string}
fields: [content_id, content, like_num, create_time, is_top, reply_count]
---
How readers of a WeChat article react.

- Only featured comments (精选留言) come back: the probe article had 7 comments and returned its 3 featured ones.
- Slow (16.5 s). Pass `comment_id` from wechat.article as `comment_id` to skip a page fetch, about half the time per the docs.
- `url` is an article's `doc_url` from wechat.search or `contentUrl` from wechat.account-articles.
- `next` came back set on a last page, so it does not mean more comments exist. Pass it as `buffer` for the next page.
- `create_time` is epoch s; `is_top` is 1 on a pinned comment. `reply_count` counts a comment's replies, which are not returned. `total` is the article's comment count.

Inputs: {"url": "http://mp.weixin.qq.com/s?__biz=MzcwOTU0MDQzMw==&mid=2247483736&idx=1&sn=67015078b3d6f6bacaa5bc866a859bd1&chksm=f4bb84da053d764d86c9f5336b1ffe785454326ba0db3462164d84afd800a338dc29126c1962#rd"}

Sample:
{"content_id": "13096748100448419860", "content": "确实是家庭首选", "like_num": 0, "create_time": 1797526547, "is_top": 0, "reply_count": 0}

Checked 2026-12-17: 1 of 1 runs usable · 16.5 s · newest comment 11 h old · $0.01 a call.
