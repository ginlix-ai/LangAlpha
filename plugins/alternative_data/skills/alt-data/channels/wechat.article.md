---
channel: wechat.article
summary: Full text of a WeChat official-account article by URL, with its account · $0.01
aliases: [wechat, weixin, 微信, 公众号, 微信文章, 公众号文章, 文章全文, 正文, 财经自媒体, china media]
inputs:
  url: {type: string, required: true}
fields: [title, nick_name, user_name, alias, desc, content_text, create_timestamp, comment_id, link]
---
Read one WeChat article in full and see which account published it.

- `url` is an article's `doc_url` from wechat.search or `contentUrl` from wechat.account-articles; a `mp.weixin.qq.com/s/...` link works too.
- `user_name` (gh_) feeds wechat.account-articles; `comment_id` makes wechat.comments faster.
- `nick_name` is the account's name and `alias` its WeChat ID, empty on some accounts. `content_text` is the full plain text and `desc` the summary. `create_timestamp` is epoch s.

Inputs: {"url": "http://mp.weixin.qq.com/s?__biz=MzcwOTQ3MTIxMQ==&mid=2247483898&idx=1&sn=3e230a8cc4c913a5455dabd242b96592&chksm=f4b9fa2a74e65367940b7446db5bdaecfa6871ff0dcb515366e204e20729b5a1e3709898dd53#rd"}

Sample:
{"title": "存货1604亿，市值蒸发8000亿：比亚迪，终究还是成了一家“车企”！网友：会不会是第二个恒大？", "nick_name": "烦恼大家", "user_name": "gh_2912a4ab0862", "alias": "", "desc": "其实从存货1604亿的数字来看，首先想到的是恐慌的人，多半没有看过一份汽车公司的财务报表。", "content_text": "其实从存货1604亿的数字来看，首先想到的是恐慌的人，多半没有看过一份汽车公司的财务报表。 比亚迪和恒大不一样，并且它也不再是人们所认为的科技公司了。这两句话合在一起才是事实。存货高，并不是说一定要…", "create_timestamp": 1797524160, "comment_id": "4829053064080982016", "link": "https://mp.weixin.qq.com/s?__biz=MzcwOTQ3MTIxMQ==&mid=2247483898&idx=1&sn=3e230a8cc4c913a5455dabd24…"}

Checked 2026-12-17: 1 of 1 runs usable · 8.8 s · $0.01 a call.
