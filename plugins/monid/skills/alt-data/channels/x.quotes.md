---
channel: x.quotes
summary: Quote posts of one X (Twitter) post by url, 20 a page · $0.0007
aliases: [twitter, x, quote tweets, quote posts, reactions, commentary, 推特, 引用推文, 转评]
inputs:
  url: {type: string, required: true}
  cursor: {type: string}
fields: [id, text, createdUtc, likeCount, repostCount, replyCount, quoteCount, viewCount]
---
What people added when they quoted a post, and how far each quote travelled: commentary spreading from an announcement or viral claim. Records carry no author.

- `url` is the post's x.com status link; take it from x.search or x.user-posts.
- On the probe's NVIDIA post most quotes were jokes riffing on it, not views on the stock: read `text` before counting one as sentiment.
- Pages overlap: de-duplicate by `id`. Pass a result's `next` as `cursor` for the next page.
- `createdUtc` is epoch seconds. A quote's link is `https://x.com/i/web/status/<id>`.

Inputs: {"url": "https://x.com/nvidia/status/2133562869837148592"}

Sample:
{"id": "2133572791966552292", "text": "i cannot even build flat pack furniture https://x.com/nvidia/status/2133562869837148592", "createdUtc": 1797518368, "likeCount": 0, "repostCount": 0, "replyCount": 0, "quoteCount": 0, "viewCount": 61}

Checked 2026-12-17: 1 of 1 runs usable · 3.0 s · newest quote 11 h old · $0.0007 a page.
