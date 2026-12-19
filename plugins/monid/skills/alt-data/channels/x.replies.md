---
channel: x.replies
summary: Replies to one X (Twitter) post by url, about 36 a page · $0.00024
aliases: [twitter, x, replies, tweet replies, reactions, conversation, crowd reaction, 推特, 回复, 推特评论]
inputs:
  url: {type: string, required: true}
  limit: {type: integer, minimum: 1, maximum: 40}
  cursor: {type: string}
fields: [id, text, createdUtc, lang, likeCount, repostCount, replyCount, quoteCount, bookmarkCount, viewCount, conversationId, media, url, authorVerified]
---
How people answer a company's or executive's post: the crowd reaction under an announcement.

- `url` is the post's x.com status link; take it from x.search or x.user-posts.
- Each reply's `text` starts with the `@handle` it answers; strip it before reading sentiment.
- An empty result says nothing about whether the post exists.
- Sources that page ignore `limit` and return up to about 36. Pages overlap: de-duplicate by `id`; pass a result's `next` as `cursor`.
- `createdUtc` is epoch seconds. `media` is a list of `{type, url}`, empty on text replies.

Inputs: {"url": "https://x.com/nvidia/status/2133562869837148592", "limit": 20}

Sample:
{"id": "2133563284922171511", "text": "@nvidia @nebiusai @Dassault3DS Advanced tech is back", "createdUtc": 1797516101, "lang": "en", "likeCount": 0, "repostCount": 0, "replyCount": 0, "quoteCount": 0, "bookmarkCount": 0, "viewCount": 95, "conversationId": "2133562869837148592", "media": [], "url": "https://x.com/i/web/status/2133563284922171511", "authorVerified": false}

Checked 2026-12-17: 1 of 1 runs usable · 5.7 s · newest reply 9 h old · $0.00024 a page.
