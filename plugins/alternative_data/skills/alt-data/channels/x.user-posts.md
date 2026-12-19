---
channel: x.user-posts
summary: Tweets and replies by one X (Twitter) account by handle, about 20 a page · $0.0003
aliases: [twitter, x, timeline, user tweets, company account, executive tweets, ceo posts, 推特, 用户推文, 时间线]
inputs:
  handle: {type: string, required: true}
  cursor: {type: string}
fields: [id, text, createdUtc, lang, likes, retweets, replies, quotes, bookmarks, views, isReply, isPinned, inReplyToId, conversationId, quotedPost, retweetedPost, media, source, url]
---
What a company, executive or analyst account has posted recently, newest first, with engagement.

- `handle` without the `@`.
- The page mixes the account's replies and retweets (text starting `RT @`) with its own posts: filter on `isReply` and on the `RT @` prefix.
- `next` is not proof of more: the last page still carries one, and the call after it returns empty and is billed. Stop at the first empty page.
- Pages overlap: de-duplicate by `id`. Pass a result's `next` as `cursor` for the next page.
- `createdUtc` is epoch seconds. `quotedPost` and `retweetedPost` are null or the other post (its id, text, url and counts); `media` is null or a list of `{type, url}` (a video adds `videoUrl`). `inReplyToId` is null unless `isReply`; `source` (posting client) is usually empty.

Inputs: {"handle": "nvidia"}

Sample:
{"id": "2132616627472732374", "text": "✅ en-VID-ee-uh\n❌ nuh-VID-ee-uh", "createdUtc": 1797290400, "lang": "en", "likes": 56931, "retweets": 4210, "replies": 2510, "quotes": 1572, "bookmarks": 3833, "views": 5645929, "isReply": false, "isPinned": false, "inReplyToId": null, "conversationId": "2132616627472732374", "quotedPost": null, "retweetedPost": null, "media": [], "source": "", "url": "https://x.com/nvidia/status/2132616627472732374"}

Checked 2026-12-17: 2 of 2 runs usable · 8.2 s · newest post 3 h old · $0.0003 a page.
