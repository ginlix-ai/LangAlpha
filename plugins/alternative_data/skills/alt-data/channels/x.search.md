---
channel: x.search
summary: X (Twitter) posts for a query or cashtag with advanced-search operators, 20 a page · $0.0004
aliases: [twitter, x, tweets, cashtag, fintwit, retail sentiment, social sentiment, 推特, 散户情绪, 舆情]
inputs:
  query: {type: string, required: true}
  queryType: {type: string, enum: [Latest, Top, Photos, Videos]}
  cursor: {type: string}
fields: [id, text, createdUtc, lang, likeCount, retweetCount, replyCount, quoteCount, bookmarkCount, viewCount, isReply, inReplyToId, conversationId, quotedPost, retweetedPost, media, url, authorFollowers, authorFollowing, authorTweetCount, authorCreatedUtc, authorVerified, authorVerificationType]
---
Real-time chatter on a ticker, company or event on X, minutes old.

- Bare words are ANDed: use one short phrase or `A OR B`, and parenthesize an OR list before an operator: `($NVDA OR Nvidia) -filter:replies`. Operators go inside `query`: `from:`, `min_faves:N`, `lang:en`, `"exact phrase"`.
- Cashtag searches on Latest were 30-60% promo or bot replies listing many tickers: use `queryType` Top, or keep posts with real `authorFollowers`. Still check each `text`: there is no relevance score.
- For a time window put `since_time:<epoch s>` / `until_time:<epoch s>` inside `query`; they hold on Latest. Top ignores bounds and `min_faves:` floors: filter on `createdUtc` and `likeCount`.
- A no-match search is charged like any page: stop paging at the first empty one. Pages overlap: de-duplicate by `id`; pass a result's `next` as `cursor`.
- `createdUtc` and `authorCreatedUtc` are epoch seconds. `quotedPost` and `retweetedPost` are null or the other post (its text and counts); `media` is null or a list of `{type, url}`. `viewCount`, `authorFollowing` and `authorTweetCount` were null on every Top post checked.

Inputs: {"query": "($NVDA OR Nvidia) -filter:replies", "queryType": "Top"}

Sample:
{"id": "2133576554638889246", "text": "Did I buy the bottom of $NVDA yesterday?", "createdUtc": 1797519265, "lang": "en", "likeCount": 324, "retweetCount": 4, "replyCount": 92, "quoteCount": 2, "bookmarkCount": 3, "viewCount": null, "isReply": false, "inReplyToId": null, "conversationId": "2133576554638889246", "quotedPost": null, "retweetedPost": null, "media": [], "url": "https://x.com/i/web/status/2133576554638889246", "authorFollowers": 328461, "authorFollowing": null, "authorTweetCount": null, "authorCreatedUtc": 1432231273, "authorVerified": false, "authorVerificationType": null}

Checked 2026-12-17: 4 of 5 runs usable · 10 s · newest post under 20 min old on Latest · $0.00039 a page.
