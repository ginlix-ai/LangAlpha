---
channel: reddit.post
summary: One Reddit post by url or id with full body, score, comment count and upvote ratio · $0.00043
aliases: [reddit post, reddit thread, selftext, upvote ratio, post detail, wallstreetbets, 帖子, reddit帖子]
inputs:
  url: {type: string}
  id: {type: string}
  subreddit: {type: string}
fields: [id, subreddit, title, body, score, numComments, upvoteRatio, createdUtc, permalink, url, domain, image, isNsfw, isLocked, isArchived]
---
The full text and current score of one post found elsewhere, such as a due-diligence write-up.

- Send `url` or `id` (one of them). Take them from reddit.search, reddit.subreddit-search, reddit.subreddit-posts or reddit.trending. With `id`, also send its `subreddit`.
- `url` must be a reddit.com post link (`/r/<sub>/comments/<id>/`, `/comments/<id>/`, `/gallery/<id>`); a share link or another site is refused as invalid input, uncharged.
- For the comments, use reddit.comments.
- `createdUtc` is epoch seconds. `body` is empty on link posts; `url` then points at the link or image. `image` is empty unless the post shows one.

Inputs: {"url": "https://www.reddit.com/r/bitget/comments/1yn8gyw/20261217_bybit_futures_trading_signal/"}

Sample:
{"id": "1yn8gyw", "subreddit": "bitget", "title": "2026-12-17 Bybit Futures Trading Signal", "body": "📊 Bybit Futures Trading Signal\n\nDate: 2026-12-17 17:33 GMT\n\nSignal conditions:\n\n- Strong Buy: MACD …", "score": 1, "numComments": 0, "upvoteRatio": 1, "createdUtc": 1797528875, "permalink": "/r/bitget/comments/1yn8gyw/20261217_bybit_futures_trading_signal/", "url": "https://www.reddit.com/r/bitget/comments/1yn8gyw/20261217_bybit_futures_trading_signal/", "domain": "self.bitget", "image": "", "isNsfw": false, "isLocked": false, "isArchived": false}

Checked 2026-12-17: 1 of 1 runs usable · 3.1 s · $0.00038 a call.
