---
channel: reddit.subreddit-posts
summary: A subreddit's hot, new or top listing, about 25 posts a page · $0.00032
aliases: [subreddit feed, wallstreetbets, wsb, r/stocks, new posts, hot posts, top posts, retail sentiment, 散户, 版块, 最新帖子]
inputs:
  subreddit: {type: string, required: true}
  sort: {type: string, enum: [hot, new, top]}
  timeframe: {type: string, enum: [hour, day, week, month, year, all]}
  limit: {type: integer, minimum: 1, maximum: 100}
  cursor: {type: string}
fields: [id, subreddit, title, selftext, flair, score, numComments, shareCount, upvoteRatio, createdUtc, permalink, url, media]
---
What one community is discussing now, with no query: the r/wallstreetbets front page or the newest r/stocks posts.

- `subreddit` without `r/`. `sort` defaults to hot; `timeframe` applies only to top (default the current day).
- Some sources ignore `limit` and return their page of about 25 posts; page with `next` rather than raising it.
- Pages overlap: de-duplicate by `id`. Pass a result's `next` as `cursor` for the next page.
- For posts on one ticker inside a community, use reddit.subreddit-search.
- `createdUtc` is epoch seconds. `permalink` is a reddit.com path; `url` is the outbound link of a link, image or video post, else the post itself. `selftext` is empty on link and image posts. `media` is null or a list of `{type, url}` (photo or video); `flair` is often null.

Inputs: {"subreddit": "wallstreetbets", "sort": "hot", "limit": 10}

Sample:
{"id": "1ym1mzv", "subreddit": "wallstreetbets", "title": "“Call or Put, either way we lose”", "selftext": "", "flair": "Meme", "score": 3358, "numComments": 122, "shareCount": 81, "upvoteRatio": 0.9902853673345476, "createdUtc": 1797398504, "permalink": "/r/wallstreetbets/comments/1ym1mzv/call_or_put_either_way_we_lose/", "url": "https://i.redd.it/onkk7s8kwu7i1.jpeg", "media": [{"durationSeconds": 0, "height": 630, "type": "photo", "url": "https://i.redd.it/onkk7s8kwu7i1.jpeg", "width": 634}]}

Checked 2026-12-17: 2 of 2 runs usable · 4.2 s · newest post 1.4 h old · $0.0003 a page.
