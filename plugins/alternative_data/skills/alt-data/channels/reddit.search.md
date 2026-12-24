---
channel: reddit.search
summary: Reddit posts across all subreddits for a query, 7 to 25 a page · $0.0008
aliases: [reddit, subreddit, wallstreetbets, wsb, retail sentiment, retail chatter, 散户, 红迪, reddit帖子]
inputs:
  query: {type: string, required: true}
  sort: {type: string, enum: [relevance, hot, top, new, comments]}
  timeframe: {type: string, enum: [hour, day, week, month, year, all]}
  cursor: {type: string}
fields: [id, subreddit, subredditSubscribers, title, selftext, flair, score, numComments, upvoteRatio, createdUtc, permalink, url, media]
---
Retail chatter about a ticker, company or theme across all of Reddit.

- Add the company name to a short ticker: `CAT` alone returns cats. `"NVDA" OR Nvidia` works.
- One community: `subreddit:wallstreetbets (NVDA OR Nvidia)`; keep the OR in parentheses.
- With `sort` top or comments Reddit stops requiring the query words; use relevance or new.
- Pages overlap: de-duplicate by `id`. Pass a result's `next` as `cursor` for the next page.
- `createdUtc` is epoch seconds. `permalink` is a reddit.com path; `url` is the outbound link of a link, image or video post, else the post itself. `selftext` is empty on link and image posts. `media` is null or a list of `{type, url}` (photo or video); `flair` is often null. A post to a user's profile has an empty `subreddit` and `subredditSubscribers` 0.

Inputs: {"query": "\"NVDA\" OR Nvidia", "sort": "new"}

Sample:
{"id": "1yn88m5", "subreddit": "NvidiaStock", "subredditSubscribers": 151231, "title": "As Lutnick Deflects, Nvidia Gains", "selftext": "", "flair": "News", "score": 1, "numComments": 1, "upvoteRatio": 0.6666666666666666, "createdUtc": 1797528310, "permalink": "/r/NvidiaStock/comments/1yn88m5/as_lutnick_deflects_nvidia_gains/", "url": "https://www.wsj.com/livecoverage/howard-lutnick-senate-hearing-nvidia-testimony/card/as-lutnick-def…", "media": []}

Checked 2026-12-18: 4 of 4 runs usable · 7 posts and $0.0008 a page (25 posts and $0.00033 when the cheaper source serves).
