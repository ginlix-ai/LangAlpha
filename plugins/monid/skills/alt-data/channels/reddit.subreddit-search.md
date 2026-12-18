---
channel: reddit.subreddit-search
summary: Reddit posts matching a query inside one subreddit, by sort and timeframe · $0.0003
aliases: [reddit, subreddit, wallstreetbets, wsb, r/stocks, community search, retail sentiment, retail chatter, 散户情绪, 红迪, 版块搜索]
inputs:
  subreddit: {type: string, required: true}
  query: {type: string}
  sort: {type: string, enum: [relevance, hot, top, new, comments]}
  timeframe: {type: string, enum: [hour, day, week, month, year, all]}
  cursor: {type: string}
fields: [id, subreddit, title, selftext, score, numComments, createdUtc, permalink, url, nsfw, isLocked, isArchived]
---
Retail chatter about a ticker or theme inside one community, such as r/wallstreetbets or r/stocks.

- `subreddit` without `r/`. Wrap an OR in parentheses, `(NVDA OR Nvidia)`: outside them a page can fill with posts from other subreddits.
- With `sort` top or comments Reddit stops requiring the query words; use relevance or new, or quote the key phrase.
- Hits can be few (1 TSLA post in r/stocks over a week; 3 of 7 NVDA hits in r/wallstreetbets were general posts): widen `timeframe` before reading silence as signal.
- Pages overlap: de-duplicate by `id`. Pass a result's `next` as `cursor` for the next page.
- `createdUtc` is epoch seconds. `permalink` is a reddit.com path; `url` is the outbound link of a link post, else the post itself.

Inputs: {"subreddit": "stocks", "query": "(TSLA OR Tesla)", "sort": "new", "timeframe": "week"}

Sample:
{"id": "1yihewn", "subreddit": "stocks", "title": "Does anyone else feel like the TSLA drop after the SpaceX merger collapse actually works heavily in…", "selftext": "I’ve been watching TSLA bleed every single day since the SpaceX merger talks were abruptly called o…", "score": 0, "numComments": 7, "createdUtc": 1797010606, "permalink": "/r/stocks/comments/1yihewn/does_anyone_else_feel_like_the_tsla_drop_after/", "url": "https://www.reddit.com/r/stocks/comments/1yihewn/does_anyone_else_feel_like_the_tsla_drop_after/", "nsfw": false, "isLocked": false, "isArchived": false}

Checked 2026-12-17: 2 of 2 runs usable · 5.4 s · newest post 6 h old · $0.0003 a page.
