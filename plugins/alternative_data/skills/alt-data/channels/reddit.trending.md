---
channel: reddit.trending
summary: Posts trending across all of Reddit right now, up to 100 a page · $0.0003
aliases: [reddit trending, front page, popular, viral, hot posts, consumer buzz, 热门, 热帖, reddit热榜]
inputs:
  limit: {type: integer, minimum: 1, maximum: 100}
  after: {type: string}
fields: [id, subreddit, title, selftext, score, numComments, upvoteRatio, createdUtc, permalink, url, domain, nsfw, isLocked, isArchived]
---
What all of Reddit is talking about right now: consumer and brand stories breaking out of their niche.

- Not finance-filtered: most posts are general interest. Check `subreddit` and `title` before counting one.
- No query input; for a topic use reddit.search, for one community reddit.subreddit-posts.
- Pass a result's `next` as `after` (not `cursor`) for the next page.
- `createdUtc` is epoch seconds. `permalink` is a reddit.com path; `url` is the outbound link (news site, image, video), else the post itself, and `domain` its host. `selftext` is empty on link posts.

Inputs: {"limit": 10}

Sample:
{"id": "1yn67wm", "subreddit": "videos", "title": "House Votes to override Trump veto of Epstein bill", "selftext": "", "score": 7111, "numComments": 617, "upvoteRatio": 0.99, "createdUtc": 1797523410, "permalink": "/r/videos/comments/1yn67wm/house_votes_to_override_trump_veto_of_epstein_bill/", "url": "https://youtu.be/CREDKzye7wk?si=DcZiXDY95iRcHkS0", "domain": "youtu.be", "nsfw": false, "isLocked": false, "isArchived": false}

Checked 2026-12-17: 1 of 1 runs usable · 2.9 s · newest post 1 h old · $0.0003 a page.
