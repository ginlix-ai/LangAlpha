---
channel: reddit.comments
summary: Comments on one Reddit post by url or id, a page at a time · $0.00053
aliases: [reddit comments, reddit thread, replies, discussion, wallstreetbets, wsb, retail sentiment, 散户情绪, 评论, reddit评论]
inputs:
  url: {type: string}
  id: {type: string}
  subreddit: {type: string}
  cursor: {type: string}
fields: [id, body, score, createdUtc, parentId, url]
---
What a thread's readers say about the post: the bull and bear arguments under a ticker discussion.

- Send `url` or `id` (one of them). Take them from reddit.search, reddit.subreddit-search or reddit.subreddit-posts (its relative `permalink` works as `url`). With `id`, also send its `subreddit`.
- Pages walk the top-level comments in Reddit's order; some replies come inline with the `parentId` of the comment they answer (empty for top-level).
- Removed and deleted comments are left out without a marker, so the count can fall short of the post's `numComments`.
- Pages overlap: de-duplicate by `id`. Pass a result's `next` as `cursor`; it is null once every top-level comment is returned.
- `createdUtc` is epoch seconds; `url` links the comment.

Inputs: {"url": "https://www.reddit.com/r/NvidiaStock/comments/1yn86cj/bers_obliterated_time_to_end_the_fud_and/"}

Sample:
{"id": "19u9pr518q3gk", "body": "Gotcha", "score": 1, "createdUtc": 1797529167, "parentId": "19u9pif0ji5ms", "url": "https://www.reddit.com/r/NvidiaStock/comments/1yn86cj/bers_obliterated_time_to_end_the_fud_and/19u9…"}

Checked 2026-12-17: 1 of 1 runs usable · 2.4 s · newest comment 7 h old · $0.00049 a page.
