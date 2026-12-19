---
channel: googleplay.reviews
summary: Google Play reviews for an app's package id, up to 199 a page; sort_by=2 for newest · $0.00015
aliases: [google play, play store, android, Play Store reviews, app reviews, app ratings, customer complaints, user sentiment, release feedback, 应用商店评论, 安卓评论]
inputs:
  product_id: {type: string, required: true}
  gl: {type: string}
  hl: {type: string}
  sort_by: {type: integer, enum: [1, 2, 3]}
  rating: {type: integer, minimum: 1, maximum: 5}
  num: {type: integer, minimum: 1, maximum: 199}
  next_page_token: {type: string}
fields: [id, rating, snippet, date, likes, version, response]
---
What Android users say about an app: complaints after a release, churn signals, and how the developer answers.

- The default order is relevance, and its newest review was 131 days old. Pass `sort_by: 2` for newest first (3 orders by rating).
- `product_id` is the package id (`com.robinhood.android`), the `id=` in a Play URL; googleplay.app reads the same id.
- `rating` keeps one star level, e.g. 1 for complaints. `num` defaults to 40.
- Pass a result's `next` as `next_page_token` and keep every other input the same.
- `snippet` is the review text; `date` is ISO UTC; `version` is the app version reviewed, null on some reviews. `response` is null or the developer's reply `{title, snippet, date}`, `title` being the developer's name.

Inputs: {"product_id": "com.robinhood.android", "sort_by": 2, "num": 20}

Sample:
{"id": "a37df200-ea14-4efc-bea0-4fd3648d20c7", "rating": 5, "snippet": "user friendly with good customer service", "date": "2026-12-15T21:19:13Z", "likes": 0, "version": "2026.49.1", "response": null}

Checked 2026-12-17: 3 of 3 runs usable · 5.3 s · newest review 1 day old with sort_by 2 · $0.00015 a page.
