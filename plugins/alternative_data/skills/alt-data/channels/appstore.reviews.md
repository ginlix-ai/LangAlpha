---
channel: appstore.reviews
summary: Apple App Store reviews for an app id in one country, newest first, 25 a page · $0.00015
aliases: [app store, appstore, iOS, App Store reviews, app reviews, app ratings, customer complaints, user sentiment, release feedback, 应用商店评论, 苹果评论]
inputs:
  product_id: {type: string, required: true}
  country: {type: string}
  sort: {type: string, enum: [mostrecent, mosthelpful]}
  page: {type: integer, minimum: 1}
fields: [id, position, rating, title, text, review_date, reviewed_version]
---
What iOS users say about an app right now: complaints after a release, churn signals, sentiment by country.

- `product_id` is the numeric App Store id; get it from appstore.search.
- `sort` defaults to `mostrecent`. `mosthelpful` reaches back months (its newest was 161 days old).
- `country` is a two-letter storefront (`us`, `gb`); default `us`. Each storefront has its own reviews.
- Pass a result's `next` as `page`; an exhausted page returns no reviews.
- `title` is the review's headline. `review_date` is text (`Dec 16, 2026`) and `reviewed_version` too (`Version 2026.50.0`).

Inputs: {"product_id": "938003185", "sort": "mostrecent"}

Sample:
{"id": "14916318323", "position": 9, "rating": 5, "title": "Hmm", "text": "Nice app", "review_date": "Dec 15, 2026", "reviewed_version": "Version 2026.50.0"}

Checked 2026-12-17: 3 of 3 runs usable · 4.6 s · newest review 2 days old · $0.00015 a page.
