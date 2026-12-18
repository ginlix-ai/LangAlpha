---
channel: appstore.charts
summary: Apple App Store top chart (top free, paid or grossing) for a storefront country, 100 apps · $0.0024
aliases: [app store, appstore, iOS, top charts, app rankings, top free apps, top grossing, iPhone apps, chart rank, 应用排行榜, 苹果榜单]
inputs:
  app_collection: {type: string, required: true, enum: [top_free_ios, top_paid_ios, top_grossing_ios]}
  location_name: {type: string, required: true}
  language_name: {type: string, required: true}
  depth: {type: integer, minimum: 1, maximum: 100}
fields: [rank_absolute, app_id, title, url, rating, reviews_count, is_free, price, currency]
---
Where an app ranks on the iOS charts in one country, for adoption and monetization momentum.

- `location_name` and `language_name` are full names: `United States`, `English`.
- One call returns the whole page of 100 apps and bills it, whatever `depth` you ask for.
- Slow: about 12 s. Chart rank only; for an app's ratings, versions and reviews pass its `app_id` to appstore.app or appstore.reviews as `product_id`.
- `rating` is stars out of 5 over `reviews_count` ratings. `price` is the current price in `currency`, 0 when free.

Inputs: {"app_collection": "top_free_ios", "location_name": "United States", "language_name": "English", "depth": 10}

Sample:
{"rank_absolute": 24, "app_id": "333903271", "title": "X", "url": "https://apps.apple.com/us/app/x/id333903271", "rating": 4.58053, "reviews_count": 11273876, "is_free": true, "price": 0, "currency": "USD"}

Checked 2026-12-17: 1 of 1 runs usable · 11.5 s · $0.0024 a call.
