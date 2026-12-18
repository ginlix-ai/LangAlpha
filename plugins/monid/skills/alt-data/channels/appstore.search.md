---
channel: appstore.search
summary: Apple App Store app search by name or developer in one country, up to 200 apps · $0.00015
aliases: [app store, appstore, iOS, iPhone app, app search, app id, competitor apps, app discovery, 应用商店, 苹果应用]
inputs:
  term: {type: string, required: true}
  country: {type: string}
  num: {type: integer, minimum: 1, maximum: 200}
  property: {type: string, enum: [developer]}
  device: {type: string, enum: [mobile, tablet, desktop]}
fields: [id, title, bundle_id, developer, genres, price, rating, version, release_date, latest_version_release_date, release_note, description, age_rating, supported_languages, link]
---
Find an iOS app's numeric id, and map a company's or a category's apps with ratings and release cadence.

- The `id` here is what appstore.app and appstore.reviews take as `product_id`.
- `country` is a two-letter storefront (`us`, `gb`); default `us`. `num` defaults to 10.
- `property: developer` matches developer names instead of app names: every app a company publishes.
- `device` picks iPhone (`mobile`, default), iPad (`tablet`) or Mac (`desktop`) apps.
- `developer` is `{id, name, link}`; `genres` lists `{id, name, primary}`. `price` is an object (`{"type": "Free"}`; only free apps were checked). `rating` lists `{type, rating, count}` for `All Times` and `Current Version`. `release_date` (first release) and `latest_version_release_date` are UTC text; `release_note` is the latest version's notes.

Inputs: {"term": "Robinhood", "num": 10}

Sample:
{"id": 938003185, "title": "Robinhood: Trading & Investing", "bundle_id": "com.robinhood.release.Robinhood", "developer": {"id": 938003184, "link": "https://apps.apple.com/us/developer/robinhood-markets-inc/id938003184?uo=4", "name": "Robinhood Markets, Inc."}, "genres": [{"id": 6015, "name": "Finance", "primary": true}, {"id": 6002, "name": "Utilities", "primary": false}], "price": {"type": "Free"}, "rating": [{"count": 4950099, "rating": 4.31, "type": "All Times"}, {"count": 4950099, "rating": 4.31, "type": "Current Version"}], "version": "2026.50.0", "release_date": "2014-12-11 11:33:44 UTC", "latest_version_release_date": "2026-12-14 20:50:04 UTC", "release_note": "Here's what's under the hood in our latest update:\n- Bug fixes and improvements", "description": "Power your financial future on Robinhood. Join over 28 million people using Robinhood to trade cryp…", "age_rating": "17+", "supported_languages": ["EN"], "link": "https://apps.apple.com/us/app/robinhood-trading-investing/id938003185?uo=4"}

Checked 2026-12-17: 2 of 2 runs usable · 4.5 s · $0.00015 a call.
