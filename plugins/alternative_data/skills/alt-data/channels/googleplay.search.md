---
channel: googleplay.search
summary: Google Play app search by keyword in one country, about 19 apps a page · $0.00015
aliases: [google play, play store, android, android app, app search, competitor apps, app discovery, package id, 安卓应用, 应用商店]
inputs:
  q: {type: string, required: true}
  gl: {type: string}
  hl: {type: string}
  next_page_token: {type: string}
fields: [product_id, title, author, category, rating, downloads, extracted_price, currency, description, link]
---
Map the Android apps around a company or category: who competes, with what rating and install bucket.

- Play shows the best match for the query apart from the list, and it is not in the records: `Robinhood` returned Robinhood's other apps but not `com.robinhood.android`, and `ChatGPT` ranked a clone first without the official app. For one known app, take its package id from its Play URL and call googleplay.app.
- `gl` is a two-letter country, `hl` a language; defaults `us` and `en`. Pass a result's `next` as `next_page_token` with the same `q`, `gl` and `hl`.
- `author` is the developer, not a person. `downloads` is bucket text (`100,000+`); `extracted_price` is a number in `currency`, 0 when free.

Inputs: {"q": "Robinhood"}

Sample:
{"product_id": "com.robinhood.gateway", "title": "Robinhood Wallet: Swap Crypto", "author": "Robinhood", "category": "Finance", "rating": 4.489011, "downloads": "500,000+", "extracted_price": 0, "currency": "USD", "description": "Robinhood Wallet - Secure, Seamless, and Built for the Future of Crypto Take full control of your c…", "link": "https://play.google.com/store/apps/details?id=com.robinhood.gateway"}

Checked 2026-12-17: 2 of 2 runs usable · 6.4 s · $0.00015 a page.
