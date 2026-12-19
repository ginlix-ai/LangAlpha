---
channel: appstore.app
summary: Apple App Store app page by app id and country, with rating count and version history · $0.00015
aliases: [app store, appstore, iOS, app ratings, app details, release notes, version history, app privacy, 应用详情, 苹果应用]
inputs:
  product_id: {type: string, required: true}
  country: {type: string}
fields: [id, title, snippet, developer, price, rating, rating_count, rating_distribution, version_history, age_rating, privacy, description, more_by_this_developer, you_may_also_like, review_examples]
---
One iOS app's standing in a country: rating, rating count, release cadence, privacy disclosures and the apps Apple shows beside it.

- `product_id` is the numeric App Store id (the digits after `id` in an apps.apple.com URL); get it from appstore.search.
- `country` is a two-letter storefront (`us`, `gb`); default `us`. Ratings differ by storefront.
- The result is one record. Reviews come from appstore.reviews.
- `rating_count` is text (`"4.9M Ratings"`), not a number; `rating_distribution` maps `5_star` to `1_star` to counts, and a star level can be missing. `price` is the button text (`Get` when free). `developer` is `{name, link}`. `version_history` is newest first, each `{release_version, release_date, release_notes}`. `privacy` lists disclosure cards `{title, description, categories}`. `more_by_this_developer` and `you_may_also_like` list apps `{id, name, category, link}`. `review_examples` holds about 8 `{rating, review_title, review_text, review_date}`; their `rating` is a string and did not match the text on the examples checked, so read the text.

Inputs: {"product_id": "938003185"}

Sample:
{"id": "938003185", "title": "Robinhood: Trading & Investing", "snippet": "Stocks, ETFs, Crypto & Options", "developer": {"link": "https://apps.apple.com/us/developer/robinhood-markets-inc/id938003184", "name": "Robinhood Markets, Inc."}, "price": "Get", "rating": 4.3, "rating_count": "5M Ratings", "rating_distribution": {"5_star": 3755611, "4_star": 356070, "2_star": 38191, "1_star": 682003}, "version_history": [{"release_date": "2026-12-14", "release_notes": "Here's what's under the hood in our latest update:\n- Bug fixes and improvements", "release_version": "2026.50.0"}, {"release_date": "2026-12-11", "release_notes": "Here's what's under the hood in our latest update:\n- Bug fixes and improvements", "release_version": "2026.49.1"}], "age_rating": "18+", "privacy": [{"categories": ["Identifiers"], "description": "The following data may be used to track you across apps and websites owned by other companies:", "title": "Data Used to Track You"}, {"categories": ["Purchases", "Financial Info"], "description": "The following data may be collected and linked to your identity:", "title": "Data Linked to You"}], "description": "Power your financial future on Robinhood. Join over 28 million people using Robinhood to trade cryp…", "more_by_this_developer": [{"category": "Credit Card & Banking", "id": 6462308655, "link": "https://apps.apple.com/us/app/robinhood-banking/id6462308655", "name": "Robinhood Banking"}, {"category": "Explore Robinhood Chain & more", "id": 1634080733, "link": "https://apps.apple.com/us/app/robinhood-wallet-swap-crypto/id1634080733", "name": "Robinhood Wallet: Swap Crypto"}], "you_may_also_like": [{"category": "Stocks, Options, Crypto, ETFs", "id": 1179213067, "link": "https://apps.apple.com/us/app/webull-investing-trading/id1179213067", "name": "Webull: Investing & Trading"}, {"category": "Finance", "id": 6447196449, "link": "https://apps.apple.com/us/app/tradelocker/id6447196449", "name": "TradeLocker"}], "review_examples": [{"rating": "4", "review_date": "2025-12-18T21:09:14.000Z", "review_text": "I had a cash account, which means I could only use my own money to buy and sell stocks. Robinhood i…", "review_title": "ROBBING-YOU!!! Is Much More Accurate!!!!!"}, {"rating": "5", "review_date": "2025-04-11T19:39:23.000Z", "review_text": "Their option market software is broken.  If you click on the sell option on a call or put, you have…", "review_title": "Bad Brokerage"}]}

Checked 2026-12-17: 3 of 3 runs usable · 5.0 s · $0.00015 a call.
