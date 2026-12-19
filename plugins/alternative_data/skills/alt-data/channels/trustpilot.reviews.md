---
channel: trustpilot.reviews
summary: Trustpilot reviews of a company (not of single products) by domain or brand, up to 200 in one call · $0.0008
aliases: [trustpilot, consumer reviews, customer reviews, star rating, customer satisfaction, brand sentiment, complaints, 用户评价, 消费者评价, 口碑]
inputs:
  company: {type: string, required: true}
  limit: {type: integer, minimum: 1, maximum: 200}
  sortBy: {type: string, enum: [auto, relevancy, recent]}
fields: [rating, title, text, createdUtc, language, authorCountry, reviewerReviewsCount, verified, ownerResponseUtc, url]
---
Customer satisfaction and complaint trends for a consumer-facing company: brokers, banks, apps, retailers.

- `company` takes the domain (`robinhood.com`), a brand name or the Trustpilot review-page URL. An unknown one returns no records, uncharged.
- Use `sortBy` recent for a trend; Trustpilot serves at most 200 reviews per company and there is no cursor, so one call with `limit` 200 is everything.
- Reviews come in every language (coinbase.com mixed de, fr, es with en): filter on `language` yourself.
- Many reviewers have one review (`reviewerReviewsCount` 1, `verified` false): weigh them before reading a spike as signal.
- `rating` is 1 to 5 stars. `createdUtc` and `ownerResponseUtc` are epoch seconds; `ownerResponseUtc` is null until the company replies.

Inputs: {"company": "robinhood.com", "limit": 20, "sortBy": "recent"}

Sample:
{"rating": 5, "title": "Awesome", "text": "Quick, easy, and continuous improvement ", "createdUtc": 1797528253, "language": "en", "authorCountry": "US", "reviewerReviewsCount": 3, "verified": false, "ownerResponseUtc": null, "url": "https://www.trustpilot.com/reviews/6b23fe9db721a4ba453c4afb"}

Checked 2026-12-17: 3 of 4 runs usable · 5.2 s · newest review 1 h old · $0.0008 a call.
