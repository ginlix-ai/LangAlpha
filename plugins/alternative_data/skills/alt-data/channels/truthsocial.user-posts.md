---
channel: truthsocial.user-posts
summary: Posts of a prominent Truth Social account (Trump, White House) by handle, 20 a page · $0.00188
aliases: [truth social, trump, realDonaldTrump, white house, truths, policy statements, tariffs, political risk, 特朗普, 真实社交, 政策风险]
inputs:
  handle: {type: string, required: true}
  next_max_id: {type: string}
fields: [id, text, created_at, language, replies_count, reblogs_count, favourites_count, upvotes_count, downvotes_count, media_attachments, url]
---
Market-moving statements by public figures as they post them: tariffs, sanctions, company call-outs.

- `handle` without the `@`: `realDonaldTrump`, `WhiteHouse`. Only prominent public accounts are viewable without login.
- Newest first. Pass a result's `next` as `next_max_id` for older posts.
- An error or an empty page past the last is not charged.
- `created_at` is ISO 8601 UTC; `language` is usually null. `text` starting `RT` is a repost (`RT: <url>` of the account's own post, or `RT @handle` and the text); empty `text` is a media-only post. `media_attachments` is a list of `{type, url, preview_url, ...}`.

Inputs: {"handle": "realDonaldTrump"}

Sample:
{"id": "117801846129232633", "text": "For 4 years, the Biden Administration did NOTHING on Epstein, primarily because his friends were al…", "created_at": "2026-12-17T13:18:41.259Z", "language": "en", "replies_count": 3228, "reblogs_count": 3060, "favourites_count": 10095, "upvotes_count": 10095, "downvotes_count": 0, "media_attachments": [], "url": "https://truthsocial.com/@realDonaldTrump/117801846129232633"}

Checked 2026-12-17: 3 of 3 runs usable · 4.1 s · newest post 4.4 h old · $0.00188 a page.
