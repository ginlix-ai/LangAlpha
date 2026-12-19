---
channel: truthsocial.post
summary: One Truth Social post by url with text, media and engagement counts · $0.00188
aliases: [truth social, trump post, truth, statement, engagement, 特朗普, 真实社交, 帖子]
inputs:
  url: {type: string, required: true}
fields: [id, text, created_at, edited_at, language, replies_count, reblogs_count, favourites_count, upvotes_count, downvotes_count, media_attachments, card, quote, in_reply_to, reblog, url]
---
The full text and current engagement of one statement, to cite it or see how far it spread.

- `url` is the post link, `https://truthsocial.com/@<handle>/<id>`; take it from truthsocial.user-posts.
- An error status is not charged.
- `created_at` and `edited_at` are ISO 8601 UTC; `edited_at` is null unless edited. `media_attachments` is a list of `{type, url, preview_url, ...}`; `card` is null or the preview of a linked page. `quote`, `in_reply_to` and `reblog` are null unless the post quotes, answers or reposts another; each is then that post in the same shape, without its account.

Inputs: {"url": "https://truthsocial.com/@realDonaldTrump/117802259126737635"}

Sample:
{"id": "117802259126737635", "text": "The Epstein Bill, which I had to veto in order to protect our system of Government and Justice, is …", "created_at": "2026-12-17T15:03:43.100Z", "edited_at": null, "language": "en", "replies_count": 4244, "reblogs_count": 4235, "favourites_count": 15304, "upvotes_count": 15304, "downvotes_count": 0, "media_attachments": [], "card": null, "quote": null, "in_reply_to": null, "reblog": null, "url": "https://truthsocial.com/@realDonaldTrump/117802259126737635"}

Checked 2026-12-17: 1 of 1 runs usable · 2.0 s · $0.00188 a call.
