---
channel: x.profile
summary: An X (Twitter) account's profile by handle with followers, tweet count, bio and verification · $0.00012
aliases: [twitter, x, profile, followers, follower count, account, bio, verified, 推特, 粉丝数, 账号]
inputs:
  handle: {type: string, required: true}
fields: [id, handle, displayName, bio, followers, following, tweets, mediaCount, createdUtc, verified, private, location, website, pinnedPostIds]
---
Audience size and standing of an account: a brand's reach, or whether a source is credible before citing it.

- `handle` without the `@`.
- `createdUtc` (account creation) is epoch seconds. `pinnedPostIds` is a list of post ids, often empty.

Inputs: {"handle": "nvidia"}

Sample:
{"id": "61559439", "handle": "nvidia", "displayName": "NVIDIA", "bio": "The official handle for NVIDIA. \n\nSupport: http://nvda.ws/2ei5pio", "followers": 2808726, "following": 47, "tweets": 14727, "mediaCount": 3575, "createdUtc": 1248978314, "verified": true, "private": false, "location": "Santa Clara, CA", "website": "https://www.nvidia.com", "pinnedPostIds": []}

Checked 2026-12-17: 1 of 1 runs usable · 5.6 s · $0.00012 a call.
