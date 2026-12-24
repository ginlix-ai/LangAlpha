---
channel: x.post
summary: One X (Twitter) post by url with full text and engagement counts · $0.00012
aliases: [twitter, x, tweet, single tweet, post detail, engagement, views, 推特, 推文]
inputs:
  url: {type: string, required: true}
fields: [id, text, createdUtc, lang, likes, retweets, replies, quotes, bookmarks, views, conversationId, inReplyToId, quotedPost, retweetedPost, media, authorFollowers, authorVerified, authorVerificationType]
---
The text and current reach of one post found elsewhere, such as an executive's statement.

- `url` is an x.com or twitter.com status link with the numeric id. Take it from x.search or x.user-posts.
- For the reaction to it, use x.replies and x.quotes.
- `createdUtc` is epoch seconds. `quotedPost` and `retweetedPost` are null or the other post (its id, text, url and counts); `media` is null or a list of `{type, url}` (a video adds `videoUrl`). `inReplyToId` is null unless the post is a reply.

Inputs: {"url": "https://x.com/nvidia/status/2133562869837148592"}

Sample:
{"id": "2133562869837148592", "text": "Build it before you build it. ✈️\n\nAircraft engineers test designs virtually long before a plane tak…", "createdUtc": 1797516002, "lang": "en", "likes": 180, "retweets": 21, "replies": 44, "quotes": 5, "bookmarks": 13, "views": 25399, "conversationId": "2133562869837148592", "inReplyToId": null, "quotedPost": null, "retweetedPost": null, "media": [{"durationMs": 669333, "height": 1080, "type": "video", "url": "https://pbs.twimg.com/amplify_video_thumb/2133374675774308353/img/kHTCaxUHkudGoI10.jpg", "videoUrl": "https://video.twimg.com/amplify_video/2133374675774308353/vid/avc1/1920x1080/cKV63zLL7GQcw4CX.mp4?t…", "width": 1920}], "authorFollowers": 2808735, "authorVerified": true, "authorVerificationType": "Business"}

Checked 2026-12-17: 1 of 1 runs usable · 2.3 s · $0.00012 a call.
