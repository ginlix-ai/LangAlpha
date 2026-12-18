---
channel: weibo.search
summary: Weibo posts matching a keyword (advanced search), about 20 a page · $0.001
aliases: [weibo, 微博, 微博搜索, 新浪微博, sina weibo, 散户情绪, 舆情, 网民情绪, china social sentiment, chinese retail chatter, 热门微博]
inputs:
  q: {type: string, required: true}
  search_type: {type: string, enum: [all, hot, original, verified, media, viewpoint]}
  timescope: {type: string}
  page: {type: integer, minimum: 1}
fields: [weibo_id, publish_time, content, weibo_type, source, media]
---
What Chinese social media is saying about a company, product or theme right now.

- Search in Chinese (`英伟达`, `比亚迪`, `小米汽车`); results were on topic and minutes old. `search_type` hot gives popular posts instead of the latest.
- There are no engagement counts here: for reposts, comments and likes fetch the post with weibo.post (`id` is `weibo_id`).
- `timescope` takes `custom:2026-12-01-0:2026-12-08-23` (start and end date-hour); `page` 2, 3 for more. Neither was checked.
- weibo.comments takes the same `weibo_id` as `id`. Link a post as `https://m.weibo.cn/detail/<weibo_id>`.
- `publish_time` is display text in Beijing time (UTC+8) with no year (`34分钟前`, `今天08:32`, `12月16日 07:03`): `今天` and `N分钟前` count from `as_of` turned into Beijing time, and `as_of` is UTC, so after 16:00 UTC `今天` is the next calendar day. `weibo_type` is original or repost; `source` is the posting client or super-topic, null on some posts. `media` is `{has_image, has_video}`.

Inputs: {"q": "小米SU7"}

Sample:
{"weibo_id": "5377064482115088", "publish_time": "12月17日 10:45", "content": "有一说一 su7是真好看啊​", "weibo_type": "original", "source": "华为Mate 80 Pro Max", "media": {"has_image": true, "has_video": false}}

Checked 2026-12-17: 3 of 3 runs usable · 6.2 s · newest post minutes old · $0.001 a call.
