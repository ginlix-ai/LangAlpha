---
channel: xiaohongshu.note
summary: One Xiaohongshu (RedNote) note by id and xsec_token, with full text and topics · $0.01
aliases: [xiaohongshu, 小红书, rednote, xhs, 小红书笔记, 笔记详情, 笔记, 种草, 消费者情绪, consumer review]
inputs:
  note_id: {type: string}
  xsec_token: {type: string}
  share_text: {type: string}
fields: [note_id, title, desc, type, time, last_update_time, tag_list, liked_count, collected_count, comment_count, share_count]
---
The full text and topic tags of one Xiaohongshu note.

- Send `note_id` with the note's `xsec_token`, both from xiaohongshu.notes. Without the token only some notes load; the rest answer 当前笔记暂时无法浏览.
- Or send `share_text`: a xiaohongshu.com or xhslink.com share link, which carries the token.
- The counts (`liked_count` to `share_count`) came back as empty strings on fresh notes; use the counts from xiaohongshu.notes instead.
- `time` and `last_update_time` are epoch ms. `type` is normal (images) or video. `tag_list` is a list of `{name, type, id}` topics.

Inputs: {"note_id": "6b23f869000000000e002ff0", "xsec_token": "YB2G0wgp8xMZdYFwhVvsepqClT6BIQT6a7HED7LyG5Gbg="}

Sample:
{"note_id": "6b23f869000000000e002ff0", "title": "广州出一台26款小米su7展车全包💰诚心要", "desc": "霞光紫退役展车❗️\n2026款小米su7标准版\n有没有看中的朋友，诚心提车的来🚗\n现车还可作5️⃣年3️⃣免熄❗️\n✨Zhi高购🚗权益4.2W💰\n🉑做5️⃣年低熄方案～💥各种补补🉑️叠➕\n算完全包落…", "type": "normal", "time": 1797519465000, "last_update_time": 1797519466000, "tag_list": [{"name": "小米新车到店", "type": "topic", "id": "69b3f1cb000000000101dd37"}, {"name": "带闺蜜试驾小米汽车", "type": "topic", "id": "69b3b7e0000000000a03a6d9"}], "liked_count": "", "collected_count": "", "comment_count": "", "share_count": ""}

Checked 2026-12-17: 1 of 1 runs usable · 2.7 s · $0.01 a call.
