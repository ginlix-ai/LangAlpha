# Slack Task Channels

A task channel is a Slack channel opened for one task. The `la slack channel` commands run it, and work only on a turn from Slack; `la slack channel <command> --help` lists each one's flags.

Each command prints `status:`, then `code:` when there is one, then `channel:`, `link:` or `tab:` where they apply, then a line on what happened. Exit 0 means done or already so, 1 refused or failed, 2 a usage error. A refusal before the command reaches Slack prints only `la: <why>` (with `--json`, a JSON error on stderr), with no `status:` line: exit 3 when it can't run from here (a subagent, a shared workspace, a call tied to no conversation), exit 1 when messaging isn't set up. Running it again changes nothing. An exit 1 whose message ends `The command did not run.` (the messaging service refused the request, or could not be reached) also ran nothing. When an exit 1 says the outcome is unknown, the command may have taken effect: do not run it again, and tell the user it couldn't be confirmed. `status: unknown` with `code: in_flight` means an earlier attempt of the same command is still running: leave it to finish and tell the user it isn't confirmed yet.

## The channel

- The whole channel is one conversation, the one the task was opened from, history included. Write at the top level.
- You work as the owner's account, and only the owner's messages run turns, with no @mention needed. The owner's reply in a thread in the channel continues the same conversation and is answered in that thread.
- A teammate's message runs nothing: it gets 👀, and the first one from each teammate gets a private note saying whom you work for. It reaches you at the top of the owner's next message, under `Teammates wrote in this channel since my last message:`, one `- Name: text` line each, cut to 500 characters. The owner's own message follows.
- The channel has no `/new`. Other work starts with a mention of the app in another channel.
- The owner also has `/publish <path>`, `/tabs`, `/progress`, `/skill` and a button that archives the channel; the ones that need you arrive as ordinary messages.

## Opening one

`la slack channel open --title "NVDA DCF" --purpose "A DCF for NVDA, three scenarios."`

- `--title` (up to 80 characters) names the channel; `--purpose` (up to 300) is posted as its first message.
- Slack makes it from the message that started the turn: it copies that channel's privacy (one opened from a DM is private) and invites the asker.
- The rest of this run, `send_message` included, posts in the new channel. The output gives `channel: #name (send_message address: …)` and `link:`.
- One per conversation: running it again prints `status: already_open` and the channel.
- The thread the task came from gets a line saying the work moved and the summary will come back there. From then on a message in that thread runs nothing: the sender is told the task moved and to write in the channel.

| `code:` | Why | Do |
|---|---|---|
| `turned_off` | The user turned task channels off in the app's settings, on its page in Slack | Keep working where you are |
| `shared_channel` | A Slack Connect channel | Keep working where you are |
| `reauth_required` | The workspace's Slack app predates task channels | Tell the user a workspace admin must reinstall it |
| `disabled`, `not_slack`, `no_conversation` | Not available for this turn | Keep working where you are |

The other commands, in a conversation with no channel, refuse with `no_working_channel`, and after it is archived with `archived`.

## Tabs

`la slack channel publish reports/q3.md --name "Q3 review"`

| File | Shows as | Comments |
|---|---|---|
| `.md`, `.markdown`, `.txt` | A canvas | Yes |
| `.html`, `.htm` | A page | No |
| `.diff`, `.patch` | The Code tab; a second diff replaces the first | No |

- `--kind html|canvas|diff` overrides the extension; `--name` (up to 40 characters) names a new tab (default: the file name) or renames one; `--workspace <id>` (from `la workspaces list`) names a file outside this turn's workspace.
- A file is at most 1 MB of UTF-8 text: `too_large`, `file_not_found` and `unsupported_type` say which check failed.
- Name images by a path relative to the file, such as `![Q3 margin](charts/q3.png)` or `<img src="charts/q3.png">`: each is shown from the workspace, embedded in a page (all within its 1 MB) or attached to a canvas, and a tab follows its images as it follows its file. Public `https://` URLs work too, such as a chart library on a CDN. A page's CSS and scripts go inline (`<style>`, `<script>`) or at `https://` URLs. Anything else a file loads (a path that isn't an image in the workspace, `file:`, `http:`) is refused with `unreachable_files`, and the message lists what it loads.
- Where Slack makes no more canvases, markdown shows as a page without comments, and the output says so.
- A channel holds 4 tabs, the Plan and Report tabs included. Past that a new path is refused with `too_many_views`, and the message lists the tabs: republish one of their paths to replace it, or keep the file out of the tabs.
- A tab is keyed by its path: publishing the same path again prints `status: updated` and keeps its comments. Without `--name` it keeps its name; a new tab takes the file name. Each publish posts `Published: <tab>` or `Updated: <tab>` in the channel.
- A tab is a copy of its file. People in Slack read and comment on it; they cannot edit it. Tabs follow their files: after each of your turns, every file tab whose file changed is updated from the file, and the channel gets one `Updated: …` line. So make every change in the workspace file, and publish again only to add a tab, rename one, or show a change before the turn ends.

The channel also makes tabs of its own:

- **Plan**: your plan, with a button that archives the channel; its current step shows in the channel's context bar.
- **Report**: a final answer of about 3,900 characters or more goes in the Report tab, a canvas each later long answer rewrites in place, and the message says so.
- An `.html` file your answer links becomes a page tab instead of an upload: the same tab as a publish of that file, following it the same way.

## Comments

- On a canvas tab you published, each Slack comment thread is one comment on that workspace file: the same file comments the web app shows, anchored on the passage the comment is on. Later messages in the Slack thread are added to it. A teammate's words start with their name: `Bo Li (Slack): …`.
- They come in `<file-comments>` with the owner's next message in the channel, whatever it says. Answer each with `reply_to_comment`, `resolve: true` once you made the change. Your reply is posted in full in the Slack comment thread, and resolving puts ✅ on the latest comment there.
- An @mention of the app in a comment, from the owner, posts `@owner commented on the "Tab" tab: "…"` in the channel and runs a turn there at once, carrying the comment. A teammate's gets 👀 and waits for the owner's next message.
- The Report tab has no file behind it. The owner's @mention there runs a turn whose message opens `I'm commenting on the "Report" tab, on the passage: "…"`, and a teammate's @mention becomes a note. Other comments on it reach you only through `la slack channel comments`.
- `la slack channel comments [path]` reads a canvas tab by the path it was published from (none for the Report tab): its markdown, up to 20,000 characters, then each comment with its author, the passage it is on, and whether it is resolved. A path with no canvas tab gets `not_a_canvas`.
- Edits and deletions of Slack comments don't reach you. When a comment reads as out of date, read the tab's current comments.

## Archiving

```
la slack channel archive --summary - <<'EOF'
Built the NVDA DCF: base case $142, tabs "DCF" and "Sensitivity".
EOF
```

The summary is markdown, up to 3,000 characters: what was done and where the results are. The account's archive setting, on the app's page in Slack, decides what the command does:

| When | It | Prints |
|---|---|---|
| The owner archives (the default) | Posts the summary with a button that archives the channel; the channel stays open, and a newer summary replaces the button | `status: offered` |
| Within 30 minutes of the owner pressing the archive button in the context bar or Plan tab | Posts the summary and archives | `status: archived` |
| The agent may archive | Posts the summary and archives | `status: archived` |

- The owner's press on that button in the context bar or Plan tab runs a turn asking for this command. Their press on an offered summary's button archives with that summary, and runs no turn.
- Archived mid-answer, the channel closes when the run ends: finish the answer as usual.
- The summary also goes back to the thread the task came from, with a link to the channel. An archived channel stays readable, and the owner can reopen it from Slack.

## Formatting

Messages in the channel are Slack messages: write them as chat.md says for Slack. Summaries and canvas tabs are markdown.
