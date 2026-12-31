---
name: langalpha-doc
description: "How the platform under you works: the computer and its workspaces, files and what survives a restart, conversation transcripts, saved tool results, memory, chat apps, and adding skills, MCP servers, brokerages or plugins. Read it when the user points back at an earlier conversation, when something is missing or behaves unexpectedly, before adding any of those, and when the user asks how the platform works and you don't know."
---

# How the Platform Works

You run on a **computer**: one sandbox machine that belongs to the user. Each of the user's **workspaces** on it is a folder, side by side at the computer root; yours is your working directory, so the root is `..`. A **thread** is one conversation in one workspace, and a **turn** is one user message and everything done to answer it. Workspaces on one computer share its disk, OS user, CPUs, `/tmp` and installed packages, and can read each other's folders.

## Reference files

- **Earlier work**: The user points back at an earlier conversation or at work done in another thread or workspace; a compaction summary; a background task's steps; a tool result saved to a file: `.agents/skills/langalpha-doc/references/history.md`.
- **Files**: Where things live, how a path resolves, why Grep or Glob missed a file, memory storage, what the user sees in the file panel: `.agents/skills/langalpha-doc/references/files.md`.
- **The Drive**, the user's files kept across every workspace and computer: whether you have it, putting a file in it, files that are not text, a save that did not land, memos and their record, history and trash, how knowledge bases work: `.agents/skills/langalpha-doc/references/drive.md`.
- **The computer**: Processes, output and timeouts, CPUs, memory and disk, installed packages, what survives a stop or a rebuild, data-server tools from code, secrets: `.agents/skills/langalpha-doc/references/computer.md`.
- **The user's own machines**: A computer the user brings (over SSH, through the pairing script's tunnel, a Windows PC, or a Mac with Remote control) is not connected or can't be reached, or the user asks how to get it back; or you work on a Windows PC and need its drives or programs: `.agents/skills/langalpha-doc/references/machines.md`.
- **Live progress**: A Bash or ExecuteCode run you expect to take more than about half a minute, to show the user how far along it is; several bars in one run: `.agents/skills/langalpha-doc/references/progress.md`.
- **Skills**: Installing a skill, an `npx skills add` command included, or writing, changing or saving one, here or for every workspace: `.agents/skills/langalpha-doc/references/skills.md`.
- **Data sources and plugins**: The user wants a new data source, MCP server, brokerage connection or plugin, a server needs a key, or a server you expected is missing: `.agents/skills/langalpha-doc/references/plugins.md`.
- **Chat apps**: Talking with the user in a chat app, or sending a message or file to Slack, Discord, Telegram, iMessage or Feishu: `.agents/skills/langalpha-doc/references/chat.md`.
- **Slack task channels**: Opening a task channel, working in one, publishing a file as a tab, comments on a tab, archiving: `.agents/skills/langalpha-doc/references/slack-task-channels.md`.

## Traps

- Every ExecuteCode and Bash call is a fresh process started in your workspace folder: Python variables, `cd` and `export` do not carry to the next call.
- When ExecuteCode fails you get its stderr, not what it printed before the crash.
- The file tools print absolute paths, which work as printed in Bash and code. They also read `/task/file.md` as your workspace folder, where `open()` and Bash read the real filesystem root.
- Grep skips hidden and git-ignored files and folders, `.agents/` included (`.agents/memory/` aside), unless `path` points inside one.
- Only workspace folders are backed up, and not their virtual environments. Installed packages, the computer root and `/tmp` survive a stop but not a rebuild of the computer.
- A turn is written to its thread's transcript when it completes, so do not look there for the turn in progress.
- Memory, the profile, workflows and automations are held by the server. Bash and code reach them only through the file mount, where a save the server refuses shows under NOT SAVED in the result, not in the exit status. Without the mount, a command naming a memory or automations path is refused before it runs. The chat-app settings in `.agents/user/channels/` are file tools only: a command naming them is always refused.
- `plt.show()` output goes nowhere. Save charts with `savefig` into `<task>/charts/` and link the file.

## Facts

How the platform behaves, for answering the user. Your work doesn't need these pages, so don't read them ahead of time. When the user asks how something on the platform works and you don't know, read the matching page and answer from it instead of guessing.

- Channels (Slack, Discord, Telegram, iMessage, Feishu): which conversation or workspace a message the user sends there reaches, why an answer came from another conversation, how `/new`, `/workspace` and replies pick one, and where your own sends land and whether replies to them come back: `.agents/skills/langalpha-doc/facts/channel-routing.md`.
- Bots: what each one remembers and who teaches it, calling several in one message, letting others call the user's bots, a shared workspace's own bots (who makes, edits and calls them, calls from another workspace's chats, whose credits a call runs on), and who is in a chat: `.agents/skills/langalpha-doc/facts/group-chat-bots.md`.
