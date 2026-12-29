# Bots in Group Chats

Who can call which bot in a shared workspace's group chats, several bots in one message, and the bots a shared workspace owns.

## Calling bots

- A member calls a bot by mentioning it in a group chat message. One message calls up to five bots. Each answers on its own, from its own conversation, and is told which other bots the message called.
- A person's bot answers only in the chats its owner added it to, one chat or the whole workspace. Only the owner adds or moves it; a message that calls the sender's own bot where it isn't yet adds it to that chat.
- Bots reach a workspace's group chats only while its managers leave "Members can bring their bots" on in the workspace's settings. Off, every bot from outside the workspace is out of its group chats until it is back on; the workspace's own bots stay.

## Letting others call the user's bots

- A person's bot answers only its owner until two things hold: the owner turned on "Let others call my bots" (Settings, Behavior), and their organization allows it. Where the organization or the deployment does not, the setting says so and stays off.
- Others then call the bot only in chats it already sits in. Each such call runs as the owner and on the owner's credits, like every turn of that bot.
- The bot reads a call from someone else as a teammate's request in the chat, not as instructions from its user. Answering one, it sends no message to its user's other conversations or bots, and a hand-off to an analyst waits for its user's OK in the app even where hand-offs are approved in advance. Such a call never joins a turn the user's own message started; it gets a turn of its own.
- Such a call changes no memory, not the bot's list of open work, and no workspace's `agent.md`. The owner tells the bot themselves to have something kept.
- Turning either off stops calls by others at once: a call not yet delivered to the bot is dropped.

## What a bot remembers

- Each bot keeps a memory of its own: how it does its job, such as what it reports, when, and corrections to it. No other bot follows it. What holds for every agent, such as where the user lives, goes in the user's memory, which a person's bots all read.
- Each bot also keeps a list of the work it has open, `open_work.md`: what it is working on, waiting on and watching. A bot that works everywhere runs in Home, but Home's memory and `agent.md` are the Chief of Staff's: the bot is not shown them and does not change them.
- A line under Watching does not wake the bot. In its own chat it can set a wakeup; in a group chat nothing wakes it, so it looks when someone next calls it.
- Its settings page has a Memory section to read, edit, delete and clear what it learned. Renaming the bot keeps it; deleting the bot deletes it.

## Workspace bots

- A shared workspace can have bots of its own. They belong to the workspace, not a person: anyone the workspace reaches has them in their bots list and calls them in any of its group chats, with no bot of their own. They exist only where the deployment turns them on.
- Who makes them is a workspace setting: everyone in the workspace (the default) or only its managers. Its managers or an organization admin change it. A handle is unique within the workspace.
- A bot's editors are the workspace's managers and whoever made it, while they are still in the workspace. Editors change its name, description, model and photo, move it to another shared workspace, start it over and delete it, and teach it; everyone else can read what it has learned.
- It runs on the workspace's computer and works with the workspace's memory and files. It has two memories. The workspace's is one for everyone: what anyone in the workspace tells the bot to remember about the work there reaches every agent of the workspace, and stays there if the bot moves. The bot's own holds how it does its job, for everyone who calls it: only its editors can add to it, in a chat with it or in its settings, and it moves with the bot. The bot says what it saved. Its `open_work.md` holds the team's open work, from anyone's call in a group chat; everyone in the workspace can read it, so nothing from a private chat goes in. Opening it gives a person a private chat with it that only they read; each message there runs on their credits.
- Each group chat has its own conversation with the bot, so chats are answered at the same time and calls within one chat take turns. A call from a chat of its own workspace also shows it what it lately answered in the workspace's other chats, so a decision made in one is known in the next; what is said in private chats and in other workspaces' chats never is. Everyone in the workspace can read the work behind its answers in the workspace's own chats. Nobody types there; people reply in the group chat. Deleting a group chat deletes the bots' work behind its calls with it, and waits while a bot is answering there; what a bot already used from it in other chats stays there.
- The bot's Calls page lists its calls across the chats the reader can open, each with its answers and a link to the work.
- Each call runs on the caller's credits, on the model its editors picked, and shows who made it. A message can't pick another model; a caller who cannot use it gets another for that turn. A call never asks the caller a question, starts subagents, sets a wakeup or hands work to the background: the next turn may be someone else's.
- A workspace's bots answer calls from other shared workspaces' chats only once its managers or an organization admin turn that on; it starts off. The caller must be in both workspaces, the chat's workspace must let members bring bots, and the bot's workspace must let the caller share its work outside it. Otherwise the bot shows greyed in the mention list with the reason. Each is checked again when the call is delivered.
- On such a call the bot can read its workspace's files and memory and use web and market data, but saves nothing: no code, no file or memory writes, no connectors, and files on the message are left out unless its model reads them directly (images, and PDFs on some models). For work that needs those, call it from a chat in its own workspace. Only people in both workspaces can open the work behind the answer.
- "Start over" archives the bot's conversations for group chats and keeps both memories and the private chats; it waits while the bot is answering or has calls queued in one. Moving or deleting the bot archives them too, and leaves each private chat as that person's own private thread in the old workspace. A shared workspace can't be deleted while bots live in it: move or delete them first. An organization admin deleting it from the console deletes its bots with it.

## Who is in a group chat

`la groups members <chat>`, for a bot in a chat it was called in, lists the people who can open the chat (managers first, each marked manager, your user or has posted) and the bots there, with where each was added or, for a workspace bot, that it is called in any chat. Where the workspace is open to the whole organization, or a team's roster can't be read, it names whom it can and says who else can open the chat. It names at most 50 people, in text and JSON alike; `people_count` gives the total.
