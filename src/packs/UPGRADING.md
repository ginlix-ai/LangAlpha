# Upgrading a pack across contract versions

`CONTRACT.txt` beside this file lists everything a pack may rely on in the base, and its `version` line is `CONTRACT_VERSION` in `src/packs/__init__.py`.
A change that removes or alters a line of that catalog raises the version, and gets a section here.
So does an added line that asks something of a pack written before it: a newly reserved name, or a `required` or `implement` member of a class or web part the catalog already listed.
A variant bringing itself onto a newer base runs `python scripts/variant/contract.py --since <its pin>`, which prints the lines that changed and then the sections below for every version after the pin's.
Each version from 2 on has a `## <version>` section with at least one line in it: what changed in the contract, and what a pack does about it.
One sentence per line.

## 7

`src.server.pack_api.wakeup_rows.WAKEUP_COLUMNS` now ends with `price_unit`: `USD` marks prices recorded in dollars for a commodity quoted in US cents, and NULL says nothing about the unit.
A pack that reads its rows by name changes nothing.
One that reads them by position takes one more column where it unpacks a whole row, counts from the end, or selects columns of its own after `WAKEUP_COLUMNS`.

## 6

The outbox hook types `bot_call` and `bot_call_fallback` are now the base's: they carry a group chat's call to a bot, and the answer posted when the bot's turn ends without one, where the message calls several bots, a teammate's bot or a workspace's bot.
A pack whose alerts or report kinds used either name renames its own before it runs on this base, which refuses the pack at load otherwise.

## 5

The pack names `general` and `all` are now the base's: they name the agent profiles a bot runs with that carry no pack and every running pack.
A pack named either renames its folder before it runs on this base, which refuses it at load otherwise.

## 4

The outbox hook types `bot_mention` and `mention_fallback` are now the base's: the first delivers a member's message in a shared workspace's group chat that calls a bot to that bot's own conversation, and the second posts the bot's answer there when its turn ends without one.
A pack whose alerts or report kinds used either name renames its own before it runs on this base, which refuses the pack at load otherwise.

## 3

The outbox hook types `agent_message` and `automation_stopped` are now the base's: one carries a message an agent sent to another conversation, the other tells a thread that an automation saved from it stopped.
A pack whose alerts or report kinds used either name renames its own before it runs on this base, since the base's entry for the name is the one installed.

## 2

`AgentPart.job_outbox` and `ServerPart.command_outbox` now return a mapping from each kind of outbox record to its taker, where each used to be the one taker of every line.
A job's outbox is split by the kind each line names under `"kind"`, and each taker gets its own kinds' lines in the order written; one given several kinds is called once with all of them.
A pack that took the outbox returns `{kind: taker}` from the same field, and its sandbox code writes each record with `job_outbox.publish(kind, record)`.
A part or pack that still gives one taker there is refused where parts are installed, with a message that names this section.
A line that names no kind is read as a chart layer (`chartkit.protocol.OUTBOX_KIND`), as chartkit writes layers, so a pack whose code wrote other records with no kind now writes them with `job_outbox.publish`.
A line of a kind nothing running takes is reported in the result as not published, where it used to reach the one taker or nothing.
A kind two agent parts take is refused where they are installed, and a kind two packs on disk take in `command_outbox` is refused whether or not they run, so `command_outbox` is called for a pack that does not run too.
Only the staging of the chart-layer kind gives the `entries` a command's caption draws; another kind's are dropped, and its report says so.
A staging that is only text can be `src.server.pack_api.commands.StagedReport`.
`StagedOutbox.emit` is now called by the finalize once the command's end has committed, for each staging whose `prepare` and store did not raise, whether or not it stored anything or gave entries.
