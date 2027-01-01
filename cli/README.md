# langalpha

The LangAlpha command line: threads, workspaces, computers and automations,
for a person at a terminal, a script, or the agent inside a computer.

`langalpha` is its name and `la` the short one; both run the same program.
Many shells already alias `la` to `ls` (oh-my-zsh, Ubuntu's default
`.bashrc`), and an alias wins over the program, so type `langalpha` there, or
`command la`. Usage lines and hints name `la` only when that is what you
typed. Inside a computer the agent's commands run without your aliases, so
`la` is safe there.

```bash
cd cli && pnpm install && pnpm build   # dist/la.mjs, one file, no dependencies
node dist/la.mjs --help
```

It needs Node.js 20 or newer. Node 22.20 and 24.5 are the first releases of
their lines to bundle OpenSSL 3.5, whose default TLS 1.3 key exchange is the
hybrid post-quantum X25519MLKEM768; on an older Node the CLI works without it
and, at a terminal, prints one line saying so. Under Electron's Node (the
desktop app's), whose BoringSSL has the group but does not offer it by default,
the CLI asks for it first
(`src/tls.ts`).

Guides for each part of the CLI are in the [CLI docs](https://docs.langalpha.ai/cli/overview/), and each section below links its page.

## Signing in

The [signing in](https://docs.langalpha.ai/cli/signing-in/) and [sign-in commands](https://docs.langalpha.ai/cli/auth/) pages walk through each route.

In a terminal, `langalpha` takes the first credential it finds.

1. `--token T`
2. `LANGALPHA_TOKEN`
3. `LANGALPHA_TOKEN_FILE`, the file the server keeps fresh inside a computer
   (the agent's commands have it set). Read on every request, and again
   after a 401, since the server rewrites it under a running command.
   A command stops if the file disappears, loses its server binding or
   changes server, including its base path.
   Where it is set, nothing below is tried: a file with no token, or naming
   no server without `--server`, is an error.
4. Your sign-in, from `langalpha login`, kept in `$XDG_CONFIG_HOME/langalpha/credentials.json`
   (owner-only). An unset or relative config home defaults to `~/.config`.
   A refresh, `langalpha login` and `langalpha logout` take a lock beside it,
   so commands run side by side spend the rotating refresh token once and share
   what it bought, and a refresh never writes back a sign-in removed or
   replaced meanwhile.
5. None, which a self-hosted server in oss mode takes. Which server that is
   follows [Choosing the server](#choosing-the-server).

In a computer job the server sets `LANGALPHA_SANDBOX_CLI` to the active
namespace. The matching CLI uses the computer token file and ignores
personal sign-ins and ambient URL and token variables. In a job, `--token`
requires `--server` so the computer cannot choose where to send your token.
A different distribution refuses the job.
The server also sets `LANGALPHA_PRODUCT_NAME`, the name help and messages call
the product by; it changes nothing else.
Run `login`, `logout` and `connect` outside jobs.
Upgrade every CLI on the job's PATH. Older releases ignore the job marker
and can still use personal sign-ins.

**On a computer the agent can use**, the marker prevents accidental use of
personal sign-ins. Code running as your OS user can change its environment
and read files you own. Home's file tools block the `langalpha` directory
under the login's config home. A terminal with a different `XDG_CONFIG_HOME`
can save credentials outside that directory. To keep personal sign-ins
inaccessible to agent code, use a separate OS account or a filesystem the
agent cannot access.

`langalpha login` asks the server (`GET /api/v1/auth/cli`) how to sign in. It opens
the browser (authorization code with PKCE, answered on a `127.0.0.1` port)
when the server names an issuer, whose metadata must name that issuer too,
asking it for the API scopes the server lists where it reads them from the
token, and otherwise reads a personal access token (`la_pat_...`) from stdin;
`--with-token` forces the latter, for CI.

## Adding the computer you are on

On Linux or WSL,
`LANGALPHA_CODE=<code> npx langalpha@latest connect --server <url>` connects
the computer it runs on, with nothing installed first but Node.js. Copy the
whole command from the app (**New computer → Your machine (SSH)**), which makes
the code for your account. It works for 15 minutes, and anyone who has it until
then could connect a computer of theirs, so keep it to yourself. It is a
variable because other logins on the computer can read a command's arguments.

The command asks before letting the agent in, then runs the server's own helper
installer, the script the app shows for a machine without Node.js
([Linux and WSL helper](https://github.com/ginlix-ai/LangAlpha/blob/main/helper/linux.md)).
The computer then shows in the app, where you add it. No sign-in is used or
saved here. If the helper already has a connection, it asks before replacing
it, and stops under `--yes`. A command from **Reconnect** asks only where the
connection is another of your computers' or another account's. Run the same
command again if it was interrupted or failed.

`@latest` is there because npx otherwise runs an older copy already installed.

## Choosing the server

`langalpha` talks to the first server it finds:

1. `--server URL`
2. `LANGALPHA_URL`
3. The server of your last `langalpha login`
4. This build's default: the hosted service for the package from npm, so
   `npm install -g langalpha` then `langalpha login` signs a hosted user in
   with no setup, and a local server (`http://localhost:8000`) for a build
   from source (`pnpm build` in this folder), which is what a self-hosted
   install wants.

Where `LANGALPHA_TOKEN_FILE` is set, the `base_url` in that file is the
server instead of a saved sign-in or the default; `--server` or
`LANGALPHA_URL` must then name the same server including its base path.
If you set both `LANGALPHA_URL` and `LANGALPHA_TOKEN`, overriding the URL
with `--server` selects the other server's credentials. To supply a token
for that server, pass `--token` explicitly.

If `langalpha login` cannot reach the default and no sign-in is saved, it
says to pass `--server URL` or set `LANGALPHA_URL`. To sign in to a
self-hosted server from the npm package, run
`langalpha login --server http://localhost:8000` once; later commands use it.
A token passed with `--token` or `LANGALPHA_TOKEN` goes to the same server,
so with the npm package set `LANGALPHA_URL` beside it to reach a self-hosted
server.

A token, a sign-in code or a refresh token goes over https, or over plain
http to this machine (`localhost`, `127.0.0.1`, `::1`) or to a private-network
host: an address in 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, 100.64.0.0/10
or fc00::/7, a name with no dot, or a name ending in `.local`, `.lan`,
`.internal`, `.home.arpa` or `.ts.net`. Plain http to a private-network host
prints one warning line on a terminal. Plain http to any other host is
refused unless `LANGALPHA_ALLOW_HTTP=1` is set. The `base_url` of
`LANGALPHA_TOKEN_FILE`, the address the server itself gave its computer, is
not checked. A redirect is followed only within the origin the request
went to.

## Commands

From the command spec (`src/commands/`), which `langalpha --help` and each
`langalpha <command> --help` also print; an option a command does not declare is
refused. The docs cover [computers](https://docs.langalpha.ai/cli/computers/), [workspaces](https://docs.langalpha.ai/cli/workspaces/),
[threads](https://docs.langalpha.ai/cli/threads/), [automations](https://docs.langalpha.ai/cli/automations/) and [models](https://docs.langalpha.ai/cli/models/), with
[scripting recipes](https://docs.langalpha.ai/cli/scripting/).

```
langalpha login [--with-token] [--no-browser]
langalpha logout
langalpha whoami
LANGALPHA_CODE=<code> langalpha connect [-y]
langalpha computers list
langalpha computers add [--name N] [--kind K] [--tier T | --size CPU/MEMORY/DISK] [--ssh USER@HOST[:PORT]] [--root DIR] [--host-key-fingerprint FP] [-y]
langalpha computers start <id>
langalpha computers stop <id>
langalpha computers remove <id> [-y]
langalpha workspaces list [--include-home] [--limit N]
langalpha workspaces create <name> [--description D] [--computer C]
langalpha workspaces archive <ws>
langalpha workspaces delete <ws> [-y] [--delete-files]
langalpha threads list [-w WS] [--archived] [--limit N] [--offset N]
langalpha threads show <id>
langalpha threads output <id> [--turns N]
langalpha threads output <id> [--list-turns] [--from-turn N] [--to-turn N [--through VERSION]]
langalpha threads new <message...> -w WS [-m MODEL] [--wait] [--detach]
langalpha threads send <id> <message...> [-m MODEL] [--wait] [--detach]
langalpha threads follow <id>
langalpha threads retry <id> [-m MODEL] [--wait] [--detach]
langalpha threads approve <id> [--message M] [--interrupt I] [--wait] [--detach]
langalpha threads reject <id> [--message M] [--interrupt I] [--wait] [--detach]
langalpha threads cancel <id>
langalpha threads archive <id>
langalpha threads delete <id> [-y]
langalpha automations list [--status S] [--limit N]
langalpha automations create --name N --prompt P [--cron EXPR] [--at ISO] [--timezone TZ] -w WS [-m MODEL]
langalpha automations edit <id> [--name N] [--prompt P] [--cron EXPR] [--at ISO] [--timezone TZ] [-w WS] [-m MODEL]
langalpha automations trigger <id>
langalpha automations pause <id>
langalpha automations resume <id>
langalpha automations delete <id> [-y]
langalpha drive ls [path] [-r] [--space SPACE]
langalpha drive cat <path> [--rev N] [--space SPACE]
langalpha drive get <path> [-o FILE] [--rev N] [--force] [--space SPACE]
langalpha drive put <file> <path> [--note WHY] [--new] [--if-match SHA256] [--space SPACE]
langalpha drive mkdir <path> [--space SPACE]
langalpha drive mv <from> <to> [--space SPACE] [--to-space SPACE]
langalpha drive cp <from> <to> [--space SPACE] [--to-space SPACE]
langalpha drive rm <path> [--space SPACE]
langalpha drive history <path> [--space SPACE]
langalpha drive history clear <path> [--before N] [--space SPACE]
langalpha drive restore <path> --rev N [--note WHY] [--space SPACE]
langalpha drive undo <path> [--note WHY] [--space SPACE]
langalpha drive memos [--status S] [--ticker T] [--sort revised|name|path|status] [--limit N] [--space SPACE]
langalpha drive memo mark <path> [--status draft|final] [--tickers A,B] [--note WHY] [--space SPACE]
langalpha drive memo unmark <path> [--note WHY] [--space SPACE]
langalpha drive memo set <path> [--status draft|final|none] [--tickers A,B] [--note WHY] [--space SPACE]
langalpha drive record <path> [--limit N] [--space SPACE]
langalpha drive checkout <path> <reason...> [--space SPACE]
langalpha drive checkout <path> --continue [--space SPACE]
langalpha drive checkin <path> [<reason...>] [--space SPACE]
langalpha drive trash [--space SPACE]
langalpha drive trash restore <trash_id> [--space SPACE]
langalpha drive usage [--space SPACE]
langalpha drive spaces
langalpha knowledge spaces
langalpha knowledge ls <space>
langalpha knowledge history <space> <entry>
langalpha knowledge publish [path] --to KB [--thread ID] [--update ENTRY] [--path P] [--title T] [--summary S] [--note WHY] [--space SPACE]
langalpha knowledge unpublish <space> <entry>
langalpha catalog list
langalpha catalog show <name>
langalpha catalog get <name> [version] [--to DIR] [--as NAME]
langalpha catalog diff <name> <from> [to]
langalpha skills save <name> [-w WS]
langalpha vault list
langalpha vault request <name> [--description D] [--reason R]
langalpha vault import <file> [--only A,B] [--skip A,B] [--reason R] [--remove]
langalpha vault delete <name>
langalpha groups list
langalpha groups read [chat] [--from WHO] [--grep TEXT] [-C N] [--since WHEN] [--until WHEN] [--after N] [--before N] [--around N] [--files] [--limit N]
langalpha groups members <chat>
langalpha groups get <message> [--to DIR]
langalpha message targets
langalpha message agents [--workspace WS] [--limit N] [--offset N]
langalpha models list
```

A thread's `<id>` may be its handle (`nvda-margins-4821`, the one `threads list` shows).

`langalpha admin --help` lists the commands for the organization's admins and a catalog
skill's maintainers: publishing a skill, making a version live, its audience and maintainers.

`vault` is the user's encrypted store of secrets. `vault request` asks the user to type
the value into a dialog in the app and waits; the value goes straight to the vault, so it
never passes through the command, its output or the agent. Read it afterwards in code with
`vault.get("NAME")`, or as `${vault:NAME}` in an MCP server's config. `vault list` shows
names and descriptions, never values. `vault import` saves a .env file's new variables once
the user approves their names in the app. It never replaces a saved secret, since the file's
values are the agent's to choose; it skips names that steer a process (`PATH`,
`NODE_OPTIONS`, `LD_*` and the like), and it names a line it can't read by its number, never
its text. `--remove` deletes the file afterwards, but only when every variable in it was
saved and the file is unchanged. `vault delete` asks first. A request the user declines
exits 3 and says what was declined. Only a computer's token may use these; a person manages
secrets in the app.

`groups` reads the group chats the bot running it was called in, so it works only from a
bot's conversation; anyone else gets a 403. The server words every result and refusal, and
message numbers are taken as `41` or `#41`. `groups members` prints who is in one chat: the
people who can open it, marked manager, your user or has posted, and the bots there with where
each was added. `groups get` saves a message's files under the
current folder, at the same path for the same file each time, or in `--to DIR` under their
own names, and prints where each one is. A file already there at the same size is kept, and
a path that would leave the folder is refused; after a failure the others are still tried,
and it exits 1.

`message targets` lists where `send_message` reaches people, and `message agents` where
`message_agent` reaches: the user's bots by `@handle`, then the conversations this one started,
the one that started it, and the rest grouped by workspace, latest active first. Conversations
come 20 to a page; the last line says how to get the next. Both answer for the turn that runs
them.

`drive` is the server-held file tree: paths like `research/nvda/thesis.md`, `put -`
reads stdin, and `put` takes a folder too, sending every file under it with its
relative path. Files of any size go in parts, a few at a time, straight to the
Drive's storage (or through the server where the storage cannot be reached), with
memory held to a few parts; a terminal shows progress on stderr. Run the same `put`
again after an interruption and it continues from the parts the Drive holds, and bytes
the Drive already holds are answered at once. `get` downloads by ranges into a
hidden `.NAME.la-part` file beside the target, checks the file's SHA-256, then
renames it into place, so `--force` replaces a link at the target rather than
writing through it; run it again to continue an interrupted download. A partial
file or its state that is a link, or not a plain file of your own, is started
over rather than reused, and a file the Drive names `..` or with control
characters needs `-o FILE`. `rm` moves to
a trash kept 14 days (`drive trash restore` undoes it, emptying it is done only in the
app), and `put --new` or `--if-match SHA256` exit 5 rather than overwrite a file that
is there or has changed (the hash is `sha256` in `drive ls --json`). `--rev N` reads
an older version. A file keeps one earlier copy, for 7 days after a save (none when the
file is 100 MiB or more), and `undo` puts it back as a new version; `history` shows it with
the day it goes. A memo is a file marked with `memo mark`, in any format: it keeps every
version, with who made it and why, and `record` lists them with the status and mark
changes. A memo takes a status (`draft` or `final`, which pins the current version) and
tickers with `memo set`; `memos` lists every memo in the Drive; `memo unmark` keeps the
versions already made. An agent changes a memo inside a check-out: `checkout <path> '<what you are changing and why>'`
before editing, kept as the reason of every version made under it (single quotes, so the
shell leaves `$` alone; a reason that starts with a dash goes after `--`). The check-out
covers the conversation's later edits to that memo and ends by itself an hour after it goes
quiet. `checkout <path> --continue` carries on with the conversation's earlier change, and
`checkin <path> ['<reason>']` ends the change and can reword its reason for all its versions,
for a finished change that deserves a more exact reason than it started with. A save without a check-out is refused (exit 5)
with the commands to run. `record` shows a change's versions as one entry. The reason is
cut to 500 characters. Every `drive` command works in the personal space unless `--space` names another: a space's
folder name (`personal`, `org` or `team-<slug>`, the folders under `.agents/drive/`) or its id.
`drive spaces` lists the spaces you reach, knowledge bases included (marked read-only), with each one's folder, name, kind, bytes used and
room left (`--json` prints every field of each); a team or organization space shares one allowance
with the organization's other spaces. A change made by someone else shows their name, and their agent
as `agent <name> of <person>`; your own read `person` and `agent <name>`. Every `drive` command also takes a path as the agent's computer
shows it, `.agents/drive/<space>/<path>` or a path from `/`, `~/`, `./` or `../` that reaches it, as the Drive path it stands for. A command acts in one space, except `mv` and `cp`, which take two: the source's from `--space` or `<from>`, the destination's from `<to>` written that way or from `--to-space` (the source's when neither is given). `mv` between spaces copies the file into the destination as a new file and puts the original, with its earlier versions, in the source space's trash, and prints the `trash restore` command that brings it back; a memo is still a memo where it lands. `cp` never replaces a file: a name taken at `<to>` exits 5. `<to>` is the file's new path; ending in `/`, or a space's folder alone, it is the folder to put it in under its own name. Elsewhere, paths that name two spaces, or a path in another
space than `--space`, are refused (exit 2), as is a `<to>` in another space than `--to-space`. `history clear` deletes a file's
earlier versions for good and prints the room it freed (`--before N` keeps version N
and later). `usage` shows the space the Drive counts, live files and their earlier
versions, against its allowance (for a team or organization space, this space's bytes and the
organization's spaces together against its allowance), and the trash apart: the trash does not count, and
when it grows past the allowance its oldest items go before their 14 days.

A knowledge base (`kb-org`, `kb-team-<slug>`) is a read-only Drive space: `drive ls`/`cat` read it
at `.agents/drive/<folder>/`, and any `drive` write is refused (exit 3) with a pointer to
`knowledge publish`, the only way in. `publish` copies a Drive path (mount form or `--space`) or a
`--thread` into it; `--update <entry>` publishes the source again over an existing entry. An
`<entry>` is its path as `knowledge ls` shows it, or its id. `ls` marks an entry whose source you
published from has changed; `history` lists an entry's publishes; `unpublish` takes it out.

`WS` is a workspace id, its exact name, or `home`. A turn streams the
agent's words by default; `--wait` prints only the answer, `--detach` returns
once the server names the thread and run, and `--json` prints every event as
a line. `approve` and `reject` answer what the thread is waiting on now, read
from the server, so any machine can answer; `--interrupt` picks one when it
waits on several. An order is answered only in the app. A turn the server
gave up on exits 7 and says how to run it again: `langalpha threads retry` when the
failed run was kept, sending the message again when it never started. A delete asks first at a terminal, and with no one there
needs `--yes`.

Exit codes: 0 ok, 1 error, 2 usage, 3 not signed in or not allowed (401/403),
including a request you declined in the app, 4 not found, 5 conflict, 6 the
turn is waiting for approval, 7 the turn failed or was cancelled.

## Personal MarketView layouts

In the agent's sandbox, `la layouts snapshot file.json --symbol NVDA` renders a private draft with ChartKit and prints its PNG path and a report of pane sizes, candle spacing and clipping. Use `--view user` for windows sent with the turn for the same symbol and timeframe, `--view mobile` or `--view desktop` for presets, or pass `--width`, `--height` and `--theme`. Test a panel click with `--select PANEL:CHOICE`, using a month for `monthly-returns` or a 1-based row number for `similar-periods`, `big-moves`, `drawdowns`, `squeezes`, `opening-range` and custom panels. No layout is published by this command.

`la charts inspect` requests a one-time capture of each chart that was on screen when the message was sent, a single chart or a layout, as the user sees it. It needs that tab to be open and connected. The image travels through a short-lived cache to the agent's chart folder.

`la layouts list` shows saved layouts and private previews. Use `la layouts get ID` for the editable JSON. `la layouts publish file.json --symbol NVDA` returns a private MarketView preview path. To propose a revision, add `--update ID --revision N` using the revision you read. To refine a pending preview, use `--replace-preview ID --seen TIME` with the exact `updated_at` from `la layouts get ID --json`. The user saves or discards the preview in MarketView. These commands use a computer token or the local OSS server.

## Past orders

`la orders list` prints the orders the app sent or followed at every brokerage, open ones first, each with what became of it, why it was placed, and the files and trading plan it rested on. `--symbol` keeps one ticker and `--limit` lists more than the first 20. `la orders show ID` prints one in full, by the id the list shows. A file is named with the version the order used, such as `memo v3`. Account numbers and the brokerage's own ids are left out. These commands use a computer token or the local OSS server and place nothing.

## Trading plans

`la trading-plans list` prints the trading plans the user approved, active and paused, with each one's id, its limits and what is left of them. Run by the agent, it lists the ones that hold in its workspace. `--all` adds the ones that ended or were never approved. A plan is approved, paused and stopped only in the app. The command uses a computer token or the local OSS server.

## Inside a computer

The [inside a computer](https://docs.langalpha.ai/cli/inside-a-computer/) page is the user-facing version of this section.

Every computer gets the bundle with its internal packages, a shim on every
agent command's `PATH` answering to both `la` and `langalpha`, and a token of
its own (`lac1.`). Every computer's token follows the same rule. It reaches
all of your computers and Home, since the Chief of Staff manages everything
through `la` and an analyst reads the workspaces and threads its work builds
on. It never adds a computer, answers an approval or an order, stops,
archives or removes its own computer, rewrites a turn, or sends into the
conversation the command runs in or the one that sent that conversation its
current turn (`src/server/dependencies/principal.py`).

Some requests wait for your OK in the LangAlpha app
(`src/server/dependencies/cli_approval/`): deleting a thread, a workspace
or an automation, creating a workspace, removing another computer, and
starting work on a computer other than the one asking. That last one is
sending a message into a thread there, starting a thread in a workspace
there, retrying a turn there, and creating, editing or running an automation
whose turns run there. Home counts as being on the computer that holds it
(your primary), so from any other computer a new thread with no workspace
asks. Reading, cancelling a run, archiving, renaming, and starting or
stopping another computer never ask, and neither does anything else on the
computer asking. Saving a skill folder (`skills save`) never asks on any
computer: it registers what the workspace's folder already holds, and the
answer says at once when the folder is refused and why. A workspace is created without asking when you let the
Chief of Staff create workspaces without asking. The same command sent again
waits on the same request, and a different message asks anew. The command
waits: it prints
`Waiting for your approval in the LangAlpha app (expires in N minutes)…` once and
asks again until you answer, then prints the real result, or exits 3 when you
decline. A request unanswered for 30 minutes stops waiting, as the server
counts it, not the machine's clock, and the command exits 1 having done
nothing; run it again to ask again. At most five requests
wait at once, and a sixth exits 1 with the server's message, as it does when
the server cannot ask right now; run it again shortly. Any other delete from a
computer's token is refused outright and exits 3.

These limits hold where sign-in is on. With sign-in off (oss mode with no
auth configured) the API takes calls with no credentials at all, so anything
on the computer can do what you can.

The shim runs the bundle on the machine's `node`, which needs Node 20 or
later. Sandboxes ship it; on an SSH machine it is whatever the machine has,
and adding one without it warns that the agent will have no CLI there.

Each request carries the command's call id (`LIVEFS_CALL_ID`, sent as
`X-Langalpha-Call`), which the server reads as the thread that ran it. Every
request is recorded with that thread, refused ones included
(`computer_cli_calls`, kept 90 days), and a thread `la` starts, or a message
it sends, is marked as from that thread (`origin: {type: agent, agent: cli}`),
which the app shows as "From another thread". The thread is the command's
own report: another process on the computer could send a sibling's id.

## Building a separate distribution

The stock build uses `sandbox/identity.json`. To make a second install, put a
manifest like this **outside** the source tree. All fields except `aliases`
are required. Omit it or pass `[]` to install only the main command.

```json
{
  "packageName": "quillbox-cli",
  "command": "quillbox",
  "aliases": ["qbx"],
  "displayName": "Quill Box",
  "namespace": "quillbox",
  "defaultServer": "https://api.example.test"
}
```

From the repository root, configure a fresh export once. Configuration
writes the export's npm manifest, package README, identity and shim. Keep
the generated files out of the upstream checkout.

```bash
stage=$(mktemp -d)
git archive HEAD cli | tar -x -C "$stage"
cd "$stage/cli"
node scripts/configure.mjs /absolute/path/to/identity.json
pnpm install --frozen-lockfile
pnpm build
node scripts/check-package.mjs
npm pack
```

For an app build, export the **whole repository** instead (`git archive HEAD`),
run `pnpm install --frozen-lockfile` in the exported `cli/` first, then
`node scripts/configure.mjs /absolute/path/to/identity.json --with-agent`.
This regenerates the web grammar and renders CLI examples under `src/`
and `plugins/`, excluding `AGENTS.md`. In Python strings and docstrings,
wrap each command in backticks, for example `` `la threads list` ``.
In `.md` and `.md.j2` files you can also start a shell line with `la`
or `$ la`. Inspect the rendered examples when adding a new surface.
Build the CLI, web, backend and desktop from that same export.

Existing agent identity, workspace roots, computer token file,
`LANGALPHA_NODE`, chart variables, HTTP headers and token formats stay unchanged.
The backend and desktop copy `dist/la.mjs` and `sandbox/` together.
Rebuild old bundles with `pnpm build` before installing on a computer.
The installer checks the bundle's executable names and namespace.
Use separate computer roots for separate deployments. Start with a fresh
root when changing executable names. An old shim can survive an in-place
update. Jobs reject retired names.

**Before enabling custom commands**, verify that both public replay servers
and automation workers read the CLI identity recorded in checkpoints.
Keep those readers in service during rollback, even when returning to the
stock CLI. If only older readers are available, stop serving affected shares
and pause settlement of affected runs until compatible readers are back.
Older versions can expose private command output or deliver the wrong
automation result.

Choose distinct executable names (lowercase letters, digits and hyphens,
starting with a letter) and a unique namespace (lowercase letters and digits,
starting with a letter). Check the target machines for conflicting commands
and environment variables before reserving names. An alias shares the main
command's sign-ins. The example reads only `QUILLBOX_CLI_URL`, `QUILLBOX_CLI_TOKEN`,
`QUILLBOX_CLI_TOKEN_FILE` and `QUILLBOX_CLI_ALLOW_HTTP` for connection settings.
`QUILLBOX_CLI_NAME` selects a configured spelling for hints only.
Profiles and refresh locks have their own directory. For this example it is
`$XDG_CONFIG_HOME/langalpha/cli/quillbox/` when the config home is absolute,
otherwise `~/.config/langalpha/cli/quillbox/`. Explicit `--server` and `--token`
still win. As in the stock CLI, set the matching URL when supplying a token
directly.

`QUILLBOX_CLI_DEFAULT_SERVER` overrides the manifest at build time.
Use the same environment for the build and package check. The check compares
the embedded identity, including the effective default server.
A distributor owns the endpoint and issuer checks, package metadata,
versioning, registry permissions and release workflow. Use a fresh package
name and HTTPS for releases. The existing tag workflow publishes only the
upstream package. Run the stock suites in the original checkout, then smoke
test the staged package and app with temporary homes before release.

## Releasing

Releases go to npm from `.github/workflows/cli-release.yml`, never from a
laptop. Computers don't install from npm: the backend image builds the CLI
from this folder, so a release only reaches people's own machines.

1. Set `version` in `package.json` and merge it to `main`.
2. Tag that commit `cli-v<version>` and push the tag:
   `git tag cli-v0.1.0 && git push origin cli-v0.1.0`.
3. The workflow refuses a tag that doesn't match `package.json`, then
   typechecks, tests, builds and checks what the package would ship
   (`scripts/check-package.mjs`, which the test workflow runs too).
4. The build sets the hosted service as the default server from the
   repository variable `LANGALPHA_CLI_DEFAULT_SERVER` (`build.mjs` reads it as
   an environment variable and defines `__LA_DEFAULT_SERVER__`); the workflow
   fails when the variable is unset or not an https URL, so a release never
   points at localhost. It then asks that server for the sign-in `login`
   asks for (`scripts/check-default-server.mjs`): the release fails unless it
   names an https issuer and a client and the issuer publishes settings for
   itself with https endpoints, so the hosted service has to serve the CLI routes before a release.
   A build without it, as from source, defaults to a local server.
5. A maintainer approves the `npm` environment's deployment, and the exact
   tarball that was checked is published: a prerelease (`0.2.0-rc.1`) under
   `next`, anything else under `latest`.

npm trusts the workflow by name, so no npm token is stored anywhere. That
trust is set on npmjs.com, under the package's trusted publishers: GitHub
Actions, repository `ginlix-ai/LangAlpha`, workflow `cli-release.yml`,
environment `npm`, with `npm publish` allowed.
