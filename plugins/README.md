# Bundled plugins

Every directory here is an [Agent Plugins 1.0.0](https://agent-plugins.org)
package, the same format a user uploads on the Plugins page. These ship inside
the app: nothing fetches them, they take none of a user's plugin slots, and
uninstall has nothing to remove. Together they are where the built-in MCP
servers and skills live, and the loader reads this directory at startup rather
than a list in `agent_config.yaml`.

```
<bundle>/
  plugin.json   identity, plus our extension block
  mcp.json      the servers, portable
  <name>_mcp_server.py   an entry point this bundle owns
  skills/       one directory per skill, each with a SKILL.md
  README.md     only when there is something non-obvious to say
```

A bundle carries its own files. The servers `mcp.json` names sit next to it,
and the skills it owns are the directories under its `skills/` -- the same
layout an uploaded package arrives in, so nothing about reading one depends on
whether it shipped in the image.

A bundle belongs to the base unless a pack's agent part names it
(`src/packs/<name>/agent.py`). A deployment that does not run a pack loads
none of its bundles and none of its skills, wherever their folders sit, so no
server, skill or Plugins page row of it appears. A pack may also keep its
bundles in a `plugins/` folder of its own, read beside this one
(`examples/packs/example/plugins/` is the sample's). Every bundle there is
the pack's, and its agent part names each one. No two folders hold a bundle
of one name.

## What goes where

`mcp.json` is the portable half and it is closed: `additionalProperties: false`
on the document, on each server, and on each transport variant. Only
`type`, `command`, `args`, `env`, `cwd` (stdio) or `type`, `url`, `headers`
(remote) are legal there.

Everything else goes in `plugin.json` under `extensions["ai.langalpha"]`, the
one extension point the format defines. Strip that block and what is left
still installs into any Agent Plugins host, which is why the extras live there
instead of bending `mcp.json`:

```json
"extensions": {
  "ai.langalpha": {
    "servers": {
      "<mcp.json key>": {
        "description": "one line, shown in the UI and the prompt",
        "instruction": "when and how the agent should reach for it",
        "tool_exposure_mode": "summary | compact | detailed",
        "vault_blueprints": [{ "name": "...", "label": "...", "regex": "..." }],
        "icon": "brand.example.com",
        "tool_word": "web"
      }
    },
    "secrets": [
      {
        "name": "VENDOR_API_KEY",
        "label": "Vendor API key",
        "bind": [
          { "server": "<mcp.json key>", "header": "Authorization", "prefix": "Bearer " }
        ]
      }
    ],
    "icon": "vendor.example.com"
  }
}
```

- **`servers`** is keyed by the `mcp.json` entry key. `description` and
  `instruction` reach the agent's prompt, so they are worth writing carefully;
  `tool_exposure_mode` sets how much the agent sees up front. `summary` shows
  the tool count. [`compact`](#compact-tool-discovery) lists Python signatures with
  defaults, collection types and choices derived from the wrapper schemas.
  A shared `x-compact-note` on all of a bundled server's input schemas
  adds one line for the servers that share it. The four bundled market
  servers use it for [result units](../mcp_servers/AGENT_CONTRACT.md#result-units).
  `detailed` includes parameter types, return types and tool descriptions.
  Full docs stay available in every mode. User and organization servers fall
  back to counts above 25 tools or 8,000 characters per listing.
  A server's `icon` is for one whose brand is not
  the package's, and takes the same values as the package's below. An
  uploaded plugin may declare `description`, `instruction`,
  `tool_exposure_mode` and `icon` too; `vault_blueprints` is read here only,
  because a user plugin declares its credentials through the namespace's
  `secrets[]`, which also says where each one binds.
  `"tool_word"`, read here only, names the tool word (`web`, `code`,
  `shell`, or one a pack's agent part defines, such as finance's
  `market_data`) a bot's tool settings switch the server off with, beside
  that word's own tools: a turn with the word off reaches the server neither
  from code, a subagent nor a direct tool, and a skill whose `needs_servers`
  names it is withheld. A word only a pack that does not run defines is
  ignored; one nothing defines leaves the server out, logged as an error.
  `"listed_together": true`, read here only, lets the backend read a stdio
  server's tools at startup from one process that imports every server that
  says so, instead of launching each. Say it only of a script that keeps its
  server in a module-level `mcp`, runs it under `if __name__ == "__main__":`,
  and lists the same tools there as alone; one that crashes or hangs there is
  launched on its own instead.
  `"concurrent_calls": 8`, read here only, lets the computer's client have
  that many calls open at once on a stdio server (1 to 16, 1 when left out),
  so code that fetches in threads and parallel subagents don't wait in line.
  Say it only of a server whose tools are all `async def`, never block the
  loop and only read: a call still open when the server dies fails with it.
  `"save_results": true`, never read from an uploaded plugin, keeps a copy of
  every successful reply the server gives the agent's code (an error reply
  is not kept), for a server whose calls cost money: a script that dies after
  the call leaves the reply on disk, and the agent reads it back rather than
  paying again. The computer's client writes
  `{"server", "tool", "arguments", "saved_at", "result"}` as JSON to
  `<server>/<UTC time>-<tool>-<argument hash>.json` in the calling thread's
  folder, `.agents/tool_results/<thread>/` in the workspace (the command's
  `LANGALPHA_TOOL_RESULTS_DIR`), keeps that server's newest 200 there, and
  adds the file's workspace-relative path to a reply that is an object as
  `saved_to`. In a shared workspace the app shows the copies only to the
  people who can open that thread. A copy that cannot be written costs a line on stderr,
  never the reply. Calls made as direct tool calls rather than from code are
  not kept. Say where the copies are in the server's `instruction` or the
  skill that documents the tool, so the agent looks there.
- **`secrets`** declares each credential an uploaded plugin needs, with the
  vault blueprint fields plus `bind`: where the secret lands. A bind names
  the `mcp.json` key and exactly one of `env` (stdio servers) or `header`
  (remote servers), and may carry a `prefix`, literal text written before the
  secret: the bind above sends `Authorization: Bearer <key>`. A prefix is 1-64
  printable ASCII characters with no `$`. The portable `mcp.json` stays free of
  credentials either way; the reference is written only into the installed
  server.
- **`skills`** describes skills the bundle carries, keyed by directory name.
  `"needs_servers": ["search", "files"]` requires both named built-in MCP
  servers, which may come from other bundles. Omit the field to require all
  servers in this bundle. Use `"needs_servers": []` for instructions that
  need none. An unavailable server or malformed list withholds the skill.
  `"needs_own_data": true` marks one whose work is the user's own data (their
  profile, portfolio, dashboard or vault), which a turn in a shared workspace
  cannot read, so those turns are not offered it. `"needs_features":
  ["<feature>", ...]` marks one that teaches a feature some accounts lack
  (keys from `src/config/features.py`): a computer whose owner does not have
  every one of them, resolved as the server resolves that account's features
  and a shared workspace's through its organization, is not given the skill,
  and neither the turn nor the Plugins page lists it. While the owner's
  features cannot be read, the skill stays. A `needs_features` that is not
  such a list withholds the skill from everyone. `"needs_roles": ["<role>",
  ...], "role_source": "<word>"` marks one only people holding at least one
  of those roles get (an admin's how-to): the roles come from the audience
  source a part registers under that word, the same one an MCP server's
  audience uses. While the roles cannot be read the skill is withheld, and
  one naming a word no part registers is withheld from everyone. A declaration for a skill
  directory the bundle does not carry is ignored. Read from a bundle only.
- **`icon`** names the site that owns the plugin's mark, or the `https`
  address of the image itself when no site serves it as an icon. The plugin's
  servers wear it too unless one names its own, here or in the handshake. Ours
  ship their logo with the frontend instead, so a self-host with no outbound
  network still draws them. An uploaded plugin without one shows its
  homepage's mark, or the account's avatar when that homepage is on GitHub.

## Compact tool discovery

Set `tool_exposure_mode` to `compact` and publish choices in each tool's
`inputSchema.properties`. The listing follows the schema returned by
`tools/list` on discovery. It uses the wrapper's Python names and defaults.
The same rules apply to bundled and connected servers.

The registry adds one Python example above the listing. It takes the first
short, validated read-only call from a visible bundled server in compact
mode, in the agent's preferred server order. Declare `readOnlyHint` and
supply [input examples](../mcp_servers/AGENT_CONTRACT.md#examples-for-generated-calls).
If the output schema declares `data` as an array, the example prints its
last three rows alongside the envelope metadata and preserves an error
reply. Otherwise it prints up to 500 characters. Keep server
instructions for constraints such as required date ranges. If no eligible
call exists, the listing omits the example.

- Declare `outputSchema.properties.data` to make compact discovery show the
  result shape. Plain arrays need no hint. Objects show `→ record` or their
  top-level `properties`, for example `→ {titles, authors}`. A two-way
  `anyOf` can show `→ list | {titles, authors}`. Explain which input selects
  the shape in the server instruction. These are possible keys, and a partial
  result can omit a section. Keep record fields in the tool docs. Hints are
  limited to eight short identifiers and 128 characters. Connected servers
  pick them up on the next discovery.
- Use `enum` for a closed set. Up to ten short scalar values appear in full.
  Longer sets show the first three as examples. Put common values first.
  Identical choices for the same argument appear once per server. If the
  choices differ, the listing names the tools they apply to.
- Use `examples` on an open argument. Two or more examples show up to five
  with `e.g.`. One example stays in the generated docs. Short tokens such
  as `1hour` and `en-US` work best. Long or complex values stay out of the
  listing.
- To narrow an enum based on one other argument, add `x-enum-by` to the
  dependent property. Use the sibling's wire name and map its string values
  to subsets of the full enum. Unlisted cases keep the full set. This
  extension guides discovery. The server still validates the combination.

```json
{
  "type": "object",
  "properties": {
    "format": {"type": "string", "enum": ["png", "svg"]},
    "scale": {
      "type": "integer",
      "enum": [1, 2, 3],
      "default": 1,
      "x-enum-by": {"format": {"svg": [1]}}
    }
  },
  "required": ["format"]
}
```

A tool named `export_image` with this schema appears as

```text
- export_image(format, scale=1)
  format: png|svg
  scale: 1|2|3
  export_image.scale when format=svg: 1
```

A bundled server can put one shared result convention in `x-compact-note`
at the root of every input schema. The prompt groups identical notes across
servers in all exposure modes. User and organization servers cannot supply
these notes.

## Writing a skill

A skill is prompt surface, as a tool's docstring is (`src/tools/AGENTS.md`).
Its `description` is read on every turn, its `SKILL.md` once the skill is
loaded, and a file under `references/` when `SKILL.md` points the agent at it.

A shipped skill is also registered: a `SkillDefinition` in
`src/harness/agent/middleware/skills/registry.py` for a base bundle, or in the
pack's agent part for a pack's, with the frontmatter `description` copied
verbatim. Without one the Skills and Plugins pages never list it, and the agent
reads it among the account's own skills as user-supplied text.

- **Every sentence changes what the agent does**: which skill it picks, what
  it builds, or what it does with a result. One the model would follow anyway
  is cut whole, not trimmed.
- **The description selects.** It says what the skill makes and names the
  requests that mean it, one phrase per case.
- **One home per fact.** What a reference file owns, `SKILL.md` points at
  rather than repeats, and a fact about one tool stays in that tool's
  description. A fact told twice is two places to change and reads as twice
  as important as it is.
- **Facts are stated outright; steps are for an order that matters.** What the
  agent cannot work out by looking (a path the platform follows, a cap, what
  happens to the output after the turn) goes in plainly, with its reason.
- **Describe a control, never quote its label.** The label is translated, and
  an agent that repeats the English one sends a reader in another language
  looking for words that are not on their screen.
- **Routing goes one way.** A skill may name the cheaper skill it gets
  mistaken for. The cheaper one says where it stops and names no others; the
  descriptions do that routing.
- **A code sample runs.** Parse each one before it ships; the agent copies it.

## Adding a server to a bundle

Declare it in the bundle's `mcp.json`, describe it under `servers`, and
restart. `${VAR}` in a bundle's `args`, `env`, `url` or `headers` expands from
the process environment, so credentials stay in `.env`.

Servers we own live in the bundle that declares them and launch with
`uv run python`, from the shared environment; the runtime several of them share
-- `_bootstrap`, the response envelope, the output schemas -- stays in
`mcp_servers/`. Anything we do not own must launch isolated instead
(`uvx --from '<package>==<version>'`, or `npx <package>@<version>`): the shared
environment pins the `mcp` SDK, and a third-party server born under one major
dies on the next. Ours import through `_bootstrap` and survive it.

## If you are self-hosting

Three places to put a server, with three different lifetimes.

**A bundle of your own.** A new directory here is read exactly like ours:
several servers, descriptions, exposure modes, vault blueprints and an icon in
one package, with its skills as directories under `skills/`. `./plugins` is
bind-mounted in `docker-compose.yml`, so adding one is a restart rather than a
rebuild.

**`mcp.servers` in `agent_config.yaml`.** One server, no packaging. This is
also where you change something we ship. A name a bundle already declares is an
override, not a collision: the keys you write are laid over the shipped server
and every key you leave out keeps its shipped value.

```yaml
servers:
  - name: "price_data"
    enabled: false
```

Two lines, and the subprocess never launches. Nothing else about the server has
to be restated, and the same shape retunes one field:
`tool_exposure_mode: "detailed"` on its own leaves the command and the
description alone. Override here rather than by editing a manifest, so the next
`git pull` cannot take the choice back.

**The Plugins page.** Upload a package, or install from a public git URL. These
land as per-user rows in the database, apply without a restart, and are the only
one of the three that needs no filesystem access to the host. A repository with
no `plugin.json` installs too when it holds skills: every folder with a
`SKILL.md` becomes one skill of a plugin named after the folder or repository
the link points at (or after the skill, when there is only one).

**The Discover tab** lists a curated catalog, the marketplace repository
`PLUGIN_MARKETPLACE_URL` names, and installs an entry through the same path as
a pasted URL. With the variable unset the tab is off, and nothing on the page
points to it. Each entry's `coverage` (asset classes, the regions each one
covers, and the kinds of data) drives the tab's market filters; the catalog
ships the vocabulary in `schemas/coverage.json`, labels included, so a new
region needs no release here. An entry's `icon` names the site whose mark it
shows, or the `https` address of the image when the site serves none to a
fetch; one without it shows the avatar of the GitHub account its publisher URL
or homepage points at. A private catalog also needs `PLUGIN_MARKETPLACE_TOKEN`
(see `.env.example`).
