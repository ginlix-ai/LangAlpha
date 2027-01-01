# Sample pack

`example/` is a pack kept outside `src/packs` to copy from: a reading list the
agent adds pages to and the user reads. It shows each place a pack reaches:

- `pack.py`: the pack, with its routes, what it keeps of a user and its file
  in the profile folder.
- `agent.py`: the tool and its word, `reading`, which a bot's tool settings
  and a custom subagent switch it with (a bundled server that names the word
  in its `plugin.json` block, `"tool_word": "reading"`, goes off with it), a
  line of prompt guidance in a slot
  (`prompts/slots/`), the agent's focus, the plugin bundle it ships, the
  outbox records it takes, and a Python wheel the skill normalizes addresses
  with (`rfc3986`, pinned with its digest), which every Docker, Daytona and
  E2B computer installs through the toolset.
- `plugins/example_reading/`: that bundle, a skill. A bundle in a pack's own
  `plugins/` folder is the pack's, and the pack's agent part names it.
- `reading_list.py`: rows in the server's LangGraph store, so the pack needs
  no table or migration (a pack that needs tables keeps their migrations in
  its own folder: `src/packs/MIGRATIONS.md`). Each add or delete tells the
  user's open tabs with the pack's own feed event,
  `example.reading_list_changed`.
- `routes.py`: the list's routes. An add past the list's limit is refused
  with the pack's own code, `example.list_full`.
- `notes.py`: a file of the user's kept with a page as it was at that moment,
  a workspace's or the Drive's, through `src/server/pack_api/files.py`. A copy
  of a file others share opens only while the user still reaches the original.
- `found_pages.py`: a kind of record a job's code publishes to its outbox,
  `example_page`, a page a script found for the list
  (`job_outbox.publish("example_page", {...})`). The agent part's
  `job_outbox` maps the kind to what reads the records back after the call's
  result, and the server part's `command_outbox` to what puts them in the
  report of a command that ran past its call (a `StagedReport`, since it
  stores nothing). The base hands the pack the records of its kind alone,
  beside finance's chart layers or any other pack's kinds.
- `credential.py`: a credential kind, `example_reader`, which an operator's
  built-in MCP server names in its `auth` to have the egress relay send each
  user's own token on every call. It lends a token for listing the server's
  tools, or leaves the server awaiting one, marks a token refused when the
  service says so inside a normal answer or answers a plain 401 (once the
  relay's own probe with that token is refused too), and then refuses that
  user's next call with how they renew it. `reader_store.py` keeps the
  tokens in a file at `EXAMPLE_READER_STORE` (a real kind reads its table on
  every call), and stores one from the command line. A server naming the kind where the pack
  does not run stops the config load.
- `tenant.py`: an argument source, `example_tenant`, which the same server
  names in its `host_arguments` (`{tenant: example_tenant}`) to have the relay
  write each user's own tenant into every call's `tenant` argument. The model
  never sees the parameter, and a user in no tenant is refused before
  anything is dialled. The tenant is kept on the user's row in the same file,
  put there from the command line.
- `audience.py`: an audience source, `example_roles`, which the same server
  names as its audience's `role_source`
  (`audience: {roles: [reader], role_source: example_roles}`) to be offered
  only to users holding the `reader` role. A user without it has no tool,
  wrapper or doc for the server, and the relay refuses their calls to it. The
  roles are kept on the user's row in the same file, given and taken from the
  command line (`main` in `audience.py`, whose docstring has the command),
  which bumps the user's MCP config version so the change reaches their next
  turn.
- `caller.py`: a caller value, `example_tenant_name`, which the same server
  names in its `identity_headers` (`{X-Reader-Tenant: example_tenant_name}`,
  beside the base's `{X-Caller-Id: user_id}`) to have the relay tell the
  service, under that header, which tenant each request is for. Nothing the
  computer or the config sends reaches the service under that name. A user
  in no tenant (None) goes without the header; a tenant name a header cannot
  carry refuses the call, as a store that cannot be read does.
- `accounts.py`: accounts the operator enrolls, from the command line
  (`main`, whose docstring has the command), through
  `src/server/pack_api/users.py`: a reader given a login at the sign-in
  server that is not their mailbox, written under the address their tenant
  knows them by. The pack declares the provider those accounts record,
  `example_enrolled` (`auth_providers` in `pack.py`; a pack's providers are
  `<pack>_<word>`), so a sign-in leaves that address alone, also while the
  pack is left out of `packs`. It writes a new account, one it enrolled
  before, or a stub with no provider and no email, and fills in a name and
  picture where the account has none. It refuses, writing nothing, an
  account that records another provider (one that has signed in already
  records the sign-in server's) and one that records none but holds an
  address. Enroll only once every backend runs the pack: a backend that does
  not know its provider replaces the address at the reader's next sign-in,
  and a rollback to a build without the pack hands those accounts back to
  the sign-in's address.

A pack's tests read what the relay would do through
`src/server/pack_api/relay.py`: the headers a call carries (`wire_headers`),
the arguments it forwards (`filled_arguments`), and whether a user is
offered a server (`admits`).

A pack imports the server only through `src/server/pack_api/`, the harness
only through its public modules (`PUBLIC_MODULES` in `src/harness/__init__.py`)
and no other pack; `tests/unit/test_layer_boundaries.py` holds this sample to
that. `src/packs/CONTRACT.txt` lists everything those surfaces offer.

The web side of the sample is `web/examples/packs/example/`: its page and nav
item, the same list as a tab of Plugins → Brokerages (`slots/plugins.ts`), its
sign-in method, its words for a refusal and its progress card in a chat.

## Running it

The server finds the pack where `config.yaml` names its root and runs it where
the pack list names it:

```yaml
pack_roots:
  - examples/packs
packs:
  - example
```

The web build takes the same two as `VITE_PACK_ROOTS`, folders under `web/`
(`src/packs,examples/packs`), and `VITE_PACKS` (`example`).
`cd web && pnpm build:example` builds the app with the sample pack alone, into
`web/dist-example/`.

A root must be inside the backend image to be found there: the image copies
`src/`, `plugins/` and the folders `deploy/Dockerfile.backend` lists, so a
deployment with a root of its own adds it to the image.

Its tests run with the root and the pack named:

```bash
LANGALPHA_TEST_PACK_ROOTS=examples/packs LANGALPHA_TEST_PACKS=example \
  uv run pytest tests/unit/packs/example
```
