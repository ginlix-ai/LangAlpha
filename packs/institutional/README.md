# Institutional pack: Goldman Sachs Marquee, J.P. Morgan DataQuery and Bloomberg

Two data connectors for institutional sources, opt-in as a pack. Each follows
the platform's pattern for where its data lives:

| Server | Source | What it is | Where it runs |
|---|---|---|---|
| `gs_marquee` | Marquee REST API (developer.gs.com), OAuth client credentials | `plugins/goldman_sachs_marquee/marquee_mcp_server.py`, a data server like `price_data` | On the computer, launched by the platform |
| `jpm_dataquery` | J.P. Morgan DataQuery (the data behind J.P. Morgan Markets), OAuth client credentials | J.P. Morgan's own hosted MCP server, `api-dataquery.jpmchase.com/research/dataquery-authe/v2/mcp` | At J.P. Morgan; the relay signs each call in |
| `bloomberg` | Bloomberg API (`blpapi`): Terminal Desktop API, Server API or B-PIPE | `bloomberg_bridge/blp_bridge.py`, reached as a remote server | Where the Bloomberg API answers (for a Terminal, the Terminal's own PC), behind the egress relay |

Marquee is an internet API, so its server is staged into the sandbox and runs
there like the market-data servers, with the same shared runtime (`_bootstrap`,
the response envelope, the output schemas) and the contract in
`mcp_servers/AGENT_CONTRACT.md`. Bloomberg's API answers only beside a Terminal
or inside a firm's network, so its server runs there and only the backend's
relay dials it: neither its address nor its token reaches a computer.

## Turn the pack on

In the overlay for your `APP_ENV` (gitignored `config.<env>.yaml`), or in
`config.yaml` itself, then restart the backend:

```yaml
# lists replace, so restate the whole list
pack_roots: [packs]
packs: [finance, institutional]
```

A server whose credentials are not set answers every call with
`client_unavailable` (Marquee) or drops out at startup (Bloomberg). To leave one
out altogether:

```yaml
# agent_config.<env>.yaml
mcp:
  servers:
    - name: bloomberg
      enabled: false
```

## Goldman Sachs Marquee

1. Register an application at developer.gs.com. Its read scopes are enough
   (`read_financial_data`, `read_product_data`, `read_content`). Every user of
   the deployment shares the application's entitlements.
2. `.env`: `GS_MARQUEE_CLIENT_ID` and `GS_MARQUEE_CLIENT_SECRET`.

Each person can bring their own instead: the same two names in their vault
(Settings → Vault) win over the deployment's, so on a deployment many people
share, each reads Marquee under their own firm's entitlement. The vault also
reaches a computer made before the deployment set its keys.

The deployment's keys reach the server through `mcp.json`'s `env`, as
`FMP_API_KEY` reaches `price_data`, so code on a computer can read them. Where
that matters:
- **Daytona or E2B:** declare them as a platform secret (`PlatformSecretDefinition`
  in `agent_config.yaml`) for `idfs.gs.com`. The server sends them as one Basic
  `Authorization` header, so the sandbox holds a placeholder that is swapped for
  the real value on the way out.
- **An SSH computer:** it is sent no vendor key unless `sandbox.ssh.trusted_host`
  is set.

### Tools

| Tool | What it does |
|---|---|
| `search_datasets` | catalog search that returns only datasets this app may read, each with its keys and value fields |
| `describe_dataset` | fields with units, the values each key takes (assets labelled with their Bloomberg id), the latest date |
| `query_dataset` | a read filtered by any key: a range, or `latest=True` for the newest row of each key; capped, ascending, labelled |
| `resolve_assets` | Bloomberg ids, tickers or RICs to Marquee asset ids |
| `get_basket_constituents` | members of a GS basket or index (third-party index members are refused) |
| `search_research_widgets` | the questions Goldman's analysts chart in MarketView, with the datasets behind each |
| `list_research_content` | Goldman's published content from Content Services (GS Publishing, `api.gspublishing.com`) between two dates |

The `goldman-marquee` skill (`plugins/goldman_sachs_marquee/skills/`) maps
questions to datasets and has the agent read in code, so rows stay in the
sandbox and only the numbers an answer uses reach the model. The server's
instruction points the agent to it. Its dataset map was checked against one
app's entitlements; `search_datasets` is the live answer for yours.

Content Services is served by GS Publishing (`api.gspublishing.com`), on the
same OAuth token, and needs its own entitlement: the `read_content` scope
alone is not enough. GS Publishing accepts an unentitled app's token and
answers every read 403, which the tool reports as `auth_failed`. Its records
pass through as Goldman sends them until a live read shows their shape.

Catalog and entitlement answers are cached for six hours per server process.
Errors follow the contract: a dataset the app may not read is `auth_failed`,
unset credentials `client_unavailable`.

## Many people on one deployment

The platform keeps every person's data, computers and vault apart; what a
connector's licence allows is the operator's to match:

- **Marquee** reads each person's own keys from their vault first. On a shared
  deployment leave `GS_MARQUEE_CLIENT_ID`/`_SECRET` out of `.env`, so no one
  reads under a firm's entitlement that isn't theirs.
- **J.P. Morgan DataQuery and Bloomberg** sign in with the deployment's
  credentials, which are a firm's licence. Offer them only to the people it
  covers, with an `audience` (everyone else gets none of the server's tools,
  prompt text or skills, and the relay refuses their calls):

  ```yaml
  # agent_config.<env>.yaml
  mcp:
    servers:
      - name: jpm_dataquery
        audience:
          users: ["<user id>", "<user id>"]
      - name: bloomberg
        audience:
          users: ["<the Terminal's user>"]
  ```

  A firm that wants its data and its licences kept wholly apart runs a
  deployment of its own (`deploy/k8s/`), with its credentials in that
  deployment's environment.

## J.P. Morgan DataQuery

J.P. Morgan hosts a DataQuery MCP server of its own, so nothing of ours runs:
the bundle points at it, and the pack's `jpm_dataquery` credential kind signs
every relayed call in. It buys an access token from J.P. Morgan's sign-in
(`authe.jpmorgan.com`, client credentials, the DataQuery audience) with the
deployment's client, keeps it until five minutes before it expires, and sends
it as the call's `Authorization`. The client secret stays in the backend.

1. Get a DataQuery API client (client ID and secret) from J.P. Morgan, through
   your J.P. Morgan Markets or DataQuery contact.
2. `.env`: `JPM_DATAQUERY_CLIENT_ID` and `JPM_DATAQUERY_CLIENT_SECRET`, and
   `EGRESS_RELAY_SECRET` (the relay carries the calls). Set
   `JPM_DATAQUERY_AUD` only when J.P. Morgan provisioned your client with an
   audience other than the production DataQuery one.
3. Restart the backend.

Unset, the server is turned off at startup with one line naming what is
missing. The tools are J.P. Morgan's, discovered from their server; the
`jpm-dataquery` skill teaches the workflow (search first, group ids, `DB(...)`
expressions, relative dates) rather than tool names.

## Bloomberg

The relay needs two settings:
- `.env`: `EGRESS_RELAY_SECRET` (`openssl rand -hex 32`); without it the
  server is turned off at startup with a log line saying so.
- `agent_config.<env>.yaml`: the bridge's address under `mcp.private_networks`
  (for example `192.168.1.20/32`, or `127.0.0.1/32` for a bridge on the
  backend's host). The relay dials a listed address over plain http, any other
  over https only, and refuses private and CGNAT (Tailscale) ranges it does not
  list.

The bridge needs `uv` and network access to Bloomberg's package index; the
script pins its own dependencies (`blpapi`, `mcp`, `uvicorn`).

### A Bloomberg Terminal (Desktop API)

The Desktop API answers only on the PC running a signed-in Terminal
(`localhost:8194`), and that is Windows. The app's own-computer support
covers Linux and macOS, so the bridge runs on the Terminal PC and the backend
reaches it over the network:

```powershell
# on the Terminal PC, with the Terminal signed in
$env:BLOOMBERG_BRIDGE_TOKEN = "<random, 32+ characters>"
uv run blp_bridge.py --host 0.0.0.0 --port 8765
```

Then, on the backend:
- `.env`: `BLOOMBERG_MCP_URL=http://<terminal-pc>:8765/mcp` and
  `BLOOMBERG_MCP_TOKEN=<the same token>`;
- list the PC's address in `mcp.private_networks`.

Across networks, put the bridge behind an https tunnel instead, or list the
tunnel's private address.

**Licensing.** Data from the Desktop API is licensed to the Terminal's user,
for use on that Terminal. Serving it to a backend, to other users, or to a
hosted model provider can fall outside those terms. Confirm with your
Bloomberg representative before turning this on for anyone but that user.
For a shared or production deployment, use a Server API or B-PIPE
entitlement, or Bloomberg's hosted Enterprise MCP (below).

### A Server API or B-PIPE

Run the same bridge anywhere that reaches it, on any OS:

```bash
BLOOMBERG_BRIDGE_TOKEN=... uv run blp_bridge.py --host 0.0.0.0 \
  --blp-host bpipe.example.internal --blp-port 8194 --app-name "<your app>"
```

### Bloomberg's hosted Enterprise MCP

Bloomberg offers a hosted MCP for Data License Plus clients. If yours accepts
a bearer token, set `BLOOMBERG_MCP_URL` and `BLOOMBERG_MCP_TOKEN` to its
address and token and skip the bridge. If it uses an OAuth sign-in instead,
add it per user on the Plugins page as a remote server.

### Tools

| Tool | Bloomberg equivalent |
|---|---|
| `reference_data` | BDP, with overrides |
| `historical_data` | BDH, daily to yearly |
| `bulk_data` | BDS (index members, dividend history, holders) |
| `intraday_bars` | IntradayBarRequest |
| `search_securities` | the instruments service, for the spelling with yellow key |

The bridge caps each call at 100 securities, 50 fields and 10,000 rows. A
history cut at the row cap keeps the newest rows and says `truncated`.
