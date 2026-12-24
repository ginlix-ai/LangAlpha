# alternative-data

Signals from outside the market tape: Monid's social sentiment and alternative
data channels, and general web scraping.

## `monid` is a loopback HTTP server, not a subprocess

It points at the Monid adapter (`python -m src.server.monid_adapter`) on
`127.0.0.1:7782`, and every call goes through the egress relay, which attaches
the deployment's `MONID_API_KEY` and charges the user per run. The adapter holds
no key. A channel runs only with both its card,
`skills/alt-data/channels/<id>.md`, which the agent reads, and its wiring,
`wiring/<id>.yaml`, which only the server reads. The wiring sits outside
`skills/`, so it never reaches the agent's computer.

## `scrape` is ours rather than `scrapling mcp`

It imports `scrapling` as a library and runs under either `mcp` SDK era. The
package's own `scrapling mcp` entrypoint is pinned to `mcp` 1.x and cannot
start from a 2.x environment, which is the failure this server exists to
avoid.
