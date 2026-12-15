# Desk pack: the trader's board of open plans

Every trade plan the agent writes with entries, stops and targets is recorded
here in structure through the `TrackPlan` tool, and shown on the Desk page
(`/desk`) against the live price until its window closes. A newer plan on the
same market replaces the open one.

- **Server** (`packs/desk/`): the `desk_plans` table (migrations `0001`,
  `0002`), routes under `/api/v1/desk/*`, the `TrackPlan` tool and its routing
  line. `plans.py` refuses levels that contradict their own side and computes
  every R from the middle of the entry zone.
- **Web** (`web/packs/desk/`): the Desk page, a card under each `TrackPlan`
  call in the chat, and the trader wording of the composer placeholder.
- **Live prices** come from the market-data snapshot route by `quote_symbol`,
  which must quote the plan's own venue. A plan without one shows its levels
  with no price, never another market's.
- **What a state means**: the Desk sees prices, not fills. `reference_price`,
  the price the plan was written at, tells an entry the price has yet to reach
  from one it has passed (`web/packs/desk/levels.ts`).

## Turn it on

```yaml
# config.<env>.yaml
pack_roots: [packs]
packs: [finance, desk]
```

```bash
APP_ENV=<env> uv run python -m src.packs.migrate upgrade
```

Web: `VITE_PACK_ROOTS=src/packs,packs`, `VITE_PACKS=finance,desk`, and
`VITE_OPENING=/desk` to open the app on the Desk. The Desk reads prices from
finance's market-data route, so it runs beside finance.
