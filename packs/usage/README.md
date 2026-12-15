# usage

A person's own spend, for a deployment without the hosted account portal.

- **Server** (`packs/usage/`): `GET /api/v1/usage?days=7|30|90|0` (0 is all
  time). Reads `conversation_usages`, which the server writes for every turn,
  scoped to the signed-in user: totals, a daily series in the user's timezone,
  and breakdowns by model, workspace and tool/service. Owns no table.
- **Web** (`web/packs/usage/`): a **Usage** section in Settings → Account, also
  opened from the account menu (`ShellPart.accountMenu`).

Cost is the server's estimate at each model's list price (`token_usage.total_cost`,
USD); the provider's bill is the record.

## Enable

- Server: add `usage` to `packs` in `config.dev.yaml` (or the deployment's
  config), with `packs` among `pack_roots`.
- Web: add `usage` to `VITE_PACKS` (with `packs` in `VITE_PACK_ROOTS`) and rebuild.

On a hosted build that runs the account portal, leave it off: the portal's own
usage page covers it.
