---
channel: crypto.token-unlocks
summary: Token unlock schedule by symbol or project id, with each unlock's amount, % of supply and recipient groups · $0.012
aliases: [token unlocks, unlock schedule, vesting, tokenomics, supply overhang, circulating supply, cliff, ARB, OP, 代币解锁, 解锁, 代币经济学]
inputs:
  symbol: {type: string}
  id: {type: string}
  from: {type: string}
  to: {type: string}
fields: [timestamp, unlock_amount, unlocked_percentage_of_total_supply, total_supply, allocations]
---
Supply overhang ahead of an unlock: how much of a token is released, when, and to whom.

- Send `symbol` (`ARB`) or `id`, a project UUID (`project_id` from crypto.futures, crypto.options or crypto.etf-flows); `id` wins when both are set.
- Without `from`/`to` only the current calendar month comes back (one row in the probe). Set them, Unix seconds or `YYYY-MM-DD`, for the schedule ahead. An unknown token is a 404.
- Each row is one unlock: `unlock_amount` is the tokens released at `timestamp` (ARB: 92.6M each month), not a running total, so sum rows for a window. Rows can be missing: a December to March ARB window skipped January.
- `timestamp` is epoch seconds. `unlocked_percentage_of_total_supply` is that unlock as a percent of `total_supply` (0.93 is 0.93%). `allocations` is a list of `{name, amount}` splitting `unlock_amount` by recipient group.

Inputs: {"symbol": "ARB", "from": "2026-12-07", "to": "2027-03-17"}

Sample:
{"timestamp": 1797379200, "unlock_amount": 92645833, "unlocked_percentage_of_total_supply": 0.92645833, "total_supply": 10000000000, "allocations": [{"name": "Team, Future Team + Advisors", "amount": 56125000}, {"name": "Investors", "amount": 36520833}]}

Checked 2026-12-17: 1 of 1 runs usable · 2.7 s · newest point 28 h old · $0.012 a call.
