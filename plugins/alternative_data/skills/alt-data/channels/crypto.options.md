---
channel: crypto.options
summary: Crypto options open interest, volume, put/call ratio and max pain by exchange for BTC, ETH, SOL · $0.012
aliases: [options, crypto options, put/call, put call ratio, max pain, options open interest, OI, Deribit, CME, 期权, 期权持仓, 最大痛点]
inputs:
  symbol: {type: string, required: true, enum: [BTC, ETH, SOL, XRP, BNB, DOGE, ADA, AVAX]}
fields: [exchange, symbol, open_interest, volume_24h, put_call_ratio, max_pain_price, updated_at, project_id]
---
Options positioning on a major token: where open interest sits, put/call skew and the max-pain strike.

- One row per venue plus an `exchange: "All"` total. `put_call_ratio` and `max_pain_price` are null on All and CME; Deribit, Bybit, Binance and OKX report them.
- A current snapshot: no history, expiries or strikes.
- `open_interest` and `volume_24h` are USD; `updated_at` is epoch seconds. `project_id` is the token's id for crypto.token-unlocks and crypto.defi-metrics.

Inputs: {"symbol": "BTC"}

Sample:
{"exchange": "Deribit", "symbol": "BTC", "open_interest": 24133955700.6826, "volume_24h": 2071490645.6844, "put_call_ratio": 0.8031988050971334, "max_pain_price": 50000, "updated_at": 1797528686, "project_id": "25c6612a-395c-4974-94eb-3b5f9f4b2ed7"}

Checked 2026-12-17: 1 of 1 runs usable · 1.6 s · updated 0.3 h before the call · $0.012 a call.
