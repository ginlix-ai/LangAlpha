---
channel: crypto.onchain-indicator
summary: Daily BTC or ETH on-chain indicators such as MVRV, SOPR, NUPL, NVT, Puell, exchange flows · $0.012
aliases: [MVRV, SOPR, NUPL, NVT, Puell multiple, exchange netflow, exchange reserve, on-chain, cycle top, cycle bottom, 链上数据, 链上指标, 交易所净流入]
inputs:
  symbol: {type: string, required: true, enum: [BTC, ETH]}
  metric: {type: string, required: true, enum: [nupl, sopr, mvrv, puell-multiple, nvm, nvt, nvt-golden-cross, exchange-flows/inflow, exchange-flows/outflow, exchange-flows/netflow, exchange-flows/reserve]}
  from: {type: string}
  to: {type: string}
  exchange: {type: string, enum: [all_exchange, spot_exchange, derivative_exchange, coinbase_prime, binance, coinbase_advanced, okx, kraken, bybit, bitstamp, gemini, bitget, kucoin, bitfinex, gate_io, deribit, mexc, htx_global, bitflyer, coinone, bithumb, upbit, hashkey_exchange]}
fields: [symbol, metric, value, timestamp, project_id]
---
Cycle and holder-profitability signals for BTC or ETH, and coin flows on and off exchanges.

- `nupl` is BTC only; ETH nupl is refused (400, not charged).
- Without `from`, the last 90 days. At most 365 days and about 100 points a call: split longer spans into roughly 90-day windows.
- `exchange` applies to the exchange-flows metrics only, default all_exchange.
- Newest day first. `timestamp` is epoch seconds (the day).

Inputs: {"symbol": "BTC", "metric": "mvrv", "from": "2026-11-17"}

Sample:
{"symbol": "BTC", "metric": "mvrv", "value": 1.0106994, "timestamp": 1796256000, "project_id": "25c6612a-395c-4974-94eb-3b5f9f4b2ed7"}

Checked 2026-12-17: 1 of 1 runs usable · 1.4 s · newest day 28 h old · $0.012 a call.
