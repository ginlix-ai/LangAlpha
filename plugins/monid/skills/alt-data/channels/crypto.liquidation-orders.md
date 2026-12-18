---
channel: crypto.liquidation-orders
summary: Individual large crypto liquidation orders on one exchange, by token, newest first · $0.012
aliases: [liquidations, liquidation orders, rekt, forced selling, long squeeze, short squeeze, Binance, Bybit, OKX, Hyperliquid, 爆仓, 爆仓单, 强平]
inputs:
  symbol: {type: string}
  exchange: {type: string, enum: [Binance, OKX, Bybit, Bitget, Hyperliquid, Gate, HTX, Bitmex, Bitfinex, CoinEx, Aster, Lighter]}
  side: {type: string, enum: [long, short]}
  min_amount: {type: string}
  sort_by: {type: string, enum: [usd_value, timestamp, price]}
  limit: {type: integer, minimum: 1, maximum: 100}
  offset: {type: integer, minimum: 0}
  from: {type: string}
  to: {type: string}
fields: [order_id, exchange, symbol, base_asset, side, price, usd_value, timestamp]
---
Who got liquidated, when and how big, to date a squeeze or a forced-selling cascade.

- `symbol` is the base asset (`BTC`, not `BTCUSDT`); `exchange` is one venue per call and defaults to Binance. Names are capitalised as listed.
- `min_amount` is a USD floor as a string, default `"10000"`. `from`/`to` take Unix seconds or `YYYY-MM-DD`; `to` is exclusive.
- `offset` pages only inside a recent window. For older orders with the default newest-first order (`sort_by` timestamp), set `to` to the oldest `timestamp` returned + 1 and de-duplicate on `order_id`. If the oldest `timestamp` does not go down, one second holds more orders than a page: set `to` to that timestamp to move past it, and say orders from that second may be missing. With `sort_by` usd_value or price that skips orders: the oldest `timestamp` is not where the page ends, so bound `from`/`to` windows instead.
- For totals by exchange use crypto.liquidations-by-exchange; for a time series, crypto.liquidation-history.
- In a record `symbol` is the pair (`BTCUSDT`) and `base_asset` the token; `side` is the position liquidated (long or short); `timestamp` is epoch seconds.

Inputs: {"symbol": "BTC", "exchange": "Binance", "limit": 20}

Sample:
{"order_id": "94f3f66efbf13b4c7c44b83d7410573b", "exchange": "Binance", "symbol": "BTCUSDT", "base_asset": "BTC", "side": "long", "price": 46094, "usd_value": 70754.29, "timestamp": 1797527451}

Checked 2026-12-17: 1 of 1 runs usable · 1.2 s · newest order 0.4 h old · $0.012 a call.
