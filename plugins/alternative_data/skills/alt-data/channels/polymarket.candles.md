---
channel: polymarket.candles
summary: OHLC price and volume history of one Polymarket market by condition_id, interval in minutes · $0.0085
aliases: [polymarket chart, prediction market history, odds history, probability over time, candlesticks, ohlc, price history, 预测市场走势, 概率走势, K线]
inputs:
  hash: {type: string, required: true}
  interval: {type: integer, required: true}
fields: [end_period_ts, open, high, low, close, mean, volume, trades_count]
---
How a market's implied probability moved over its life, to line odds up against news or prices.

- `hash` is the market's `condition_id` from polymarket.markets or a prediction-markets.search row with venue polymarket.
- `interval` is an integer in minutes: `1440` for daily. `"1d"` is refused (not charged).
- It returns the whole history from the first trade (368 daily candles, about 130 KB): process it in code. The last candle is the open period, its `end_period_ts` in the future.
- `open` to `close` and `mean` track the Yes outcome (close 0.018 while No traded at 0.982). Not charged when no candles match.
- `end_period_ts` is epoch seconds (candle end).

Inputs: {"hash": "0x5db999fad322cea2914535aae5517060c3f80ad6d8c0231cde2124a434d16846", "interval": 1440}

Sample:
{"end_period_ts": 1797552000, "open": 0.017, "high": 0.018000000000000016, "low": 0.013, "close": 0.015, "mean": 0.015590965225565662, "volume": 176350.926919, "trades_count": 3927}

Checked 2026-12-17: 1 of 1 runs usable · 6.6 s · current day included · $0.0085 a call.
