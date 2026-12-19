---
channel: crypto.token-holders
summary: Top holder wallets of a token by contract address and chain, with balance and % of supply · $0.012
aliases: [token holders, top holders, whale holders, whales, holder concentration, wallet distribution, rich list, 持币地址, 鲸鱼, 巨鲸, 筹码分布, 链上数据]
inputs:
  address: {type: string, required: true}
  chain: {type: string, required: true, enum: [ethereum, polygon, bsc, solana, avalanche, arbitrum, optimism, base]}
  limit: {type: integer, minimum: 1, maximum: 100}
  offset: {type: integer, minimum: 0}
fields: [address, balance, percentage]
---
Ownership concentration of a token: how much the largest wallets hold.

- `address` is the token's contract address (0x hex on EVM, base58 on Solana), never a ticker. No channel here maps a ticker to a contract; take it from the issuer or a block explorer.
- Wallets are unlabelled: exchange, bridge and treasury wallets look like any other.
- In a record `address` is the holder's wallet; `balance` is a string in token units; `percentage` is percent of supply. Page with `offset` + `limit`.

Inputs: {"address": "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48", "chain": "ethereum", "limit": 20}

Sample:
{"address": "0x5227f603c1ee34ce3c06efe6477003bdfccb2f8c", "balance": "823000000", "percentage": 1.6360659660569887}

Checked 2026-12-17: 1 of 1 runs usable · 4.2 s · $0.012 a call.
