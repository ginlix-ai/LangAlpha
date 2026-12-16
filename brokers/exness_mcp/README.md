# Exness trading MCP server

Exness's own MCP server (`api.exness.com/mcp`) reads an account but places no orders. Orders go only through the **Exness Trader API**, which signs every request with an API key the account holder creates. This server is how LangAlpha trades Exness: it is an OAuth 2.1 authorization server plus a streamable-HTTP MCP endpoint, which LangAlpha connects to as the `exness` brokerage, the same way it connects to IBKR's.

```
LangAlpha ──OAuth + MCP (https)──▶ exness_mcp ──signed REST (Ed25519)──▶ Exness Trader API
```

What LangAlpha already gives every brokerage applies to Exness unchanged: the consent step's capability groups, direct (never sandboxed) order calls, per-order approval or autonomy, the Orders page and order wakeups.

## Tools

| Group | Tools |
|---|---|
| Market data | `get_instruments`, `get_instrument_conditions`, `get_candles` |
| Account and positions | `get_account`, `get_positions`, `get_pending_orders`, `get_order_history`, `get_deal_history`, `get_order_status` |
| Trading (real account) | `open_position`, `place_pending_order`, `modify_order`, `cancel_order`, `close_position`, `set_position_sltp` |
| Paper trading (demo account) | the same six as `demo_*`, plus `demo_get_order_status` |

One connection is one Exness trading account. When you connect, the server reads the account's `is_demo` flag from Exness and lists only the matching order tools. It checks the flag again on every call. As a result:
- **Demo accounts** trade as paper orders, which LangAlpha does not ask about before placing (unless you turn that on).
- **Real accounts** trade as live orders, which follow your trading-permission setting (ask each time, plan first, or autonomous).

An order tool waits for Exness to settle the operation (up to 10 s) and then answers one of these statuses:

| Status | Meaning |
|---|---|
| `filled` | Executed: a market open or a close. |
| `placed` | A pending or SL/TP order is resting. |
| `modified` | The order was changed. |
| `cancelled` | The order was cancelled. |
| `rejected` | Exness refused it, with its error code. Nothing happened. |
| `failed` | Exness accepted it but could not process it. |
| `pending` | Still processing when the 10 s wait ended. Read it with `get_order_status(operation_id=…)`. |
| `unknown` | No answer from Exness; the order may or may not have run. |

Every mutation is sent with an idempotency key. If the connection drops, the request is retried under the same key, so it can't run twice.

## 1. Create the Exness API key

1. Open [Exness API Management](https://my.exness.com/pa/settings/api-management) (Personal Area → Settings → API Management → Key Management) and create a key. The connect page links there too.
2. Give the key **Trading** access to **one** account. Choose **Full access**, which is required to place orders.
3. Use a demo account first.
4. Keep these four values:
   - **Trading account number**
   - **API key ID**: starts with `exnsk-`
   - **Private key**: 128 hex characters, shown once. If you generated your own key pair, use your PKCS#8 PEM instead.
   - **Gateway address**: from the **DNS widget** on the same page.

## 2. Run the server

Generate a secret key, which encrypts the stored Exness keys:

```bash
uv run python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

The server must be reachable at a **public https** address, because LangAlpha only dials brokerages over https on public IPs.

The server reads its settings from the environment; a `.env` file fills what is unset (`EXNESS_MCP_ENV_FILE` names it, else `.env` in the working directory), so running from the repo root reads LangAlpha's `.env`.

### Optional: keep your own key in `.env`

Instead of pasting the key on the connect page each time, put it in `.env`:

```bash
EXNESS_ACCOUNT_ID=12345678
EXNESS_API_KEY=exnsk-…
EXNESS_PRIVATE_KEY=…             # 128 hex; a PEM goes on one line with \n for its breaks
EXNESS_GATEWAY=https://…         # from the DNS widget
EXNESS_MCP_CONNECT_PASSWORD=…    # any long random string
```

The connect page then offers **Use the key set on this server**, which asks for the connect password. Without the password the option is not offered: the connect page is public, and anyone who reached it could otherwise connect to your account. A connection made this way stores no copy of the key. The key is read from the environment on every call, so rotating it there takes effect on restart, and pointing `EXNESS_ACCOUNT_ID` at another account (or unsetting the key) ends the connections made for the old one.

### On your Mac, through a tunnel

```bash
ngrok http 8765            # note the https://….ngrok-free.app address it prints

EXNESS_MCP_PUBLIC_URL=https://<your-subdomain>.ngrok-free.app \
EXNESS_MCP_SECRET_KEY=<the key above> \
EXNESS_MCP_DB=$HOME/.langalpha/exness_mcp.db \
uv run python -m brokers.exness_mcp
```

### On a VPS, behind Caddy

Use a hostname of its own, e.g. `exness-mcp.example.com`. Then:

1. Add this to the Caddyfile:
   ```
   exness-mcp.example.com {
       reverse_proxy 127.0.0.1:8765
   }
   ```
2. Run `python -m brokers.exness_mcp` under systemd, with the three variables (and the optional key above) in its `Environment=` or an `EnvironmentFile=`.

## 3. Point LangAlpha at it

Add this to LangAlpha's `.env`:

```bash
EXNESS_MCP_URL=https://<the public address>/mcp
```

Then:

1. Run `make migrate` (`APP_ENV=dev uv run python -m src.packs.migrate upgrade` on a deployment with its own pack config). This applies migration 165, which frees the `exness` name.
2. Restart the backend.
3. **Plugins → Brokerages → Exness → Connect**:
   - pick the groups (for a demo account: Market data, Account and positions, Paper trading);
   - on the Exness connect page, paste the four values, or use the key set on the server and enter the connect password.

Disconnecting in LangAlpha revokes the token, and this server then deletes the stored key. You can also revoke the key itself in Key Management at any time.

## Try it without an Exness key

`fake_exness.py` is a stand-in for the Trader API. It checks signatures the way Exness documents them and keeps a small in-memory demo account:

```bash
uv run python -m brokers.exness_mcp.fake_exness     # prints an account, key and Gateway

EXNESS_MCP_ALLOW_INSECURE_GATEWAY=1 EXNESS_MCP_PUBLIC_URL=… EXNESS_MCP_SECRET_KEY=… \
uv run python -m brokers.exness_mcp
```

`EXNESS_MCP_ALLOW_INSECURE_GATEWAY=1` lets the server accept an `http://127.0.0.1` Gateway. Never set it in production.

## Tests

```bash
uv run pytest tests/unit/brokers tests/unit/server/services/brokerage_orders/test_exness.py
```

- **Signing:** pinned to Exness's published test vector.
- **OAuth flow:** registration, PKCE, the connect page and refresh rotation.
- **Each order tool:** run against the stand-in.
- **The LangAlpha order adapter:** reads this server's real output.

## Not verified against Exness itself

This was built from Exness's published Trader API spec (OpenAPI 1.0.2, November 2026) without a live key. Check these on a demo account first:
- that the volume unit is lots;
- how SL/TP orders show up for a position opened with SL/TP;
- the `count`/`from` semantics of candles.
