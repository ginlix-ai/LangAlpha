"""The page between ``/authorize`` and the redirect back: the person's Exness key.

Exness has no sign-in an app can send a person through for trading, only API
keys made in the Personal Area's API Management, which the page links to. The
key arrives one of two ways:

- pasted here, checked by reading the account it names (which also tells a demo
  account from a real one) and stored encrypted;
- or, when the operator set one in the server's environment (``EXNESS_*``),
  used from there once the operator's connect password is given. Registration
  is open and the page is public, so without that password anyone reaching it
  could connect to the operator's account, and the option is not offered.

Only then does the OAuth step finish. A pasted private key is never shown back,
even when the check fails, and the environment's never leaves the server.
"""

from __future__ import annotations

import hmac
import html
from collections.abc import Callable
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import httpx
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response

from brokers.exness_mcp.client import (
    API_MANAGEMENT_URL,
    ENV_PASSWORD,
    Credentials,
    ExnessClient,
    ExnessError,
    ExnessUnreachable,
    check_base_url,
    env_credentials,
    env_password,
)
from brokers.exness_mcp.oauth import ExnessAuthProvider
from brokers.exness_mcp.store import Store

if TYPE_CHECKING:
    from mcp.server.mcpserver import MCPServer

_HEADERS = {
    "X-Frame-Options": "DENY",
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self' https: http://127.0.0.1:* http://localhost:*",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store",
}

_HINTS = {
    "AUTH_INVALID_API_KEY": "Exness does not know this API key. Copy the key ID (it starts with exnsk-) from API Management.",
    "AUTH_INVALID_SIGNATURE": "The private key does not match this API key. Paste the private key shown when the key was created.",
    "AUTH_PERMISSION_DENIED": (
        "Exness accepted the key but not for this account. In API Management, check that the key "
        "was created for this trading account number, has Trading access (Full access to place "
        "orders), and, if it limits IP addresses, allows this server's address."
    ),
    "ACCOUNT_NOT_FOUND": "Exness has no trading account with this number.",
}

_STYLE = """
:root { color-scheme: light dark; --fg:#1d1d1b; --muted:#6b6b66; --line:#e4e2dc; --bg:#fbfaf7; --field:#fff; --err:#a33; }
@media (prefers-color-scheme: dark) { :root { --fg:#ecebe6; --muted:#9b9a94; --line:#33322f; --bg:#171716; --field:#1f1f1d; --err:#e88; } }
body { margin:0; background:var(--bg); color:var(--fg); font:15px/1.5 -apple-system, system-ui, sans-serif; }
main { max-width:31rem; margin:3rem auto; padding:0 1.25rem; }
h1 { font-size:1.25rem; font-weight:600; margin:0 0 .25rem; }
h2 { font-size:1rem; font-weight:600; margin:2rem 0 .25rem; }
p, ol { color:var(--muted); margin:.25rem 0 1rem; }
ol { padding-left:1.25rem; }
a { color:inherit; }
label { display:block; font-weight:500; margin:1rem 0 .3rem; }
small { display:block; color:var(--muted); font-size:.8rem; margin-top:.25rem; }
input, textarea { width:100%; box-sizing:border-box; padding:.55rem .65rem; border:1px solid var(--line); border-radius:6px; background:var(--field); color:var(--fg); font:inherit; }
textarea { font-family:ui-monospace, monospace; font-size:.8rem; min-height:5.5rem; }
.err { border:1px solid var(--err); color:var(--err); border-radius:6px; padding:.6rem .75rem; margin:1rem 0; }
.box { border:1px solid var(--line); border-radius:8px; padding:.25rem 1rem 1rem; margin-top:1rem; }
.row { display:flex; gap:.75rem; margin-top:1.25rem; align-items:center; flex-wrap:wrap; }
button, .button { padding:.55rem 1.1rem; border-radius:6px; border:1px solid var(--fg); background:var(--fg); color:var(--bg); font:inherit; cursor:pointer; text-decoration:none; display:inline-block; }
.secondary { background:transparent; color:var(--fg); border-color:var(--line); }
.mono { font-family:ui-monospace, monospace; font-size:.85rem; }
.note { font-size:.8rem; color:var(--muted); margin-top:1.5rem; }
"""

_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Connect Exness</title>
<style>{style}</style></head>
<body><main>
<h1>Connect your Exness account</h1>
<p>{client} will trade the account you connect, through the Exness Trader API.</p>
{error}
{env_section}
<h2>{paste_heading}</h2>
<ol>
<li>Open <a href="{api_url}" target="_blank" rel="noopener noreferrer">Exness API Management</a> and create a key.</li>
<li>Give it <b>Trading</b> access to one account: <b>Full access</b> to place orders. Start with a demo account.</li>
<li>Copy the key ID, the private key (shown once) and the <b>Gateway</b> address from the DNS widget.</li>
</ol>
<div class="row"><a class="button secondary" href="{api_url}" target="_blank" rel="noopener noreferrer">Open API Management ↗</a></div>
<form method="post" action="connect" autocomplete="off">
<input type="hidden" name="request" value="{request}">
<label for="account_id">Trading account number</label>
<input id="account_id" name="account_id" inputmode="numeric" value="{account_id}">
<label for="api_key">API key ID</label>
<input id="api_key" name="api_key" placeholder="exnsk-…" value="{api_key}">
<label for="private_key">Private key</label>
<textarea id="private_key" name="private_key" spellcheck="false" placeholder="128 hex characters, or -----BEGIN PRIVATE KEY-----"></textarea>
<small>Stored encrypted on this server and used only to sign this account's requests.</small>
<label for="gateway">Gateway address</label>
<input id="gateway" name="gateway" placeholder="https://…" value="{gateway}">
<small>From the DNS widget in API Management.</small>
<div class="row"><button type="submit" name="action" value="connect">Connect</button>
<button type="submit" name="action" value="cancel" class="secondary">Cancel</button></div>
</form>
<p class="note">A demo account is connected for demo trading only; a real account trades real money.</p>
</main></body></html>"""

_ENV_SECTION = """<div class="box">
<h2>Use the key set on this server</h2>
<p>The server's environment holds a key for account <span class="mono">{account}</span> (key <span class="mono">{key}</span>, gateway <span class="mono">{gateway}</span>).</p>
<form method="post" action="connect" autocomplete="off">
<input type="hidden" name="request" value="{request}">
<label for="password">Connect password</label>
<input id="password" name="password" type="password" required>
<small>The server's {password_env}.</small>
<div class="row"><button type="submit" name="action" value="use_env">Connect with this key</button></div>
</form>
</div>"""


def _mask(value: str, keep: int = 10) -> str:
    return value[:keep] + "…" if len(value) > keep else value


def _env_section(request: str) -> str:
    creds = env_credentials()
    if creds is None or env_password() is None:
        return ""
    return _ENV_SECTION.format(
        account=html.escape(creds.account_id),
        key=html.escape(_mask(creds.api_key)),
        gateway=html.escape(urlsplit(creds.gateway).hostname or "?"),
        request=html.escape(request),
        password_env=ENV_PASSWORD,
    )


def _page(
    *,
    request: str,
    client: str,
    error: str = "",
    form: dict[str, str] | None = None,
    status: int = 200,
) -> HTMLResponse:
    form = form or {}
    env_section = _env_section(request)
    body = _PAGE.format(
        style=_STYLE,
        client=html.escape(client or "This app"),
        request=html.escape(request),
        error=f'<div class="err" role="alert">{html.escape(error)}</div>' if error else "",
        env_section=env_section,
        paste_heading="Or paste a key" if env_section else "Paste your API key",
        api_url=html.escape(API_MANAGEMENT_URL),
        account_id=html.escape(form.get("account_id", "")),
        api_key=html.escape(form.get("api_key", "")),
        gateway=html.escape(form.get("gateway", "")),
    )
    return HTMLResponse(body, status_code=status, headers=_HEADERS)


def _gone() -> HTMLResponse:
    return HTMLResponse(
        "<!doctype html><title>Connect Exness</title><p>This connect link has expired. Start again from the app.</p>",
        status_code=400,
        headers=_HEADERS,
    )


async def _check(creds: Credentials, http: httpx.AsyncClient) -> tuple[bool, dict]:
    """The account as Exness describes it, which proves the key works."""
    details = await ExnessClient(creds, http).account_details()
    settings = details.get("settings") or {}
    profile = {
        "account_name": details.get("account_name"),
        "account_type": details.get("account_type"),
        "currency": settings.get("currency"),
        "leverage": settings.get("leverage"),
    }
    return bool(details.get("is_demo")), profile


def _pasted(form) -> Credentials:
    fields = {
        name: str(form.get(name) or "").strip()
        for name in ("account_id", "api_key", "private_key", "gateway")
    }
    if not fields["account_id"].isdigit():
        raise ValueError("The trading account number is digits only.")
    if not fields["api_key"]:
        raise ValueError("Paste the API key ID.")
    if not fields["private_key"]:
        raise ValueError("Paste the private key.")
    return Credentials(
        api_key=fields["api_key"],
        private_key=fields["private_key"],
        account_id=fields["account_id"],
        gateway=check_base_url(fields["gateway"], "Gateway address"),
    )


def _from_env(form) -> Credentials:
    creds, password = env_credentials(), env_password()
    if creds is None or password is None:
        raise ValueError("This server has no key set to connect with.")
    given = str(form.get("password") or "")
    if not hmac.compare_digest(given.encode(), password.encode()):
        raise ValueError("That connect password is not right.")
    check_base_url(creds.gateway, "EXNESS_GATEWAY address")
    return creds


def register_connect_routes(
    server: MCPServer,
    store: Store,
    provider: ExnessAuthProvider,
    http: Callable[[], httpx.AsyncClient],
) -> None:
    @server.custom_route("/connect", methods=["GET"], include_in_schema=False)
    async def connect_form(request: Request) -> Response:
        pending_id = request.query_params.get("request", "")
        found = store.get_pending(pending_id)
        if found is None:
            return _gone()
        return _page(request=pending_id, client=found[1].get("client_name", ""))

    @server.custom_route("/connect", methods=["POST"], include_in_schema=False)
    async def connect_submit(request: Request) -> Response:
        form = await request.form()
        pending_id = str(form.get("request") or "")
        found = store.get_pending(pending_id)
        if found is None:
            return _gone()
        client_name = found[1].get("client_name", "")
        action = form.get("action")
        if action == "cancel":
            target = provider.denied(pending_id)
            return RedirectResponse(target, status_code=302) if target else _gone()
        from_env = action == "use_env"
        shown = {
            k: str(form.get(k) or "").strip() for k in ("account_id", "api_key", "gateway")
        }

        def again(message: str, status: int) -> HTMLResponse:
            return _page(
                request=pending_id,
                client=client_name,
                error=message,
                form={} if from_env else shown,
                status=status,
            )

        try:
            creds = _from_env(form) if from_env else _pasted(form)
            is_demo, profile = await _check(creds, http())
        except ValueError as exc:
            return again(str(exc), 400)
        except ExnessError as exc:
            return again(_HINTS.get(exc.name) or f"Exness refused the key: {exc}.", 400)
        except (ExnessUnreachable, httpx.HTTPError):
            return again("Could not reach Exness at that Gateway address. Check it and try again.", 502)
        connection_id = store.put_connection(
            creds, is_demo=is_demo, profile=profile, from_env=from_env
        )
        target = provider.complete(pending_id, connection_id)
        if target is None:
            store.drop_connection(connection_id)
            return _gone()
        return RedirectResponse(target, status_code=302)
