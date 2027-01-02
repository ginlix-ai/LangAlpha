"""Runs on one connected computer. Only the interactive login needs PyJWT."""

import base64
import fcntl
import hashlib
import json
import os
import secrets
import select
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

HOME = Path(__file__).resolve().parent
SESSION = HOME / "session.json"
ISSUER = "https://auth.openai.com"
AUTH = ISSUER + "/api/accounts"
API = "https://api.openai.com/v1"
USE = "chatgpt.tokens.use.direct"
CALLBACK = "http://127.0.0.1:14563/auth/callback"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def request(url, *, form=None, body=None, token=None, timeout=120):
    headers = {}
    if form:
        body = urllib.parse.urlencode(form).encode()
    if token:
        headers["Authorization"] = "Bearer " + token
    if body and not form:
        headers["Content-Type"] = "application/json"
    return urllib.request.build_opener(NoRedirect).open(
        urllib.request.Request(url, data=body, headers=headers), timeout=timeout
    )


def save(session):
    with tempfile.NamedTemporaryFile(dir=HOME, delete=False) as f:
        f.write(json.dumps(session).encode())
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, SESSION)


def exchange(session, **grant):
    with request(
        AUTH + "/oauth/token",
        form={
            "client_id": session["client_id"],
            "resource": API,
            **grant,
        },
    ) as response:
        tokens = json.load(response)
    if "scope" in tokens and USE not in tokens["scope"].split():
        raise ValueError("No ChatGPT plan permission")
    if "scope" not in tokens and grant["grant_type"] == "authorization_code":
        raise ValueError("Missing granted scopes")
    session.update(
        access_token=tokens["access_token"], refresh_token=tokens["refresh_token"]
    )
    if "scope" in tokens:
        session["scope"] = tokens["scope"]
    if grant["grant_type"] == "authorization_code":
        session["id_token"] = tokens["id_token"]
    session["expires_at"] = time.time() + int(tokens["expires_in"])


def account_id(session):
    return hashlib.sha256(
        (session["client_id"] + ":" + session["sub"]).encode()
    ).hexdigest()


def login(session, name, desktop):
    import jwt

    state, nonce, verifier = (secrets.token_urlsafe(48) for _ in range(3))
    host = session.setdefault("host", uuid.uuid4().urn)
    callback = {}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            url = urllib.parse.urlsplit(self.path)
            query = dict(urllib.parse.parse_qsl(url.query))
            if url.path != "/auth/callback" or query.get("state") != state:
                self.send_error(400)
                return
            callback.update(query)
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(
                f"Return to the {name} terminal to check your sign-in.".encode()
            )

    challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
        .decode()
        .rstrip("=")
    )
    registration = (
        {"client_id": session["client_id"]}
        if "client_id" in session
        else {"client_id": "dynamic_agent_client", "agent_name_hint": name}
    )
    url = (
        AUTH
        + "/authorize?"
        + urllib.parse.urlencode(
            {
                **registration,
                "ext_agent_host_id": host,
                "state": state,
                "nonce": nonce,
                "response_type": "code",
                "redirect_uri": CALLBACK,
                "resource": API,
                "scope": "openid profile email offline_access resource.invoke " + USE,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            }
        )
    )
    if desktop:
        # The browser is on Windows even when this process is in WSL.
        # The desktop binds the same redirect and passes it over local stdin.
        print(json.dumps({"url": url}), flush=True)
        callback = json.loads(sys.stdin.readline(16384))
        if callback.get("state") != state:
            raise ValueError("Wrong state")
    else:
        with HTTPServer(("127.0.0.1", 14563), Handler) as server:
            print("Open this URL in your browser:\n" + url, flush=True)
            deadline = time.monotonic() + 300
            server.timeout = 2
            while not callback and time.monotonic() < deadline:
                server.handle_request()
    client = callback.get("client_id", session.get("client_id"))
    if (
        "error" in callback
        or not client
        or client == "dynamic_agent_client"
        or client != session.get("client_id", client)
    ):
        raise ValueError("Invalid registration")
    previous = session.get("sub")
    session["client_id"] = client
    exchange(
        session,
        grant_type="authorization_code",
        code=callback["code"],
        code_verifier=verifier,
        redirect_uri=CALLBACK,
    )
    token = session["id_token"]
    keys = jwt.PyJWKClient(ISSUER + "/.well-known/jwks.json")
    claims = jwt.decode(
        token,
        keys.get_signing_key_from_jwt(token).key,
        algorithms=["RS256"],
        audience=client,
        issuer=ISSUER,
        options={"require": ["sub", "exp", "nonce"]},
    )
    if claims["nonce"] != nonce:
        raise ValueError("Wrong nonce")
    if previous and previous != claims["sub"]:
        print(
            "This computer is registered to a different ChatGPT account. "
            "Sign in with the original account or choose another computer.",
            file=sys.stderr,
        )
        sys.exit(4)
    session["sub"] = claims["sub"]


def logout(session):
    if session.get("refresh_token"):
        for delay in (0, 1, 2):
            time.sleep(delay)
            try:
                with request(
                    AUTH + "/oauth/revoke",
                    timeout=5,
                    form={
                        "client_id": session["client_id"],
                        "token_type_hint": "refresh_token",
                        "token": session["refresh_token"],
                    },
                ) as response:
                    if response.status == 200:
                        break
            except OSError:
                continue
        else:
            print(
                "Revocation unconfirmed. Disconnect this app in ChatGPT settings.",
                file=sys.stderr,
            )
    clear_tokens(session)


def clear_tokens(session):
    save({k: session[k] for k in ("host", "client_id", "sub") if k in session})


class LoginRequired(ValueError):
    pass


def api_request(path, token, **kwargs):
    try:
        return request(API + path, token=token, **kwargs)
    except urllib.error.HTTPError as exc:
        if exc.code == 401:
            # The next call refreshes. A delayed refusal must leave any
            # newer login or refresh untouched.
            with (HOME / "lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                current = json.loads(SESSION.read_bytes()) if SESSION.exists() else {}
                if current.get("access_token") == token:
                    current["expires_at"] = 0
                    save(current)
        raise


def run(action, expected=None):
    with (HOME / "lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            session = json.loads(SESSION.read_bytes()) if SESSION.exists() else {}
            if not isinstance(session, dict):
                raise ValueError("Invalid session")
        except ValueError:
            if action != "login":
                raise LoginRequired("Unreadable session") from None
            session = {}
        if action == "login":
            # Keep serving the previous account while the browser is open.
            # A later login or sign-out supersedes this attempt.
            desktop = sys.argv[3:] == ["--desktop"]
            attempt = secrets.token_hex(16)
            lock.truncate(0)
            lock.write(attempt)
            lock.flush()
            fcntl.flock(lock, fcntl.LOCK_UN)
            login(session, sys.argv[2], desktop)
            fcntl.flock(lock, fcntl.LOCK_EX)
            lock.seek(0)
            if lock.read() != attempt:
                raise ValueError("Sign-in superseded")
            # WSL can keep running after the desktop cancels the exchange.
            if desktop and select.select([sys.stdin], [], [], 0)[0]:
                raise ValueError("Sign-in cancelled")
            save(session)
            lock.truncate(0)
            if desktop:
                print(json.dumps({"account": account_id(session)}))
            else:
                print(f"Signed in. Return to {sys.argv[2]} and select this computer.")
            return
        if action == "logout":
            if expected and session.get("sub") and account_id(session) != expected:
                sys.exit(4)
            lock.truncate(0)
            return logout(session)
        if not session.get("refresh_token"):
            raise LoginRequired("No saved sign-in")
        if session.get("expires_at", 0) < time.time() + 90:
            try:
                exchange(
                    session,
                    grant_type="refresh_token",
                    refresh_token=session["refresh_token"],
                )
            except urllib.error.HTTPError as exc:
                if exc.code in (400, 401):
                    error = json.load(exc).get("error")
                    if isinstance(error, dict):
                        error = error.get("code")
                    if error in {
                        "invalid_grant",
                        "invalid_refresh_token",
                        "token_expired",
                        "refresh_token_expired",
                        "refresh_token_invalidated",
                        "refresh_token_reused",
                    }:
                        clear_tokens(session)
                        raise LoginRequired("Sign in again") from exc
                raise
            save(session)
        identity = account_id(session)
        token = session["access_token"]
    if action == "check":
        with api_request("/models", token) as response:
            models = [
                m["slug"]
                for m in json.load(response)["models"]
                if m.get("visibility") == "list"
            ]
        print(json.dumps({"account_id": identity, "models": models}))
        return
    if action != identity:
        raise ValueError("Changed account")
    body = sys.stdin.buffer.read()
    try:
        response = api_request("/responses", token, body=body, timeout=600)
    except urllib.error.HTTPError as exc:
        response = exc
    with response:
        print(response.status, flush=True)
        while chunk := response.read1(65536):
            sys.stdout.buffer.write(chunk)
            sys.stdout.buffer.flush()


if __name__ == "__main__":
    os.umask(0o077)
    try:
        run(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None)
    except LoginRequired:
        sys.exit(3)
    except Exception:
        sys.exit("ChatGPT connection failed. Check the network and sign in again.")
