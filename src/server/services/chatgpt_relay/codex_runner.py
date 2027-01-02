"""ChatCodex on a user's computer. Run as an isolated Python zip application."""

import asyncio
import fcntl
import hashlib
import json
import os
import secrets
import select
import sys
import tempfile
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx

from src.llms.codex_wire import (
    CODEX_API,
    CODEX_USAGE_URL,
    LIMIT_HEADERS,
    REQUEST_HEADERS,
)
from src.server.services import codex_oauth
from src.server.services.oauth_protocol import (
    DeviceUpstreamUnavailable,
    TokenSet,
    permanent_refresh_failure,
)

HOME = Path(sys.argv[0]).resolve().parent
SESSION = HOME / "session.json"


def identity(tokens):
    # A workspace account can serve more than one member.
    if not tokens.account_id or not tokens.subject:
        raise ValueError("Missing account or subject")
    member = json.dumps(["codex", tokens.account_id, tokens.subject])
    return hashlib.sha256(member.encode()).hexdigest()


def save(tokens):
    identity(tokens)
    with tempfile.NamedTemporaryFile(dir=HOME, delete=False) as f:
        f.write(
            json.dumps(
                dict(
                    account_id=tokens.account_id,
                    subject=tokens.subject,
                    plan_type=tokens.plan_type,
                    expires_at=tokens.expires_at.isoformat(),
                    access_token=tokens.access_token,
                    refresh_token=tokens.refresh_token,
                )
            ).encode()
        )
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, SESSION)


DESKTOP = sys.argv[1:] == ["login", "--desktop"]


def check_desktop():
    # On Windows closing wsl.exe can leave the Linux process running.
    # The desktop keeps stdin open for exactly the lifetime of the attempt.
    if DESKTOP and select.select([sys.stdin], [], [], 0)[0]:
        raise ValueError("Sign-in cancelled")


async def login():
    device = await codex_oauth.request_device_code()
    print(
        json.dumps({"code": device.user_code})
        if DESKTOP
        else f"Open {device.verification_url} and enter {device.user_code} to sign in. "
        "Do not share this code.",
        flush=True,
    )
    while datetime.now(timezone.utc) < device.expires_at:
        await asyncio.sleep(max(1, device.interval))
        check_desktop()
        try:
            poll = await codex_oauth.poll_device(device.state, device.expires_at)
        except DeviceUpstreamUnavailable:
            continue
        if poll.tokens:
            return poll.tokens
        if poll.status != "pending":
            break
    raise ValueError("Sign-in expired or declined")


def saved_tokens():
    try:
        data = json.loads(SESSION.read_bytes())
        data["expires_at"] = datetime.fromisoformat(data["expires_at"])
        tokens = TokenSet(**data)
        identity(tokens)
        if tokens.expires_at.tzinfo and tokens.access_token and tokens.refresh_token:
            return tokens
    except (FileNotFoundError, KeyError, TypeError, ValueError):
        # A partial record must not prevent signing in again.
        pass
    return None


class LoginRequired(ValueError):
    pass


class AccountChanged(ValueError):
    pass


async def current(expected):
    tokens = saved_tokens()
    if not tokens:
        raise LoginRequired("No saved sign-in")
    if expected and identity(tokens) != expected:
        raise ValueError("Changed account")
    if tokens.expires_at > datetime.now(timezone.utc) + timedelta(minutes=5):
        return tokens
    try:
        fresh = await codex_oauth.refresh_tokens(tokens.refresh_token)
    except httpx.HTTPStatusError as exc:
        if permanent_refresh_failure(exc):
            SESSION.unlink(missing_ok=True)
            raise LoginRequired("Sign in again") from exc
        raise
    if identity(fresh) != identity(tokens):
        raise ValueError("Changed account")
    save(fresh)
    return fresh


def expire_refused(tokens):
    """A delayed 401 must not expire another process's fresh login."""
    with (HOME / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if (
            SESSION.exists()
            and json.loads(SESSION.read_bytes())["access_token"] == tokens.access_token
        ):
            save(replace(tokens, expires_at=datetime.now(timezone.utc)))


async def run(action, expected=None, config=None):
    # A logout or a later login supersedes a pending device approval.
    with (HOME / "lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if action == "logout":
            if expected and (saved := saved_tokens()) and identity(saved) != expected:
                raise AccountChanged("Changed account")
            lock.truncate(0)
            SESSION.unlink(missing_ok=True)
            return
        if action == "login":
            attempt = secrets.token_hex(16)
            lock.truncate(0)
            lock.write(attempt)
            lock.flush()
            fcntl.flock(lock, fcntl.LOCK_UN)
            signed_in = await login()
            fcntl.flock(lock, fcntl.LOCK_EX)
            lock.seek(0)
            if lock.read() != attempt:
                raise ValueError("Sign-in superseded")
            # A fresh login is not a route selection. Keep the current
            # member usable until explicitly signed out on this computer.
            if (saved := saved_tokens()) and identity(saved) != identity(signed_in):
                raise AccountChanged(
                    "Sign out on this computer before changing accounts."
                )
            check_desktop()
            save(signed_in)
            lock.truncate(0)
            if DESKTOP:
                print(json.dumps({"account": identity(signed_in)}))
            else:
                print("Signed in. Return to Settings and choose Use computer.")
            return
        tokens = await current(expected)
    headers = {
        **config["headers"],
        **codex_oauth.request_headers(tokens),
        "Authorization": f"Bearer {tokens.access_token}",
    }
    async with httpx.AsyncClient(
        headers=headers, follow_redirects=False, timeout=20
    ) as client:
        if action == "check":
            response = await client.get(
                CODEX_API + "/models", params={"client_version": config["version"]}
            )
            if response.status_code == 401:
                expire_refused(tokens)
            response.raise_for_status()
            models = [
                {
                    k: m[k]
                    for k in (
                        "slug",
                        "display_name",
                        "context_window",
                        "input_modalities",
                    )
                    if k in m
                }
                for m in response.json()["models"]
                if m.get("visibility") == "list" and m.get("supported_in_api")
            ]
            print(
                json.dumps(
                    dict(
                        account_id=identity(tokens),
                        plan_type=tokens.plan_type,
                        models=models,
                    )
                )
            )
        elif action == "usage" and expected:
            response = await client.get(CODEX_USAGE_URL)
            if response.status_code == 401:
                expire_refused(tokens)
            response.raise_for_status()
            print(
                json.dumps(
                    {
                        "account_id": identity(tokens),
                        "rate_limit": response.json().get("rate_limit"),
                    }
                )
            )
        elif action == "responses" and expected:
            request = json.loads(sys.stdin.buffer.readline(8192))
            extra = {k: request[k] for k in REQUEST_HEADERS if k in request}
            body = sys.stdin.buffer.read()
            async with client.stream(
                "POST",
                CODEX_API + "/responses",
                content=body,
                headers={"Content-Type": "application/json", **extra},
                timeout=httpx.Timeout(600, connect=20),
            ) as response:
                if response.status_code == 401:
                    expire_refused(tokens)
                limits = {
                    k: response.headers[k]
                    for k in LIMIT_HEADERS
                    if k in response.headers
                }
                print(json.dumps([response.status_code, limits]), flush=True)
                async for chunk in response.aiter_bytes():
                    sys.stdout.buffer.write(chunk)
                    sys.stdout.buffer.flush()
        else:
            raise ValueError("Unknown operation")


if __name__ == "__main__":
    os.umask(0o077)
    try:
        action = sys.argv[1]
        if action == "login":
            asyncio.run(run(action))
        elif action == "logout":
            asyncio.run(run(action, sys.argv[2] if len(sys.argv) > 2 else None))
        else:
            asyncio.run(run(action, sys.argv[2], json.loads(sys.argv[3])))
    except LoginRequired:
        sys.exit(3)
    except AccountChanged as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(4)
    except Exception:
        sys.exit("Codex connection failed. Check your network and sign in again.")
