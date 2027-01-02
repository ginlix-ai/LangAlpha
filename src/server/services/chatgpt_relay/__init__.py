"""A ChatGPT subscription served by one of the user's own SSH computers."""

import asyncio
import base64
import io
import json
import re
import shlex
import zipfile
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, ValidationError

from src.config import settings
from src.config.product import get_product
from src.llms.codex_wire import CODEX_PROVIDER
from src.server.database.computer import get_computer
from src.server.database.oauth_tokens import (
    connection_change,
    get_oauth_connection,
    get_oauth_snapshot,
    update_relay_plan,
)
from src.server.database.user import (
    get_user_preferences,
    invalidate_user_prefs_cache,
    upsert_user_preferences,
)
from src.server.models.chatgpt_relay import Change, Method, Target
from src.server.services.oauth_signin import OAuthRefusal
from src.server.services.ssh_computers import (
    is_own_computer,
    machine_id,
    machine_runtime_selection,
)

KEY = "chatgpt_relay"
# A slow computer cannot hold up an independent server device approval.
_RELAY_LOCK = CODEX_PROVIDER + ":relay"


class Selection(Target):
    plan_type: str | None = None
    account_id: str = Field(pattern=r"^[0-9a-f]{64}$")


class ListedModel(BaseModel):
    slug: str
    display_name: str | None = None
    context_window: int | None = None
    input_modalities: list[str] | None = None


class Account(BaseModel):
    plan_type: str | None = Field(default=None, max_length=64)
    account_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    models: list[str | ListedModel] = Field(max_length=2048)


async def selected(
    user_id: str, provider: str = CODEX_PROVIDER, *, model_pref: dict | None = None
) -> Selection | None:
    if provider != CODEX_PROVIDER:
        return None
    if model_pref is None:
        prefs = await get_user_preferences(user_id, cached=False)
        model_pref = (prefs or {}).get("model_preference") or {}
    raw = model_pref.get(KEY)
    if raw is None:
        return None
    return Selection.model_validate(raw)


async def _changed(user_id: str):
    from src.server.services.oauth_health import connection_changed

    await invalidate_user_prefs_cache(user_id)
    await connection_changed(user_id)


async def _store(user_id: str, patch: dict, conn):
    # Signing out on an inactive computer must also invalidate a selection
    # that checked that computer just before its sign-in was removed.
    await upsert_user_preferences(
        user_id,
        model_preference={**patch, "chatgpt_relay_revision": uuid4().hex},
        conn=conn,
    )


async def use_server(user_id: str, computer_id: UUID, account_id: str):
    async with connection_change(user_id, _RELAY_LOCK) as conn:
        route = await _route(user_id, conn)
        if (
            not route
            or route["computer_id"] != str(computer_id)
            or route["account_id"] != account_id
        ):
            raise OAuthRefusal(
                409, "connection_changed", "The active ChatGPT connection changed."
            )
        await _store(user_id, {KEY: None}, conn)
    await _changed(user_id)


def _machine_id(computer):
    ref = machine_id(computer)
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", ref):
        raise OAuthRefusal(
            409,
            "computer_not_ready",
            "Start the computer once before connecting ChatGPT.",
        )
    return ref


def bootstrap(computer):
    return f"""set -eu
umask 077
{machine_runtime_selection(computer)}
[ -n "$r" ] && [ -x "$r/venv/bin/python" ] || exit 127
cd "$D"
"""


def require_enabled():
    if not settings.chatgpt_relay_enabled():
        raise OAuthRefusal(
            403, "relay_disabled", "ChatGPT on your computer is disabled here."
        )


@asynccontextmanager
async def channel(user_id: str, computer_id: UUID, *, cleanup: bool = False):
    from src.server.services.account import refuse_machine_use
    from src.server.services.workspace_manager import WorkspaceManager

    require_enabled()
    computer = await get_computer(str(computer_id))
    if not is_own_computer(computer) or str(computer.get("user_id")) != user_id:
        raise OAuthRefusal(
            404, "computer_not_found", "Choose an available computer in Model settings."
        )
    if not cleanup:
        await refuse_machine_use(computer["kind"], user_id)
    try:
        async with asyncio.timeout(25):
            machine = await WorkspaceManager.get_instance().machine_link(computer)
            link = await machine.link()
    except Exception as e:
        raise OAuthRefusal(
            503, "computer_unreachable", "The selected ChatGPT computer is offline."
        ) from e
    async with link.in_use():
        yield link, computer


async def _run(link, script, **kwargs):
    try:
        return await link.run(script, **kwargs)
    except Exception:
        raise OAuthRefusal(
            503, "computer_unreachable", "The selected ChatGPT computer is offline."
        ) from None


def codex_bundle() -> str:
    """Deploy the same device flow and refresh logic the server runs."""
    root = Path(__file__).resolve().parents[4]
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for package in ("src", "src/llms", "src/server", "src/server/services"):
            archive.writestr(package + "/__init__.py", "")
        for path in (
            "src/llms/codex_wire.py",
            "src/server/services/oauth_protocol.py",
            "src/server/services/codex_oauth.py",
        ):
            archive.write(root / path, path)
        archive.write(Path(__file__).with_name("codex_runner.py"), "__main__.py")
    return base64.encodebytes(buf.getvalue()).decode("ascii")


def command(computer, method: Method, action: str, account_id: str = ""):
    prefix = bootstrap(computer) + 'exec "$r/venv/bin/python" -IB '
    if method == "official":
        args = [action, account_id] if action == "logout" else [account_id or action]
        return prefix + "chatgpt/runner.py " + shlex.join(args)
    from src.llms.extension.codex import codex_client_version, codex_identity_headers

    config = {"headers": codex_identity_headers(), "version": codex_client_version()}
    return (
        prefix
        + "codex/runner.pyz "
        + shlex.join([action, account_id, json.dumps(config)])
    )


def setup(computer, method: Method):
    prefix = bootstrap(computer)
    if method == "codex":
        folder, file = "codex", "runner.pyz"
        source = codex_bundle()
        write = '"$r/venv/bin/python" -IB -m base64 -d'
        login = 'exec "$r/venv/bin/python" -IB codex/runner.pyz login'
    else:
        folder, file = "chatgpt", "runner.py"
        source = Path(__file__).with_name(file).read_text()
        write = "cat"
        login = (
            'exec "$r/bin/uv" run --no-project --python "$r/venv/bin/python" '
            f'--with "pyjwt[crypto]==2.13.0" python -IB chatgpt/runner.py login {shlex.quote(get_product().name)}'
        )
    return (
        folder,
        prefix
        + f"""
mkdir -p {folder}
tmp=$(mktemp {folder}/runner.XXXXXXXX)
{write} > "$tmp" <<'LANGALPHA_RUNNER'
{source}
LANGALPHA_RUNNER
mv "$tmp" {folder}/{file}
tmp=$(mktemp {folder}/login.XXXXXXXX)
cat > "$tmp" <<'LANGALPHA_LOGIN'
{prefix}
{login} "${{1:-}}"
LANGALPHA_LOGIN
mv "$tmp" {folder}/login
""",
    )


async def _logout(user_id, change, link, computer, conn):
    current = await get_oauth_connection(user_id, CODEX_PROVIDER, conn=conn)
    active = (
        current is not None
        and current.get("computer_id") == str(change.computer_id)
        and current.get("relay_method") == change.method
    )
    # A restricted account can still remove its current sign-in. Never
    # clear another connection selected since the confirmation opened.
    if change.action == "remove" and (
        not active
        or not change.expected_account
        or current["account_id"] != change.expected_account
    ):
        raise OAuthRefusal(
            409, "connection_changed", "The active ChatGPT connection changed."
        )
    if active and change.action == "logout":
        raise OAuthRefusal(
            409,
            "computer_in_use",
            "Switch connections before signing out of the active account.",
        )
    result = await _run(
        link,
        command(computer, change.method, "logout", change.expected_account or ""),
        timeout=25,
        long=True,
    )
    if result.exit_code == 4:
        raise OAuthRefusal(409, "connection_changed", "The signed-in account changed.")
    if result.exit_code != 0:
        raise OAuthRefusal(
            409, "relay_setup_failed", "Start the computer and try again."
        )
    if change.method == "codex":
        return {"removed": True}
    return {"revoked": not result.stderr}


async def _route(user_id, conn=None):
    row = await get_oauth_connection(
        user_id, CODEX_PROVIDER, conn=conn, include_disabled=True
    )
    if row and row.get("computer_id"):
        return {
            key: row.get(key) for key in ("computer_id", "relay_method", "account_id")
        }
    return None


async def _require_revision(user_id: str, expected: str | None, conn=None):
    _, revision = await get_oauth_snapshot(user_id, CODEX_PROVIDER, conn=conn)
    if revision != expected:
        raise OAuthRefusal(
            409, "connection_changed", "The active ChatGPT connection changed."
        )


async def manage(user_id: str, change: Change) -> dict:
    # Compare with the choice seen before browser approval, even if the user
    # switched away and back. Older clients can only guard the SSH dial.
    previous = change.expected_revision
    if change.action == "select" and "expected_revision" not in change.model_fields_set:
        _, previous = await get_oauth_snapshot(user_id, CODEX_PROVIDER)
    cleanup = change.action in ("logout", "remove")
    async with channel(user_id, change.computer_id, cleanup=cleanup) as (
        link,
        computer,
    ):
        if change.action == "prepare":
            folder, script = await asyncio.to_thread(setup, computer, change.method)
            result = await _run(link, script, timeout=20)
            if result.exit_code != 0:
                raise OAuthRefusal(
                    409, "relay_setup_failed", "Start the computer and try again."
                )
            machine = _machine_id(computer)
            return {
                "machine_id": machine,
                "command": f"sh ~/.langalpha/computers/{shlex.quote(machine)}/{folder}/login",
            }

        if cleanup:
            # A remote logout is destructive. Keep it serialized with the
            # decision to use this sign-in, including on another worker.
            async with connection_change(user_id, _RELAY_LOCK) as conn:
                result = await _logout(user_id, change, link, computer, conn)
                patch = {KEY: None} if change.action == "remove" else {}
                await _store(user_id, patch, conn)
        else:
            # Skip stale approvals before contacting the provider. No pool
            # connection is held during the potentially slow model list read.
            await _require_revision(user_id, previous)
            data = await check(link, computer, change.method)
            async with connection_change(user_id, _RELAY_LOCK) as conn:
                await _require_revision(user_id, previous, conn)
                if (
                    change.expected_account
                    and change.expected_account != data.account_id
                ):
                    raise OAuthRefusal(
                        409, "relay_account_changed", "The signed-in account changed."
                    )
                selection = Selection(
                    computer_id=change.computer_id,
                    account_id=data.account_id,
                    method=change.method,
                    plan_type=data.plan_type,
                )
                await _store(user_id, {KEY: selection.model_dump(mode="json")}, conn)
                result = {"computer_id": str(change.computer_id)}
    await _changed(user_id)
    return result


async def check(link, computer, method: Method = "official"):
    result = await _run(
        link,
        command(computer, method, "check"),
        timeout=30,
        long=True,
    )
    if result.exit_code in (2, 127):
        raise OAuthRefusal(
            409, "relay_setup_failed", "Start the computer and set up ChatGPT again."
        )
    if result.exit_code == 3:
        raise OAuthRefusal(
            409,
            "relay_login_required",
            "Finish signing in on the computer and try again.",
        )
    if result.exit_code != 0:
        raise OAuthRefusal(
            503, "relay_unavailable", "Could not read ChatGPT models. Try again."
        )
    try:
        return Account.model_validate_json(result.stdout)
    except ValidationError:
        raise OAuthRefusal(
            409, "relay_setup_failed", "Set up ChatGPT again on the computer."
        ) from None


async def observe_plan(user_id: str, selection: Selection, plan_type: str | None):
    if not plan_type or len(plan_type) > 64 or plan_type == selection.plan_type:
        return
    if await update_relay_plan(
        user_id, selection.model_dump(mode="json", exclude_none=True), plan_type
    ):
        selection.plan_type = plan_type
        await invalidate_user_prefs_cache(user_id)


async def models(user_id: str, selection: Selection):
    async with channel(user_id, selection.computer_id) as (link, computer):
        data = await check(link, computer, selection.method)
    if data.account_id != selection.account_id:
        raise OAuthRefusal(
            409,
            "relay_account_changed",
            "Check the selected ChatGPT account in Settings.",
        )
    await observe_plan(user_id, selection, data.plan_type)
    return [
        {
            **({"slug": model} if isinstance(model, str) else model.model_dump()),
            "visibility": "list",
            "supported_in_api": True,
        }
        for model in data.models
    ]


async def usage(user_id: str, selection: Selection):
    from src.server.services.codex_usage import plan_reading

    if selection.method != "codex":
        raise ValueError("Only Codex reports plan usage")
    async with channel(user_id, selection.computer_id) as (link, computer):
        result = await _run(
            link,
            command(computer, "codex", "usage", selection.account_id),
            timeout=30,
            long=True,
        )
    if result.exit_code != 0:
        raise ValueError("Usage unavailable")
    data = json.loads(result.stdout)
    if data.get("account_id") != selection.account_id or not isinstance(
        data.get("rate_limit"), dict
    ):
        raise ValueError("No reading for the selected account")
    return plan_reading(data, datetime.now(timezone.utc))
