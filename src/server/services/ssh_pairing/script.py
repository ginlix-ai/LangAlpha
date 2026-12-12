"""The script ``curl ... | sh`` runs on the machine.

Rendered per pairing from the parts in ``scripts/``, filled in by :func:`_fill`.
The tunnel part rides along only where this server runs a gateway, so a
script never reads or offers what its server could not use.
"""

from __future__ import annotations

import re
import shlex
from importlib.resources import files
from typing import Dict, Optional

from harness.config.core import SSHConfig
from src.config.product import get_product
from src.server.services.ssh_computers import ensure_client_key
from src.server.services.ssh_key_install import (
    converge_script,
    install_line,
    older_install_line,
)
from src.server.services.ssh_pairing import state
from src.server.services.ssh_tunnels import (
    TUNNEL_PARENT,
    UNINSTALL_SCRIPT,
    deployment_tunnel_name,
    tunnels_enabled,
)
from src.server.ssh_gateway.algorithms import KEX_ALGS as GATEWAY_KEX_ALGS

# The first line of the report's 202, which the script takes as its cue to
# connect out.
TUNNEL_CUE = "tunnel"
# Or to put the older form of the key's line in place of ours, and report again.
KEY_CUE = "older-key-line"

_SLOTS = re.compile(
    r"\b(PRODUCT|KEY|KEY_OLDER|CONVERGE|CONVERGE_OLDER|KEY_CUE|REPORT|TUNNEL_URL"
    r"|TUNNEL_DIR|TUNNEL_NAME|UNINSTALL_SCRIPT|TUNNEL_CUE|TUNNEL_KEX)\b"
)


def _part(name: str) -> str:
    return (files(__package__) / "scripts" / name).read_bytes().decode()


_HEAD, _BODY, _END = _part("head.sh"), _part("body.sh"), _part("end.sh")
_DIRECT = _HEAD + _part("head_direct.sh") + _BODY + _part("report.sh") + _END
_TUNNELED = _HEAD + _part("head_tunnel.sh") + _BODY + _part("tunnel.sh") + _END


def _fill(template: str, values: Dict[str, str]) -> str:
    """One pass, so a value is never itself searched for another slot."""
    return _SLOTS.sub(lambda m: values[m.group(1)], template)


async def pairing_key(token: str, settings: SSHConfig) -> Optional[str]:
    """The line the script would authorize, for a machine that pairs without it.

    LangAlpha's helper keeps the line in its own folder rather than
    ``~/.ssh/authorized_keys``, so it asks for the line alone. None once the
    pairing has expired.

    Raises:
        SSHUnavailable: As for :func:`ensure_client_key`.
    """
    pairing = await state.load(token)
    return None if pairing is None else await _key_line(pairing.user_id, settings)


async def _key_line(user_id: str, settings: SSHConfig) -> str:
    return install_line((await ensure_client_key(user_id))["public_key"], settings)


async def render_script(token: str, settings: SSHConfig) -> str:
    """The script for a live pairing, or one that says the command expired.

    Raises:
        SSHUnavailable: As for :func:`ensure_client_key`.
    """
    pairing = await state.load(token)
    if pairing is None:
        return f'#!/bin/sh\necho "{state.expired()}" >&2\nexit 1\n'
    public_key = (await ensure_client_key(pairing.user_id))["public_key"]
    key = install_line(public_key, settings)
    older = older_install_line(public_key, settings)
    pairing_url = state.script_url(token, pairing.base).removesuffix("/script")
    values = {
        # Unquoted: src/config/product.py refuses a name with a quote, backslash, $ or backtick.
        "PRODUCT": get_product().name,
        "KEY": shlex.quote(key),
        "KEY_OLDER": shlex.quote(older),
        # What makes each the one line for the key, as a start does.
        "CONVERGE": shlex.quote(converge_script(key)),
        "CONVERGE_OLDER": shlex.quote(converge_script(older)),
        "KEY_CUE": KEY_CUE,
        "REPORT": shlex.quote(state.curl_url_line(f"{pairing_url}/report")),
    }
    if not tunnels_enabled():
        return _fill(_DIRECT, values)
    name = await deployment_tunnel_name()
    values |= {
        "TUNNEL_URL": shlex.quote(state.curl_url_line(f"{pairing_url}/tunnel")),
        "TUNNEL_DIR": f"{TUNNEL_PARENT}/{name}",
        "TUNNEL_NAME": name,
        "UNINSTALL_SCRIPT": UNINSTALL_SCRIPT,
        "TUNNEL_CUE": TUNNEL_CUE,
        # The key exchanges the machine's ssh asks for, the gateway's own in
        # its order; the script keeps those that ssh has, and the gateway
        # agrees only on those its asyncssh offers.
        "TUNNEL_KEX": " ".join(GATEWAY_KEX_ALGS),
    }
    return _fill(_TUNNELED, values)
