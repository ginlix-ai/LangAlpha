"""A per-gateway Linux installation, offered only on configured deployments."""

from __future__ import annotations

import logging
import re
import secrets
import shlex
from collections.abc import Callable
from importlib.resources import files

from src.config.cli import CLI_PACKAGE
from src.config.product import get_product
from src.config.ssh_release import helper_release
from src.server.database.computer import get_computers_for_user
from src.server.services.ssh_computers import ensure_client_key
from src.server.services.ssh_pairing import state
from src.server.services.ssh_tunnel_reach import tunnel_of
from src.server.services.ssh_tunnels import deployment_tunnel_name, tunnels_enabled

ARCHES = ("x86_64", "aarch64")


def available() -> bool:
    if not tunnels_enabled():
        return False
    try:
        artifacts = [helper_release(a) for a in ARCHES]
    except (OSError, KeyError, ValueError, TypeError):
        logging.getLogger(__name__).exception("Invalid Linux helper release")
        return False
    return any(a and (a.mirror or a.path.is_file()) for a in artifacts)


def package_available(base: str) -> bool:
    """Offer only links the installed helper accepts (debian/cli read_target)."""
    return (
        tunnels_enabled()
        and re.fullmatch(
            r"(?:https://(?:[a-zA-Z0-9.-]+|\[[a-fA-F0-9:]+\])|http://(?:127\.0\.0\.1|localhost|\[::1\]))"
            r"(?::[0-9]+)?(?:/[a-zA-Z0-9_.~-]+)*",
            base,
        )
        is not None
    )


def command(url: str) -> str:
    config = shlex.quote(
        state.curl_url_line(url.removesuffix("/script") + "/linux-helper")
    )
    return f"printf '%s\\n' {config} | curl -q -fsS -K - | sh"


def cli_command(token: str, base: str) -> str | None:
    """The same install through the CLI on npm, for the same pairing.

    ``@latest``, since npx runs an older copy already installed if the name
    alone would do. It names this server, since a saved sign-in or
    LANGALPHA_URL would otherwise send the machine to another.

    The token is in the environment, which only the login that runs it can
    read: any other could take it from an argument, and npm logs those.

    None in a build whose CLI goes by another name, since npm's is not that one.
    """
    if CLI_PACKAGE != "langalpha":
        return None
    return f"LANGALPHA_CODE={token} npx {CLI_PACKAGE}@latest connect --server {shlex.quote(base)}"


async def _keeps(pairing: state.PairingState) -> str:
    """The tunnels whose pairing the installer leaves alone, as an ERE of their ids.

    Reconnecting takes the place of any of the owner's but their other
    computers', so the command run on the wrong machine does not cut that one
    off. The script tells another account's by the key its record keeps.
    """
    if not pairing.computer_id:
        return ".+"
    return "|".join(
        tunnel
        for computer in await get_computers_for_user(pairing.user_id)
        if str(computer["computer_id"]) != pairing.computer_id
        and (tunnel := tunnel_of(computer))
    )


async def render(pairing: state.PairingState) -> str:
    url = state.script_url(pairing.token, pairing.base)
    deployment = await deployment_tunnel_name()
    artifacts = [helper_release(arch) for arch in ARCHES]
    owner_key = (await ensure_client_key(pairing.user_id))["public_key"]
    values = {
        "AMD_DIGEST": artifacts[0].digest if artifacts[0] else "",
        "ARM_DIGEST": artifacts[1].digest if artifacts[1] else "",
        "DEPLOYMENT": deployment,
        "MIRROR": next(a.mirror for a in artifacts if a),
        "PAIR_URL": url,
        "PAIR_TUNNEL": pairing.tunnel_id or "",
        "DOWNLOAD_CONFIG": state.curl_url_line(
            url.removesuffix("/script") + "/linux-helper/download"
        ),
        "REQUEST_ID": secrets.token_hex(12),
        "KEEPS": await _keeps(pairing),
        # Without its comment, which the record's line need not share.
        "OWNER_KEY": " ".join(owner_key.split()[:2]),
        "PRODUCT": get_product().name,
    }
    return fill("linux_helper.sh", values, shlex.quote)


def fill(script: str, values: dict[str, str], quote: Callable[[str], str]) -> str:
    """One of ``scripts/`` with each name in *values*, a word there, put in quoted,
    and another of them in place of each ``# include <name>`` line."""
    scripts = files(__package__) / "scripts"
    template = re.sub(
        r"^# include (\S+)\n",
        lambda m: (scripts / m[1]).read_text(),
        (scripts / script).read_text(),
        flags=re.M,
    )
    return re.sub(
        r"\b(" + "|".join(values) + r")\b", lambda m: quote(values[m[0]]), template
    )
