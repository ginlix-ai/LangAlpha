"""Connecting a Windows PC: a Linux environment on it, made or already there,
that the Linux helper runs in, and a Windows task that keeps it running.

The machine is a Linux one to everything past this. What is Windows' own is
in the two scripts: which environment, keeping it up, and taking it all away.
"""

from __future__ import annotations

import re

from src.config.product import get_product
from src.config.ssh_release import Artifact, helper_release, windows_release
from src.server.database.computer import get_computer
from src.server.services.ssh_pairing import linux_helper, state
from src.server.services.ssh_tunnel_reach import tunnel_of
from src.server.services.ssh_tunnels import deployment_tunnel_name

#: PowerShell ends a single-quoted string at any of these.
_QUOTES = re.compile("(['\u2018\u2019\u201a\u201b])")


def available() -> bool:
    """Whether this server can connect a Windows PC: it serves, for one
    processor, the helper and an environment to run it in."""
    return linux_helper.available() and any(map(_image, linux_helper.ARCHES))


def _image(arch: str) -> Artifact | None:
    image, helper = windows_release(arch), helper_release(arch)
    served = [a for a in (image, helper) if a and (a.mirror or a.path.is_file())]
    return image if len(served) == 2 else None


def command(url: str) -> str:
    """One line for PowerShell, which keeps a file's scripts from running but
    not what is typed. The address holds the pairing's token; no process gets
    it as an argument."""
    return f"irm {quote(url.removesuffix('/script') + '/windows')} | iex"


def quote(value: str) -> str:
    return "'" + _QUOTES.sub(r"\1\1", value) + "'"


def message(text: str) -> str:
    return f"Write-Host {quote(text)} -ForegroundColor Red\n"


def environment_name(product: str) -> str:
    """What the environment is called in Windows, which takes only these."""
    return re.sub(r"[^A-Za-z0-9._]+", "-", product).strip("-._") or "Agent"


async def render(pairing: state.PairingState) -> str:
    url = state.script_url(pairing.token, pairing.base).removesuffix("/script")
    product = get_product().name
    computer = pairing.computer_id and await get_computer(pairing.computer_id)
    images = {arch: _image(arch) for arch in linux_helper.ARCHES}
    values = {
        "PRODUCT": product,
        "ENVIRONMENT": environment_name(product),
        "DEPLOYMENT": await deployment_tunnel_name(),
        "SERVER": pairing.base,
        "AMD_DIGEST": image.digest if (image := images["x86_64"]) else "",
        "ARM_DIGEST": image.digest if (image := images["aarch64"]) else "",
        "MIRROR": next(image.mirror for image in images.values() if image),
        "DOWNLOAD_CONFIG": state.curl_url_line(url + "/linux-helper/download"),
        "INSTALLER_CONFIG": state.curl_url_line(url + "/linux-helper"),
        "RECONNECTING": tunnel_of(computer) or "" if computer else "",
    }
    values["UNINSTALLER"] = linux_helper.fill("windows_uninstall.ps1", values, quote)
    return linux_helper.fill("windows.ps1", values, quote)
