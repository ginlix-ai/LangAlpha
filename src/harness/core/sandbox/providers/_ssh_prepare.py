"""Wire contract for an offline upgrade over the computer's authenticated SSH login."""

from dataclasses import dataclass
import json
import re

from src.config.ssh_release import LinuxRelease, RuntimeBundle
from ..runtime import SandboxTransientError
from . import _ssh_bootstrap as bootstrap
from ._ssh_packages import runtime_imports
from ._ssh_transport import TRANSPORT_ERRORS, Link
from .ssh_errors import SSHConnectError

MAX_TIMEOUT = 1800  # Both helper subsystems bound detached work.


@dataclass(frozen=True)
class Request:
    """Keep the wire version, payload and expected receipt together."""

    payload: bytes
    operation: str
    target: str
    timeout: int
    browsing: bool


def request(
    computer: str,
    operation: str,
    source: str,
    active: str,
    release: LinuxRelease,
    plan: RuntimeBundle,
    receipt: dict,
    *,
    pin: str,
    timeout: int = MAX_TIMEOUT,
    reuse_finished: bool = True,
) -> Request:
    if not re.fullmatch("[a-f0-9]{32}", computer) or not re.fullmatch(
        "[a-f0-9]{32}", operation
    ):
        raise ValueError("Invalid helper operation")
    assert plan.groups and plan.partial and release.minimal and release.tools
    packs = {}
    for pack, entries in (
        (release.minimal, release.wheels["minimal"]),
        (
            plan.partial,
            {name: a.digest for name, a in plan.wheels[plan.partial].items()},
        ),
    ):
        packs[pack] = {}
        for name, digest in entries.items():
            hashes = [digest]
            if plan.reuse and digest in release.identities:
                hashes.append(release.identities[digest][1])
            packs[pack][name] = hashes
    target = bootstrap.preparation_stamp(plan)
    browsing = "browsing" in plan.groups
    browser_fields = {}
    if browsing:
        browser_fields = dict(
            private_links=True,
            reuse_finished=reuse_finished,
            ready=plan.fingerprint,
            browsers=bootstrap.layer_hashes(plan.groups)["browsers"],
        )
    body = json.dumps(
        dict(
            revision=bootstrap.RECIPE_REVISION,
            operation=operation,
            timeout=timeout,
            source=source,
            active=active,
            pin=pin,
            target=target,
            layer=bootstrap.package_layer(plan.groups, plan.digest),
            requirements=bootstrap.package_requirements(plan.groups),
            imports=runtime_imports(
                minimal=True, options=plan.groups - bootstrap.MINIMAL_GROUPS
            ),
            tools=release.tools,
            packs=packs,
            receipt=receipt,
            **browser_fields,
        ),
        separators=(",", ":"),
    ).encode()
    return Request(computer.encode() + b"\n" + body, operation, target, timeout, browsing)


async def send(link: Link, req: Request) -> str | None:
    """Fall back only when the helper could not have accepted this plan."""
    # The 32-byte computer ID and newline are outside the helper's JSON limit.
    if len(req.payload) > 33 + 256 * 1024:
        return None
    try:
        reply = await link.helper_prepare(
            req.payload, req.timeout, private_links=req.browsing
        )
    except (TimeoutError, *TRANSPORT_ERRORS) as exc:
        raise SandboxTransientError("Lost the package preparation reply.") from exc
    if reply is None:
        return None
    if reply.exit_code is None:
        raise SandboxTransientError("Helper disconnected during preparation.")
    if reply.exit_code in (75, 124, 137):
        raise SandboxTransientError("Package preparation was busy or timed out.")
    expected = f"{req.operation} {req.target} (prep-[a-zA-Z0-9]{{8}})"
    match = re.fullmatch(expected.encode(), reply.stdout.strip())
    if reply.exit_code or not match:
        raise SSHConnectError(
            "runtime_unavailable", "The helper could not verify the new environment."
        )
    return match[1].decode("ascii")
