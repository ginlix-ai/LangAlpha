"""Stage a pinned Linux release and join or install it under the machine lock."""

from __future__ import annotations

import asyncio
import contextlib
import json
import secrets
import shlex
from dataclasses import dataclass
from typing import TYPE_CHECKING, Awaitable, Callable

from src.config.ssh_release import Artifact, LinuxRelease, RuntimeBundle, RuntimeChoice
from . import _ssh_bootstrap as bootstrap
from . import _ssh_hold as hold
from . import _ssh_prepare
from ._ssh_connect import answered_by_helper
from ._ssh_packages import start_probe
from ._ssh_preflight import SYSTEM_PYTHON, inventory_script
from ._ssh_report import receipt_script, transfer_report
from ._ssh_room import check_room
from ._ssh_transport import SEND_ERRORS, TRANSPORT_ERRORS, FramedResult, Link
from .ssh_errors import SSHConnectError
from ..runtime import ProgressReporter, RuntimePhase, SandboxTransientError

if TYPE_CHECKING:
    from .ssh_runtime import SSHRuntime


async def _sample_transfers(
    link: Link,
    transfers: list[tuple[Artifact, str, asyncio.Task]],
    emit: Callable[[RuntimePhase, int], Awaitable[None]],
) -> None:
    """Sample only our temp files. Both HTTPS and SFTP write to these paths."""
    tasks = [task for _, _, task in transfers]
    while True:
        _, pending = await asyncio.wait(tasks, timeout=1)
        if not pending:
            return
        # One sample per path, even when a transfer has just been renamed.
        paths = shlex.join([path for _, path, _ in transfers])
        try:
            sizes = await link.run(
                f'for file in {paths}; do stat -c %s -- "$file" 2>/dev/null || echo 0; done',
                timeout=2,
                long=True,
            )
            partial = 0
            for (artifact, _, task), size in zip(
                transfers, sizes.stdout.split(), strict=True
            ):
                if task.done():
                    if task.result() != "cached":
                        partial += artifact.size
                else:
                    partial += min(artifact.size, max(0, int(size)))
        except Exception:
            # A busy connection or an unavailable stat must not stop a transfer.
            continue
        await emit("downloading", partial)


@dataclass
class RuntimeInstaller:
    runtime: SSHRuntime
    link: Link
    timeout: int
    report: ProgressReporter | None = None

    async def install(
        self, release: LinuxRelease, choice: RuntimeChoice, *, prepare_for: str | None = None
    ) -> FramedResult | None:
        """A job ID prepares a candidate. Only a normal start activates it."""
        run = self.runtime._run
        if release.minimal:
            system = (
                choice.reuse and (await run(self.link, SYSTEM_PYTHON)).strip() == "yes"
            )
            plan = release.plan(choice, system_python=system)
            digest = plan.digest
        else:
            assert release.runtime
            digest, plan = release.runtime, None
        want = plan.fingerprint if plan else bootstrap.recipe_hash(bundle=digest)
        source = None
        if (
            # Both helper protocols implement only the revision 2 layout.
            prepare_for is not None
            and plan and plan.partial and plan.groups
            and bootstrap.RECIPE_REVISION == 2
            and self.timeout <= _ssh_prepare.MAX_TIMEOUT
            and ("browsing" not in plan.groups or self.runtime._helper_prepare_browsing)
            and answered_by_helper(self.link.conn)
        ):
            source = release.plan(self.runtime._choice, system_python=plan.system_python).fingerprint
        check = bootstrap.stamp_check_script(
            self.runtime.id,
            plan.groups if plan else None,
            digest,
            check_shared=plan is not None,
            show_source=bool(source),
            # Only a start waits a failed update out. A switch is asked for now.
            held=hold.held_check(self.runtime.id, want) if prepare_for is None else "",
        )
        # Loading the profile's imports can take seconds on a cold machine.
        # Keep the shared control channel available for file operations.
        result = await self.runtime._run_transfer(self.link, check, timeout=30) if plan else await run(self.link, check)
        state, _, rest = result.strip().partition(" ")
        active = pin = ""
        if source:
            current, _, rest = rest.partition(" ")
            active, _, pin = rest.partition(" ")
            if current != source or not active or not pin:
                source = None
        if prepare_for is not None and state == "repair":
            raise SSHConnectError("runtime_unavailable", "Finish the pending repair first.")
        if state == "held" and not await hold.switching(self.runtime):
            return None
        if state == "current":
            if prepare_for is None:
                await hold.tell_owner(self.runtime, None)
            return None

        async def bootstrap_once(*, join: bool = False, receipt: str = "") -> FramedResult:
            script = bootstrap.bootstrap_script(
                lock_wait_s=max(self.timeout // 2, self.timeout - 30),
                computer=self.runtime.id,
                bundle="" if plan else digest,
                plan=plan,
                join_only=join,
                receipt=receipt,
                prepare_only=prepare_for is not None,
            )
            return await self.runtime._framed(
                self.link, script, timeout=self.timeout, computer=False
            )

        async def build() -> FramedResult | None:
            if state == "join":
                result = await bootstrap_once(join=True)
                if result.exit_code != bootstrap.JOIN_MISSED:
                    return result
            if plan:
                sources, rejected, downloaded = await self.stage(plan)
                report = transfer_report(release, choice, plan, sources, rejected, downloaded)
                if source and prepare_for is not None:
                    request = _ssh_prepare.request(
                        self.runtime.id, prepare_for, source, active, release, plan, report,
                        pin=pin, timeout=self.timeout, reuse_finished=state != "join",
                    )
                    deadline = asyncio.get_running_loop().time() + self.timeout
                    candidate = await _ssh_prepare.send(self.link, request)
                    if candidate:
                        if not request.browsing:
                            return None
                        return await self._finish_browsing(source, active, candidate, plan, deadline)
                return await bootstrap_once(receipt=receipt_script(report))
            await self.transfer(release.artifact(digest))
            return await bootstrap_once()

        if prepare_for is None:
            return await hold.install_or_keep(
                self.runtime, self.link, build(), want=want, probe=start_probe(plan),
                repair=rest if state == "repair" else "",
            )
        return await build()

    async def _finish_browsing(
        self, source: str, active: str, candidate: str, plan: RuntimeBundle, deadline: float
    ) -> FramedResult:
        """Share the helper's original time budget with the final launcher step."""
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise SandboxTransientError("Browser preparation timed out.")
        finish = bootstrap.finish_launchers(
            self.runtime.id, source, active, candidate, plan, max(0, int(remaining) - 1)
        )
        # A framed command normally gets a separate slot wait and run budget.
        try:
            async with asyncio.timeout_at(deadline):
                result = await self.runtime._framed(
                    self.link, finish, timeout=remaining, computer=False
                )
        except TimeoutError as exc:
            raise SandboxTransientError("Browser preparation timed out.") from exc
        if result.timed_out or result.exit_code in (None, 75):
            raise SandboxTransientError("Recheck the browser preparation.")
        return result

    async def stage_browser(self, release: LinuxRelease, requirements: dict[str, str]) -> None:
        """Only send pins the installed browser and this release agree on."""
        async def video(artifact: Artifact) -> None:
            # Recording is optional. A missing PyAV wheel must not cancel Chrome.
            with contextlib.suppress(Exception):
                await self.transfer(artifact)

        async with asyncio.TaskGroup() as tasks:
            for name, digest in release.browser.items():
                if requirements.get(name) == digest:
                    suffix = ".whl" if name == "pyav" else ".bin"
                    artifact = Artifact(digest, release.directory / (digest + suffix), release.mirror)
                    tasks.create_task(video(artifact) if name == "pyav" else self.transfer(artifact))

    async def stage(self, plan: RuntimeBundle) -> tuple[dict, dict, int]:
        link, timeout, report = self.link, self.timeout, self.report
        reused = downloaded = total = 0

        async def emit(phase: RuntimePhase, partial: int = 0) -> None:
            if report:
                # A lost progress channel must never fail the install.
                with contextlib.suppress(Exception):
                    async with asyncio.timeout(2):
                        await report(
                            dict(
                                phase=phase,
                                reused=reused,
                                downloaded=downloaded + partial,
                                total=total,
                            )
                        )

        await emit("checking")
        script = inventory_script(plan, stage=True, details=True)
        raw = await self.runtime._run_transfer(link, script, timeout=timeout)
        try:
            sources, rejected = json.loads(raw)
            if not all(isinstance(d, dict) and all(isinstance(v, str) for v in d.values())
                       for d in (sources, rejected)):
                raise ValueError
        except (ValueError, TypeError):
            sources, rejected = {}, {}
        needed = plan.transfers(set(sources))
        # A cheaper archive supersedes individual matches from discovery.
        for archive in needed.files:
            for wheel in plan.wheels.get(archive.digest, {}).values():
                sources.pop(wheel.digest, None)
        reused, total = needed.reused, needed.download_bytes
        await check_room(self.runtime, link, plan, total, timeout)
        batches = [needed.files[i : i + 4] for i in range(0, len(needed.files), 4)]
        if batches:
            await emit("downloading")
        last = asyncio.get_running_loop().time()
        for batch in batches:
            # Sample the same temporary files for HTTPS and SFTP. No extra
            # SSH round trip for a batch that finishes within one second.
            transfers = []
            try:
                async with asyncio.TaskGroup() as group:
                    for artifact in batch:
                        if report:
                            path = f"{self.runtime._home(link)}/.langalpha/downloads/{artifact.path.name}.{secrets.token_hex(12)}"
                            send = self.transfer(artifact, tmp=path)
                        else:
                            path = ""
                            send = self.transfer(artifact)
                        transfers.append((artifact, path, group.create_task(send)))
                    if report:
                        await _sample_transfers(link, transfers, emit)
            except ExceptionGroup as errors:
                # Keep the operator's missing-file or checksum error visible.
                raise errors.exceptions[0] from errors
            for a, _, task in transfers:
                if task.result() == "cached":
                    sources[a.digest] = f"{self.runtime._home(link)}/.langalpha/downloads/{a.path.name}"
                    total -= a.size
                    reused += a.packages or int(a.path.suffix == ".whl")
                else:
                    downloaded += a.size
            now = asyncio.get_running_loop().time()
            if now - last >= 1 and downloaded < total:
                await emit("downloading")
                last = now
        if total:
            await emit("downloading")
        await emit("installing")
        return sources, rejected, downloaded

    async def transfer(self, artifact: Artifact, *, tmp: str | None = None) -> str:
        link, timeout = self.link, self.timeout
        # A public mirror never gets a token. Any incomplete download stays
        # private until verified. Only the backend reads its local artifact.
        directory = f"{self.runtime._home(link)}/.langalpha/downloads"
        dest = f"{directory}/{artifact.path.name}"
        tmp = tmp or dest + "." + secrets.token_hex(12)
        q = shlex.quote
        check = f"""set -eu
umask 077
mkdir -p {q(directory)}
dest={q(dest)}
tmp={q(tmp)}
publish() {{
  # Never let mv treat a directory at the checksum path as a container.
  case "${{OSTYPE:-}}" in
    darwin*) [ ! -d "$dest" ] && mv -f "$tmp" "$dest" ;;
    *) mv -Tf "$tmp" "$dest" ;;
  esac || {{ echo "Cannot publish $dest" >&2; exit 1; }}
}}
valid() {{ [ -f "$1" ] && [ "$(sha256sum < "$1" | cut -d' ' -f1)" = {artifact.digest} ]; }}
"""
        result = await self.runtime._run_transfer(
            link,
            check
            + f"""
# Only our random-suffix uploads, long past the transfer timeout.
find {q(directory)} -maxdepth 1 -type f -name '{artifact.path.name}.{"[0-9a-f]" * 24}' -mtime +1 -delete 2>/dev/null || :
if valid "$dest"; then echo cached; exit 0; fi
mirror={q(artifact.mirror)}
if [ -s "$HOME/.langalpha/mirror" ]; then IFS= read -r mirror < "$HOME/.langalpha/mirror" || :; fi
case "$mirror" in
  https://*)
    trap 'rm -f "$tmp"' EXIT
    if curl -q --proto '=https' --connect-timeout 5 --max-time {min(timeout, 120)} -fsSL -o "$tmp" "${{mirror%/}}/{artifact.path.name}" &&
       valid "$tmp"; then publish; echo ready; fi ;;
esac
""",
            timeout=timeout + 5,
        )
        if result.strip() in {"ready", "cached"}:
            return result.strip()
        if not artifact.path.is_file():
            raise SSHConnectError(
                "runtime_unavailable",
                f"Copy {artifact.path.name} to ~/.langalpha/downloads/ on the computer and retry.",
            )
        try:
            await link.upload(str(artifact.path), tmp, timeout=timeout)
            result = await self.runtime._run_transfer(
                link,
                check
                + """
trap 'rm -f "$tmp"' EXIT
valid "$tmp" || { echo mismatch; exit 0; }
publish
""",
                timeout=timeout,
            )
        except BaseException as e:
            # A sibling may cancel us after SFTP closes but before the
            # verification shell has installed its cleanup trap.
            with contextlib.suppress(Exception):
                await self.runtime._run_transfer(link, f"rm -f -- {q(tmp)}", timeout=5)
            if isinstance(e, SEND_ERRORS) and not isinstance(e, TRANSPORT_ERRORS):
                raise SSHConnectError(
                    "runtime_unavailable",
                    f"Could not send a setup file to the computer ({e or type(e).__name__}). "
                    "Check its free space and connection.",
                ) from e
            raise
        if result.strip() == "mismatch":
            raise SSHConnectError(
                "runtime_unavailable",
                f"Runtime checksum mismatch. Copy a verified {artifact.path.name} "
                "to ~/.langalpha/downloads/ on the computer and retry.",
            )
        return "ready"
