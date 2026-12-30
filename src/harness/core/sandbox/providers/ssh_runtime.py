"""The runtime half of the SSH provider: one computer on a machine its owner brings.

The computer's folder and lifecycle are ``MachineFolderRuntime``'s; this is
how they reach the machine: the process's pooled connection, its SFTP channel
for files, sudo where a command needs root, and the machine's key line.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import secrets
import shlex
import stat
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

import asyncssh
import structlog

from harness.core.sandbox.providers._framed_stream import FramedStream
from harness.core.sandbox.providers._machine_folder import (
    LIST_MAX_ENTRIES,
    SHORT_S,
    UPLOAD_CONCURRENCY,
    MachineFolderRuntime,
    too_large,
)
from src.config.ssh_release import Artifact, RuntimeChoice, runtime_release
from . import _ssh_bootstrap as bootstrap
from ._ssh_health import diagnostic_script
from ._ssh_packages import runtime_probe
from ._ssh_installer import RuntimeInstaller
from ._ssh_preflight import SYSTEM_PYTHON, inventory, inventory_script
from ._ssh_report import inspect_script
from harness.core.sandbox.providers._ssh_authorized_key import (
    admits,
    converge_script,
    converged_line,
    is_dropbear,
    restricts,
)
from harness.core.sandbox.providers._ssh_connect import (
    SSHTarget,
    answered_by_helper,
    public_key_of,
    server_version,
)
from harness.core.sandbox.providers._ssh_hold import HELD_SH
from harness.core.sandbox.providers._ssh_pool import pool
from harness.core.sandbox.providers._ssh_shell import (
    SUDO_CHECK,
    hold_awake_script,
    stop_script,
)
from harness.core.sandbox.providers._ssh_stream import SSHStream
from harness.core.sandbox.providers._ssh_transport import (
    TRANSPORT_ERRORS,
    FramedResult,
    Link,
    STREAM_OPEN_S,
    ScriptLost,
    ScriptResult,
    SlotWaitTimeout,
    run_framed,
    write_atomic,
)
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from harness.core.sandbox.runtime import (
    runtime_progress,
    DOWNLOAD_MAX_BYTES,
    STREAM_CHUNK_BYTES,
    ExecResult,
    PreviewInfo,
    RuntimeState,
    RuntimeHealth,
    AssetRepair,
    BrowserArtifactProvider,
    SandboxHostUnavailableError,
    SandboxTransientError,
)
from src.utils.refusals import refused

logger = structlog.get_logger(__name__)

SUPPORTED_ARCHES = {
    "x86_64": "x86_64",
    "amd64": "x86_64",
    "aarch64": "aarch64",
    "arm64": "aarch64",
}
SUPPORTED_OS = ("Linux", "Darwin")
# A file call that moves data may take SHORT_S plus this long per byte, so
# a machine whose file server hangs fails the call rather than holding it.
_SFTP_MIN_RATE = 128 * 1024


# What a create or start tells the server its owner should know of the key's
# line on the machine: a sentence, or None for nothing. Registered once per
# worker by the server, as the client key loader is.
KeyLineNoticer = Callable[[SSHTarget, "str | None"], Awaitable[None]]
_key_line_noticer: KeyLineNoticer | None = None

# Why a machine's line keeps no ``login_from``, for its owner.
_NO_FROM_ON_DROPBEAR = (
    "This machine's SSH server is Dropbear, which cannot limit the addresses "
    "a key logs in from, so our key logs in to it from any address, where "
    "this service asks that it log in only from its own. OpenSSH can hold it "
    "to them."
)


def set_key_line_noticer(noticer: KeyLineNoticer | None) -> None:
    """Register how this worker records what the owner is told of a line."""
    global _key_line_noticer
    _key_line_noticer = noticer


class _ConnectionLost(SandboxTransientError):
    """The connection died under a call."""


class SSHRuntime(MachineFolderRuntime[Link], BrowserArtifactProvider, AssetRepair):
    """Runtime over one computer on an SSH machine, reached through the pool.

    Holds no connection of its own: every call takes the process's pooled
    connection to the machine, dialing it if needed, so building one does no
    I/O and many runtimes of one computer cost one connection. A ``delete``
    leaves the connection open for the removal's own steps after it, which
    close it (``ssh.removal_link``).
    """

    noun = "SSH computer"
    provider = "ssh"
    verify_on_reconnect = False

    def __init__(
        self,
        *,
        target: SSHTarget,
        sandbox_id: str,
        working_dir: str,
        load_key: Callable[[], Awaitable[str]],
        bootstrap_timeout: int,
        helper_prepare_browsing: bool = False,
        login_from: tuple[str, ...] = (),
        choice: RuntimeChoice = RuntimeChoice(),
    ) -> None:
        super().__init__(
            sandbox_id=sandbox_id,
            working_dir=working_dir,
            bootstrap_timeout=bootstrap_timeout,
        )
        self._target = target
        self._load_key = load_key
        self._login_from = login_from
        self._helper_prepare_browsing = helper_prepare_browsing
        self._choice = choice
        self._release_arch = None

    @property
    def _host(self) -> str:
        return self._target.host

    def _home(self, link: Link) -> str:
        assert link.facts is not None
        return link.facts.home

    def _user(self, link: Link) -> str:
        return self._target.username

    def _log_fields(self) -> dict[str, Any]:
        return {"target": self._target.label, "sandbox_id": self._id}

    async def login_home(self) -> str:
        """The login user's home, which ``~`` names on the machine."""
        return self._home(await self._link())

    async def login_config_home(self) -> str:
        link = await self._link()
        assert link.facts is not None
        return link.facts.config_home

    # -- Connections --

    async def _connect(self) -> Link:
        """The pooled connection, on a machine that can host a computer.

        Raises:
            SSHConnectError: As the pool raises it, or ``unsupported``.
        """
        link = await pool().link(self._target, self._load_key)
        facts = link.facts
        assert facts is not None
        if facts.os not in SUPPORTED_OS or facts.arch not in SUPPORTED_ARCHES:
            raise SSHConnectError(
                "unsupported",
                f"{self._target.host} runs {facts.os} on {facts.arch}; only Linux "
                "or macOS on x86_64 or arm64 can host a computer.",
            )
        if self._choice.profile == "minimal" and self._release_arch != facts.arch:
            release = runtime_release(facts.arch)
            if release and release.minimal:
                self.full_only_imports = release.full_only_imports
                self._release_arch = facts.arch
        return link

    async def link(self) -> Link:
        """The computer's pooled connection, for work that runs its own
        channels on it (a Claude Code turn's CLI)."""
        return await self._link()

    async def _link(self) -> Link:
        """``_connect`` for a call on a running computer: an unreachable
        machine is a transient failure the reconnect path decides about."""
        try:
            return await self._connect()
        except SSHConnectError as e:
            if e.answered:
                raise
            raise SandboxTransientError(str(e)) from e

    async def _lifecycle_link(self) -> Link:
        """``_connect`` for a create, a start or a state read, which name an
        unreachable machine as such."""
        try:
            return await self._connect()
        except SSHConnectError as e:
            if e.answered:
                raise
            raise SandboxHostUnavailableError(self._id, e.for_owner) from e

    async def _on_live_link(self, step: Callable[[Link], Awaitable[Any]]) -> Any:
        """Run a start or a state read, again on a new connection if the pooled
        one died under it.

        A connection left idle while the machine went away reads as open until
        its keepalive gives up, and only a new dial says whether the machine
        is there. Both steps are safe to run twice.
        """
        link = await self._lifecycle_link()
        try:
            return await step(link)
        except _ConnectionLost:
            return await step(await self._lifecycle_link())

    def _lost(self, link: Link, e: BaseException) -> SandboxTransientError:
        if not link.usable or isinstance(e, asyncssh.DisconnectError):
            pool().evict(link)
        elif isinstance(e, asyncssh.ChannelOpenError):
            if link.refusals >= 2:
                # It works but keeps refusing channels: sshd holds sessions
                # of it that we no longer count.
                pool().shed(link)
            return _ConnectionLost(f"{self._target.host} refused a channel: {e}")
        return _ConnectionLost(
            f"Lost the connection to {self._target.host}: {e or type(e).__name__}"
        )

    async def _script(
        self, link: Link, script: str, *, timeout: float = SHORT_S,
        root: bool = False, long: bool = False,
    ) -> ScriptResult:
        """Run a management script, a slow one or a lost connection raised as
        the transient failure a caller may retry."""
        try:
            return await link.run(script, timeout=timeout, root=root, long=long)
        except TimeoutError as e:
            raise SandboxTransientError(
                f"{self._target.host} did not finish a command within {int(timeout)} seconds"
            ) from e
        except TRANSPORT_ERRORS as e:
            raise self._lost(link, e) from e

    async def _run_transfer(self, link: Link, script: str, *, timeout: float) -> str:
        """Keep the pooled control slot free for sibling computers' state reads."""
        result = await self._script(link, script, timeout=timeout, long=True)
        return self._checked_stdout(result)

    async def run_on_machine(self, script: str, *, timeout: float) -> str:
        """A script's output, for work on the machine itself: it runs whether
        or not the computer there is started, which ``exec`` refuses."""
        return await self._run_transfer(await self._link(), script, timeout=timeout)

    async def stage_file(self, artifact: Artifact, *, timeout: int) -> None:
        """Put a release file in the machine's ``~/.langalpha/downloads``,
        verified, from the mirror or else from this server's copy."""
        await RuntimeInstaller(self, await self._link(), timeout).transfer(artifact)

    async def prepare_browser(self, requirements: dict[str, str]) -> None:
        link = await self._link()
        facts = link.facts
        release = runtime_release(facts.arch) if facts and facts.os == "Linux" else None
        if release and release.browser:
            await RuntimeInstaller(self, link, self._bootstrap_timeout).stage_browser(release, requirements)

    # -- Lifecycle --

    def _profiles(self, link: Link) -> bool:
        facts = link.facts
        release = runtime_release(facts.arch) if facts and facts.os == "Linux" else None
        return bool(release and release.minimal)

    def _probe(self, link: Link, *, thorough: bool = False) -> str:
        return runtime_probe(minimal=self._choice.profile == "minimal", options=self._choice.options, thorough=thorough) + f"""
D={shlex.quote(self._dir(link))}
r=; read -r r < "$D/{bootstrap.RUNTIME_RECORD}" 2>/dev/null || :
case "$r" in {bootstrap.NO_RUNTIME}) R=/dev/null ;; *) R="$HOME/{bootstrap.RUNTIMES}/$r" ;; esac
"""

    async def get_state(self) -> RuntimeState:
        state = await super().get_state()
        if self.verify_on_reconnect and state == RuntimeState.RUNNING:
            async def verified(link: Link) -> bool:
                if not self._profiles(link):
                    return True
                script = self._probe(link) + HELD_SH + 'if ! repair_due && healthy "$R"; then echo ok; fi'
                return (await self._run_transfer(link, script, timeout=30)).strip() == "ok"

            if not await self._on_live_link(verified):
                # The ordinary start path performs one locked, staged repair.
                state = RuntimeState.STOPPED
                self._set_state(state)
        self.verify_on_reconnect = False
        return state

    async def system_dependencies(self) -> bytes | None:
        """Only a refused subsystem means unsupported. The server validates the wire document."""

        async def inspect(link: Link) -> bytes | None:
            try:
                result = await link.helper_inventory()
                if result is None:
                    return None
                if result.exit_code != 0 or result.stdout_bytes != len(result.stdout):
                    raise SandboxTransientError("Incomplete helper inventory.")
                return result.stdout
            except TimeoutError as exc:
                raise SandboxTransientError("Could not read helper inventory.") from exc
            except TRANSPORT_ERRORS as exc:
                raise self._lost(link, exc) from exc

        return await self._on_live_link(inspect)

    async def runtime_details(self) -> dict:
        link = await self._link()
        if not self._profiles(link):
            raise SSHConnectError("runtime_unavailable", "Configurable runtime required.")
        release = runtime_release(link.facts.arch)
        raw = await self._run_transfer(link, self._probe(link) + inspect_script(self._working_dir), timeout=15)
        details = json.loads(raw)
        details["options"] = {
            k: sorted(w.split("-")[0] for w in names)
            for k, names in release.options.items()
        }
        return details

    async def preview_install(self, options: tuple) -> dict:
        link = await self._link()
        if not self._profiles(link):
            raise SSHConnectError("runtime_unavailable", "Configurable runtime required.")
        release = runtime_release(link.facts.arch)
        choice = RuntimeChoice("minimal" if options else "full", self._choice.reuse, options)
        if options and not release.options:
            raise SSHConnectError("runtime_unavailable", "Selection unavailable on this release.")
        plan = release.plan(choice, system_python=False)
        script = (SYSTEM_PYTHON if choice.reuse else "") + "echo inventory\n" + inventory_script(plan, stage=False)
        raw = await self._run_transfer(link, script, timeout=30)
        system, _, result = raw.partition("inventory\n")
        plan = release.plan(choice, system_python=system.strip() == "yes")
        found = inventory(result)
        transfer = plan.transfers(found or set())
        return dict(download_bytes=transfer.download_bytes, reused=transfer.reused,
                    system_python=plan.system_python, estimated=found is not None)

    async def prepare_upgrade(self, options: tuple = (), *, operation: str) -> None:
        """Build under the machine lock without changing the active record."""
        async def prepare(link: Link) -> None:
            facts = link.facts
            release = runtime_release(facts.arch) if facts and facts.os == "Linux" else None
            if not release or not release.minimal:
                raise SSHConnectError("runtime_unavailable", "Full runtime unavailable.")
            if options and not release.options:
                raise SSHConnectError("runtime_unavailable", "Selection unavailable on this release.")
            installer = RuntimeInstaller(self, link, self._bootstrap_timeout)
            result = await installer.install(
                release, RuntimeChoice("minimal" if options else "full", self._choice.reuse, options),
                prepare_for=operation,
            )
            if result and (result.timed_out or result.exit_code != 0):
                raise SSHConnectError("runtime_unavailable", "Could not prepare this environment. Try again.")

        await self._on_live_link(prepare)

    async def check_installation(self, config_dir=None) -> RuntimeHealth:
        """Use the recorded interpreter even when the machine's PATH works."""
        link = await self._link()
        if not self._profiles(link):
            raise SSHConnectError("runtime_unavailable", "This machine needs a Linux release with runtime profiles.")
        script = self._probe(link, thorough=True) + f"""
if python_ok "$R"; then
  echo python
  if packages_ok "$R"; then echo packages; fi
fi
if tools_ok "$R"; then echo tools; fi
if cd {shlex.quote(self._working_dir)}; then
  "$R/venv/bin/python" -IB - <<'PYTHON' 2>/dev/null || :
{await asyncio.to_thread(diagnostic_script, config_dir)}
PYTHON
fi
"""
        passed = (await self._run_transfer(link, script, timeout=45)).splitlines()
        return RuntimeHealth(
            python="python" in passed, packages="packages" in passed,
            tools="tools" in passed, files="files" in passed, browser="browser" in passed,
        )

    async def request_repair(self) -> None:
        """A start can run on another worker. Keep the request with the record."""
        link = await self._link()
        if not self._profiles(link):
            raise SSHConnectError("runtime_unavailable", "This machine needs a Linux release with runtime profiles.")
        directory = shlex.quote(self._dir(link))
        marker = f"{directory}/{bootstrap.REPAIR_REQUEST}"
        await self._run(link, f"umask 077; echo {secrets.token_hex(16)} > {marker}.new && mv -f {marker}.new {marker}")

    async def asset_state(self, receipt: str, limit: int) -> tuple[bytes, str]:
        link = await self._link()
        marker = f"{shlex.quote(self._dir(link))}/{bootstrap.REPAIR_ASSETS}"
        path = shlex.quote(receipt)
        raw = await self._run(link, f"""
if [ -f {path} ]; then head -c {limit + 1} {path} | base64; fi
printf ':'
if [ -f {marker} ]; then head -c 32 {marker}; fi
""")
        encoded, _, token = raw.partition(":")
        data = base64.b64decode(encoded)
        return (data if len(data) <= limit else b""), token.strip()

    async def finish_asset_repair(self, request: str, config_dir=None) -> None:
        # Recheck the published receipt as well as the installed bytes.
        # The browser remains optional, including on headless machines.
        report = await self.check_installation(config_dir)
        verified = all(report[key] for key in ("python", "packages", "tools", "files"))
        # A completed but unhealthy install needs an explicit retry. Avoid
        # reinstalling it and blocking every subsequent workspace sync.
        if not verified:
            logger.warning("SSH repair failed verification", report=report)

        # A later repair may have replaced this marker in the meantime.
        link = await self._link()
        marker = f"{shlex.quote(self._dir(link))}/{bootstrap.REPAIR_ASSETS}"
        await self._run(link, f"""
exec 9>"$HOME/{bootstrap.STATE_DIR}/{bootstrap.LOCK_FILE}"
{bootstrap.LOCK_SH}
lock 30 || exit 1
if [ -f {marker} ] && [ "$(cat {marker})" = {shlex.quote(request)} ]; then
  {f"rm -f {marker} {marker}.failed" if verified else f"mv -f {marker} {marker}.failed"}
fi
""")

    async def stop(self, timeout: int = 60, *, force: bool = False) -> None:
        await super().stop(timeout, force=force)
        pool().retire(self._target, only_if_idle=True)

    async def hold_awake(self, seconds: int) -> bool:
        """A Mac sleeps when left alone, and the turn's next call then finds it
        gone. The hold is a timed ``caffeinate``, so one the server stops
        renewing (a turn that ended, a server that died) lets go by itself."""
        link = await self._link()
        if link.facts is None or link.facts.os != "Darwin":
            return False
        await self._run(link, hold_awake_script(seconds))
        return True

    def _refuse_root(self, link: Link, result: ScriptResult) -> None:
        # Sudo makes the root only where the user cannot (``root_dir_script``),
        # and a script with no exit status lost its channel.
        if result.exit_code is None:
            raise self._lost(
                link, ConnectionError("the command ended without a status")
            )
        super()._refuse_root(link, result)

    async def _install_runtime(self, link: Link, timeout: int) -> FramedResult | None:
        facts = link.facts
        release = runtime_release(facts.arch) if facts and facts.os == "Linux" else None
        if self._choice != RuntimeChoice() and not (release and release.minimal):
            raise SSHConnectError("runtime_unavailable", "This machine needs a Linux release with runtime profiles.")
        if not release:
            return await super()._install_runtime(link, timeout)
        self.full_only_imports = release.full_only_imports if self._choice.profile == "minimal" else frozenset()
        installer = RuntimeInstaller(self, link, timeout, runtime_progress.get())
        return await installer.install(release, self._choice)

    async def _prepare(self, link: Link) -> None:
        await self._ensure_key_line(link)

    async def _ensure_key_line(self, link: Link) -> None:
        """Make the machine's one line for the client key the one its sshd
        takes (``converged_line``): every create and start, so a change to
        the line or to ``login_from`` reaches the machines already added.

        A line the owner changed by hand is theirs to keep. A line that would
        not admit this very connection is left as it is, so a ``login_from``
        missing the address the deployment now connects from never locks it
        out; for the same reason, a server whose options are not known keeps
        the line it has, and Dropbear, which has no ``from=``, keeps its own
        when ``login_from`` is set, its owner told so. Best effort: the owner
        may keep the file read only, and the computer starts all the same.
        """
        assert link.facts is not None
        seen_from = link.facts.client_address
        if not admits(self._login_from, seen_from):
            logger.warning(
                "SSH login_from does not include the address the machine sees "
                "this deployment at; its key line was left as it is",
                target=self._target.label,
                sandbox_id=self._id,
                seen_from=seen_from or None,
            )
            return
        version = server_version(link.conn)
        note = None
        try:
            line = converged_line(
                public_key_of(await self._load_key()), self._login_from, version
            )
            if line is not None:
                outcome = (await self._run(link, converge_script(line))).strip()
                if outcome == "updated":
                    logger.info(
                        "Brought the SSH key line up to date",
                        target=self._target.label,
                        sandbox_id=self._id,
                    )
                elif outcome == "skipped":
                    refused(
                        logger,
                        "ssh.key_line_kept",
                        "The SSH key line on %s (sandbox %s) was changed by hand, "
                        "so it was kept as it is rather than made the current one",
                        self._target.label,
                        self._id,
                        key=self._target.label,
                    )
                if not restricts(version):
                    refused(
                        logger,
                        "ssh.key_install_fallback",
                        "The SSH server on %s (%r, sandbox %s) predates the "
                        "restricted key line (restrict, port-forwarding: OpenSSH "
                        "7.2 or later, never Dropbear), so its key line is the "
                        "older form, with only agent and X11 forwarding off",
                        self._target.label,
                        version[:80],
                        self._id,
                        key=self._target.label,
                    )
            elif self._login_from and is_dropbear(version):
                note = _NO_FROM_ON_DROPBEAR
                refused(
                    logger,
                    "ssh.login_from_unenforced",
                    "The SSH server on %s (%r, sandbox %s) is Dropbear, which "
                    "takes no key line that keeps sandbox.ssh.login_from; its key "
                    "line was left as it is, admitting any address",
                    self._target.label,
                    version[:80],
                    self._id,
                    key=self._target.label,
                )
            elif self._login_from and not answered_by_helper(link.conn):
                refused(
                    logger,
                    "ssh.key_line_kept",
                    "The SSH server on %s (%r, sandbox %s) is neither OpenSSH nor "
                    "Dropbear, so its key line was left as it is, and "
                    "sandbox.ssh.login_from may not reach it",
                    self._target.label,
                    version[:80],
                    self._id,
                    key=self._target.label,
                )
        except SandboxTransientError:
            # A lost connection is the start's to retry.
            raise
        except (RuntimeError, ValueError) as e:
            logger.warning(
                "Could not bring the SSH key line up to date",
                target=self._target.label,
                sandbox_id=self._id,
                error=str(e) or type(e).__name__,
            )
            return
        await self._tell_owner(note)

    async def _tell_owner(self, note: str | None) -> None:
        noticer = _key_line_noticer
        if noticer is None:
            return
        try:
            await noticer(self._target, note)
        except Exception as e:  # noqa: BLE001 - what the owner is shown, never worth a start
            logger.warning(
                "Could not record what the owner is told of the SSH key line",
                target=self._target.label,
                sandbox_id=self._id,
                error=str(e) or type(e).__name__,
            )

    async def _stop_processes(self, link: Link) -> str:
        out = await super()._stop_processes(link)
        if "has-root" in out and await self._has_sudo(link):
            await self._run(link, stop_script(self._dir(link), root=True), root=True)
        return out

    # -- Execution --

    async def _send_framed(
        self, link: Link, script: str, *, computer_dir: str, timeout: float, root: bool
    ) -> FramedResult:
        """Dialing again once if the channel never opened. A command that may
        have reached the machine is never sent twice."""
        for attempt in range(2):
            try:
                return await run_framed(
                    link, script, computer_dir=computer_dir, timeout=timeout, root=root
                )
            except ScriptLost as e:
                pool().evict(e.link)
                raise SandboxTransientError(
                    f"Lost the connection to {self._target.host} while a command "
                    "ran; it may still be running there."
                ) from e
            except TRANSPORT_ERRORS as e:
                if attempt:
                    raise self._lost(link, e) from e
                refused = link.usable and isinstance(e, asyncssh.ChannelOpenError)
                if refused and link.refusals < 2:
                    # The connection is fine but refused a channel: sshd allows
                    # fewer sessions than we assume. A moment frees one.
                    await asyncio.sleep(0.5)
                    continue
                if refused:
                    pool().shed(link)
                else:
                    pool().evict(link)
                link = await self._link()
        raise AssertionError("unreachable")  # pragma: no cover

    async def exec_as_root(
        self, command: str, timeout: int = 60, env: dict[str, str] | None = None
    ) -> ExecResult:
        link = await self._link()
        assert link.facts is not None
        if link.facts.uid == 0:
            return await self.exec(command, timeout, env=env)
        if not await self._has_sudo(link):
            if link.facts.sudo_needs_tty:
                raise RuntimeError(
                    f"Running this as root on {self._target.host} needs sudo, and "
                    f"sudo for {self._target.username} requires a terminal "
                    "(requiretty in sudoers), which commands here do not have."
                )
            raise RuntimeError(
                f"Running this as root on {self._target.host} needs passwordless "
                f"sudo for {self._target.username}, which is not set up."
            )
        return await self._exec(command, timeout, env=env, root=True)

    async def _spawn_framed(self, link: Link, script: str) -> FramedStream:
        """On a channel of its own, which holds a command slot until the
        stream is closed. A connection too busy to open one in time is a
        transient failure, the connection left as it is."""
        try:
            process = await link.open_stream(script)
        except SlotWaitTimeout as e:
            raise SandboxTransientError(
                f"No channel to {self._target.host} opened for a stream within "
                f"{STREAM_OPEN_S} seconds: other commands hold every one, or the machine did not answer"
            ) from e
        except TRANSPORT_ERRORS as e:
            raise self._lost(link, e) from e
        return SSHStream(self, process, host=link.host, kill_link=self.link)

    async def _has_sudo(self, link: Link) -> bool:
        facts = link.facts
        assert facts is not None
        if facts.uid == 0:
            return True
        if facts.has_sudo is None:
            result = await self._script(link, SUDO_CHECK)
            facts.has_sudo = result.exit_code == 0
            facts.sudo_needs_tty = not facts.has_sudo and b"tty" in result.stdout
        return facts.has_sudo

    # -- File I/O --

    @contextlib.asynccontextmanager
    async def _sftp(
        self, link: Link, path: str, *, timeout: float | None = SHORT_S
    ) -> AsyncIterator[asyncssh.SFTPClient]:
        """The connection's SFTP client, its errors raised as the runtime's.

        *timeout* bounds the whole block; None leaves each call in it to
        bound its own. A channel that died or let a call run past its
        deadline is forgotten by the client it was, so the next call opens
        another while a sibling's new one is kept. One that would not open
        sheds the connection, which may be holding it half open.
        """
        sftp: asyncssh.SFTPClient | None = None
        try:
            async with link.in_use():
                sftp = await link.sftp()
                async with asyncio.timeout(timeout):
                    yield sftp
        except TimeoutError as e:
            if sftp is None:
                pool().shed(link)
            else:
                link.drop_sftp(sftp)
            raise SandboxTransientError(
                f"{self._target.host} did not answer a file call on {path} in time"
            ) from e
        except asyncssh.SFTPNoSuchFile as e:
            raise FileNotFoundError(path) from e
        except asyncssh.SFTPPermissionDenied as e:
            raise PermissionError(f"Permission denied: {path}") from e
        except (asyncssh.SFTPConnectionLost, asyncssh.SFTPNoConnection) as e:
            if sftp is not None:
                link.drop_sftp(sftp)
            raise self._lost(link, e) from e
        except TRANSPORT_ERRORS as e:
            raise self._lost(link, e) from e

    async def _read_bytes(self, link: Link, path: str, *, cap: int) -> bytes:
        """The file at *path*, refused past *cap* bytes.

        asyncssh sizes a whole read by the file's stat, so an uncapped one
        holds whatever size the machine claims, in the memory every other
        user's turns share.

        Raises:
            OSError: ``EFBIG``, the file is larger than *cap*.
        """
        async with self._sftp(link, path) as sftp:
            size = (await sftp.stat(path)).size or 0
        if size > cap:
            raise too_large(path, size, cap)
        async with self._sftp(link, path, timeout=_transfer_s(size)) as sftp:
            async with await sftp.open(path, "rb", encoding=None) as f:
                data = await f.read(cap + 1)
        if len(data) > cap:
            raise too_large(path, len(data), cap)
        return data

    async def _write_private(
        self, link: Link, directory: str, files: Mapping[str, bytes]
    ) -> None:
        async with self._sftp(link, directory) as sftp:
            for name, data in files.items():
                await write_atomic(sftp, f"{directory}/{name}", data, mode=0o600, parents=False)

    def transfer_deadline_s(self, size: int | None) -> float:
        # SFTP lets a transfer run as slow as _SFTP_MIN_RATE.
        moved = DOWNLOAD_MAX_BYTES if size is None else size
        return max(super().transfer_deadline_s(size), 60 + _transfer_s(moved))

    def upload_files_deadline_s(self, sizes: Sequence[int]) -> float:
        # upload_files sends UPLOAD_CONCURRENCY files at once, each under its
        # own _transfer_s, so the batch ends within the bound of list
        # scheduling: their sum spread over the slots, plus the longest one.
        if not sizes:
            return super().upload_files_deadline_s(sizes)
        bounds = [_transfer_s(size) for size in sizes]
        batch = sum(bounds) / UPLOAD_CONCURRENCY + max(bounds)
        return max(super().upload_files_deadline_s(sizes), 60 + batch)

    async def upload_file(self, content: bytes, dest_path: str) -> None:
        link = await self._ensure_running()
        timeout = _transfer_s(len(content))
        async with self._sftp(link, dest_path, timeout=timeout) as sftp:
            await write_atomic(
                sftp, dest_path, bytes(content), mode=self._upload_mode(dest_path)
            )

    async def upload_files(self, files: list[tuple[bytes | str, str]]) -> None:
        if not files:
            return
        link = await self._ensure_running()
        gate = asyncio.Semaphore(UPLOAD_CONCURRENCY)

        async def one(source: bytes | str, dest: str) -> None:
            if isinstance(source, str):
                source = await asyncio.to_thread(_read_local, source)
            timeout = _transfer_s(len(source))
            async with gate, self._sftp(link, dest, timeout=timeout) as sftp:
                await write_atomic(sftp, dest, source, mode=self._upload_mode(dest))

        async with link.in_use():
            await asyncio.gather(*(one(src, dest) for src, dest in files))

    async def download_file_stream(self, path: str) -> AsyncIterator[bytes]:
        link = await self._ensure_running()
        # Each call is bounded on its own: a deadline around the stream would
        # also run while the reader holds a chunk.
        async with self._sftp(link, path, timeout=None) as sftp:
            async with asyncio.timeout(SHORT_S):
                f = await sftp.open(path, "rb", encoding=None)
            try:
                offset = 0
                while True:
                    async with asyncio.timeout(_transfer_s(STREAM_CHUNK_BYTES)):
                        chunk = await f.read(STREAM_CHUNK_BYTES, offset)
                    if not chunk:
                        return
                    offset += len(chunk)
                    yield chunk
            finally:
                with contextlib.suppress(Exception):
                    async with asyncio.timeout(SHORT_S):
                        await f.close()

    async def list_files(self, directory: str) -> list[dict[str, Any]]:
        link = await self._ensure_running()
        entries: list[dict[str, Any]] = []
        async with self._sftp(link, directory) as sftp:
            # Read as the entries come, and cut off: a machine's file server
            # could send them without end.
            async with contextlib.aclosing(sftp.scandir(directory)) as names:
                async for name in names:
                    if name.filename in (".", ".."):
                        continue
                    if len(entries) == LIST_MAX_ENTRIES:
                        logger.warning(
                            "SSH directory listing cut short",
                            target=self._target.label,
                            sandbox_id=self._id,
                            entries=LIST_MAX_ENTRIES,
                        )
                        break
                    entries.append(_entry(name))
        return entries

    # -- Preview URLs --

    async def get_preview_url(self, port: int, expires_in: int = 3600) -> PreviewInfo:
        """A loopback port on this server that reaches *port* on the machine.

        The forward belongs to this process's connection, so the URL works
        only here and only while the connection lasts; the server proxies it
        and asks again for each request.
        """
        if not 1 <= port <= 65535:
            raise ValueError(f"Invalid port: {port}")
        link = await self._link()
        try:
            async with link.in_use():
                local = await link.forward(port)
        except TRANSPORT_ERRORS as e:
            raise self._lost(link, e) from e
        return PreviewInfo(
            url=f"http://127.0.0.1:{local}",
            token=None,
            browser_ready=False,
            process_local=True,
        )

    # -- Metadata --

    def _machine_facts(self) -> dict[str, Any]:
        meta: dict[str, Any] = {
            "host": self._target.host,
            "port": self._target.port,
            "user": self._target.username,
        }
        link = pool().peek(self._target)
        if link is not None and link.facts is not None:
            meta["os"] = link.facts.os
            meta["arch"] = link.facts.arch
        return meta


def _transfer_s(size: int) -> float:
    return SHORT_S + size / _SFTP_MIN_RATE


def _read_local(path: str) -> bytes:
    with open(path, "rb") as f:
        return f.read()


def _entry(name: Any) -> dict[str, Any]:
    """One directory entry in the keys E2B's ``list_files`` returns."""
    attrs = name.attrs
    mode = attrs.permissions or 0
    # The longname is ls -l output: perms, links, owner, group, ...
    fields = (name.longname or "").split()
    owner = (
        fields[2]
        if len(fields) > 3
        else (str(attrs.uid) if attrs.uid is not None else "")
    )
    group = (
        fields[3]
        if len(fields) > 3
        else (str(attrs.gid) if attrs.gid is not None else "")
    )
    return {
        "name": name.filename,
        "is_dir": stat.S_ISDIR(mode),
        "size": attrs.size or 0,
        "mode": stat.S_IMODE(mode),
        "permissions": stat.filemode(mode)[1:],
        "owner": owner,
        "group": group,
        "mod_time": datetime.fromtimestamp(attrs.mtime, UTC).isoformat()
        if attrs.mtime is not None
        else None,
    }
