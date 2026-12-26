"""Floo sandbox provider: sandboxes as Floo persistent sandboxes.

Modeled on the E2B provider (``e2b.py`` / ``e2b_runtime.py``): same
``SandboxProvider`` / ``ExecSessionRuntime`` surface, same config pattern
(an API key from the environment, per-tier sizing, an idle window), and the
runtime and platform-secret handling kept in this one module instead of
``floo_runtime.py`` / ``floo_secrets.py`` companions.

The vendor SDK is ``floo-sandbox`` on PyPI (import name ``floo_sandbox``),
a Modal-shaped SDK: ``App.lookup`` + ``Sandbox.create`` / ``from_id``, with
every blocking call also offered as ``.aio``. Verified by reading the
0.2.0 wheel's source (``sandbox.py``, ``app.py``, ``filesystem.py``,
``secret.py``, ``size.py``, ``carrier.py``):

* Auth: the SDK reads ``FLOO_API_KEY`` (and optionally ``FLOO_API_URL`` /
  ``FLOO_ORG_ID``) from the environment when no client is passed. This
  provider's config key is ``FLOO_KEY`` (the name Floo documents for its
  API key), so ``__init__`` bridges it into ``FLOO_API_KEY`` for the SDK.
* Sizing: ``Sandbox.create`` takes ``cpu`` (cores) and ``memory`` (MiB)
  and rounds up to one of Floo's sizes (largest: 4 vCPUs, 4096 MiB,
  16 GiB disk), which is why ``FlooConfig`` caps its tiers there.
* Lifecycle: a sandbox created with ``_experimental_persistent=True``
  lives until terminated (a day at most) and pauses when idle; the
  runtime's stop is ``_experimental_pause`` and its start is
  ``_experimental_resume``. ``poll`` reports a finished sandbox's exit
  code, and None while it has not finished.
* Files: ``sandbox.filesystem`` (``read_bytes`` / ``write_bytes`` /
  ``list_files``), raising ``SandboxFilesystemNotFoundError`` for a
  missing path.
* Previews: only ports named as ``encrypted_ports`` at create get a
  tunnel (``sandbox.tunnels()`` -> a public HTTPS URL per port), so the
  deployment lists its preview ports in ``sandbox.floo.preview_ports``.
* Platform secrets: Floo has no egress/header substitution like E2B's
  Secrets, so bound platform secrets are passed at create as one
  ``floo_sandbox.Secret.from_dict`` of the resolved values held by the
  caller, and ``reconcile_platform_secrets`` keeps the provider default
  (unsupported): the values reach the sandbox env at create, never a
  provider-side Secret store. A live ``FLOO_KEY`` is still needed to
  verify create/pause/resume against the real service.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Sequence
from datetime import datetime
from typing import Any

import structlog

from harness.config.core import FlooConfig, PlatformSecretDefinition
from harness.core.paths import DEFAULT_SANDBOX_ROOT
from harness.core.sandbox.providers._exec_sessions import ExecSessionRuntime
from harness.core.sandbox.providers._tiers import resolve_tier
from harness.core.sandbox.runtime import (
    ExecResult,
    MetricSample,
    PreviewInfo,
    RuntimeState,
    SandboxAllocation,
    SandboxFailureKind,
    SandboxProvider,
    SandboxTransientError,
)

logger = structlog.get_logger(__name__)


def _bridge_sdk_env(config: FlooConfig) -> None:
    """Give the floo-sandbox SDK the environment it reads its client from.

    The SDK builds its client from ``FLOO_API_KEY`` / ``FLOO_API_URL``
    when a call passes no client; LangAlpha's config names the key
    ``FLOO_KEY``, so it is copied across (never overwriting a value the
    deployment already set for the SDK).
    """
    if config.api_key:
        os.environ.setdefault("FLOO_API_KEY", config.api_key)
    if config.api_url:
        os.environ.setdefault("FLOO_API_URL", config.api_url)


class FlooRuntime(ExecSessionRuntime):
    """Runtime over one Floo sandbox, attached lazily via ``Sandbox.from_id``.

    A paused persistent sandbox resumes on use through the SDK, so the
    runtime only attaches when a call needs the sandbox, and ``start``
    resumes it explicitly.
    """

    # A paused sandbox keeps its processes (its machine is written down as
    # it ran), and a terminated one ends them all.
    session_boot_key_sh = "$(cat /proc/sys/kernel/random/boot_id)"

    def __init__(
        self,
        sandbox_id: str,
        *,
        sandbox: Any = None,
        default_working_dir: str = DEFAULT_SANDBOX_ROOT,
        window_s: int,
        preview_ports: Sequence[int] = (),
    ) -> None:
        self._id = sandbox_id
        self._sandbox = sandbox
        self._working_dir = default_working_dir
        self._window_s = window_s
        self._preview_ports = tuple(preview_ports)
        self._state = RuntimeState.RUNNING if sandbox is not None else RuntimeState.STOPPED

    # -- Properties --

    @property
    def id(self) -> str:
        return self._id

    @property
    def working_dir(self) -> str:
        return self._working_dir

    @property
    def image_prebuilt(self) -> bool:
        # A create starts from Floo's default image, never a per-tier build.
        return False

    async def _handle(self) -> Any:
        if self._sandbox is None:
            import floo_sandbox

            self._sandbox = await floo_sandbox.Sandbox.from_id.aio(self._id)
        return self._sandbox

    # -- Lifecycle --

    async def start(self, timeout: int = 120) -> None:
        sandbox = await self._handle()
        await sandbox._experimental_resume.aio()
        self._state = RuntimeState.RUNNING

    async def stop(self, timeout: int = 60, *, force: bool = False) -> None:
        # A pause keeps the sandbox's files and what ran in its machine;
        # force has no stronger form short of delete.
        sandbox = await self._handle()
        await sandbox._experimental_pause.aio()
        self._state = RuntimeState.STOPPED

    async def delete(self) -> None:
        sandbox = await self._handle()
        await sandbox.terminate.aio()
        self._sandbox = None
        self._state = RuntimeState.STOPPED

    async def get_state(self) -> RuntimeState:
        return self._state

    async def refresh_state(self) -> RuntimeState:
        sandbox = await self._handle()
        code = await sandbox.poll.aio()
        if code is not None:
            self._state = RuntimeState.STOPPED
        return self._state

    # -- Execution --

    async def exec(
        self, command: str, timeout: int = 60, *, env: dict[str, str] | None = None
    ) -> ExecResult:
        # Commands run as root, so exec_as_root keeps the default. The
        # streams merge in the shell, as on E2B, keeping their write order.
        sandbox = await self._handle()
        process = await sandbox.exec.aio(
            "bash", "-c", f"exec 2>&1\n{command}", timeout=timeout, env=env or None
        )
        stdout, _, exit_code = await _collect(process)
        return ExecResult(stdout=stdout, stderr="", exit_code=exit_code)

    # -- File I/O --

    async def upload_file(self, content: bytes, dest_path: str) -> None:
        sandbox = await self._handle()
        await sandbox.filesystem.write_bytes.aio(content, dest_path)

    async def upload_files(self, files: list[tuple[bytes | str, str]]) -> None:
        for source, dest in files:
            if isinstance(source, str):
                with open(source, "rb") as f:
                    source = f.read()
            await self.upload_file(source, dest)

    async def download_file(self, path: str) -> bytes:
        sandbox = await self._handle()
        try:
            return bytes(await sandbox.filesystem.read_bytes.aio(path))
        except Exception as exc:
            if type(exc).__name__ == "SandboxFilesystemNotFoundError":
                raise FileNotFoundError(path) from exc
            raise

    async def download_file_stream(self, path: str) -> AsyncIterator[bytes]:
        yield await self.download_file(path)

    async def list_files(self, directory: str) -> list[dict[str, Any]]:
        sandbox = await self._handle()
        try:
            entries = await sandbox.filesystem.list_files.aio(directory)
        except Exception as exc:
            if type(exc).__name__ == "SandboxFilesystemNotFoundError":
                raise FileNotFoundError(directory) from exc
            raise
        return [
            {
                "name": entry.name,
                "is_dir": entry.is_dir(),
                "size": entry.size,
                "mode": entry.mode,
                "permissions": entry.permissions,
                "owner": entry.owner,
                "group": entry.group,
                "mod_time": None,
            }
            for entry in entries
        ]

    # -- Preview URLs --

    async def get_preview_url(self, port: int, expires_in: int = 3600) -> PreviewInfo:
        """A tunnel's public HTTPS URL for a port named at create.

        Floo makes a tunnel only for a sandbox's ``encrypted_ports``, so a
        port outside ``sandbox.floo.preview_ports`` has none to hand out.
        """
        sandbox = await self._handle()
        tunnels = await sandbox.tunnels.aio()
        tunnel = tunnels.get(port)
        if tunnel is None:
            raise NotImplementedError(
                f"Floo sandbox {self._id} has no tunnel for port {port}; "
                "name it in sandbox.floo.preview_ports before creating the computer"
            )
        return PreviewInfo(url=tunnel.url, token=None, auth_headers={}, browser_ready=True)

    async def get_preview_link(self, port: int) -> PreviewInfo:
        return await self.get_preview_url(port)

    # -- Capabilities & metadata --

    async def archive(self) -> None:
        raise NotImplementedError("Floo provider does not support archive")

    autostops = True

    async def set_autostop_interval(self, minutes: int) -> None:
        """Set how long the sandbox may sit idle before Floo pauses it.

        Floo fixes a persistent sandbox's keep-warm window at create, so
        this only records the window for the next create through this
        runtime; the server's idle sweep still stops an idle computer on
        time by calling ``stop``.
        """
        self._window_s = max(60, minutes * 60) if minutes else self._window_s

    async def get_metadata(self) -> dict[str, Any]:
        return {
            "id": self._id,
            "working_dir": self._working_dir,
            "state": self._state.value,
            "provider": "floo",
            "auto_stop_interval": self._window_s // 60,
        }


async def _collect(process: Any) -> tuple[str, str, int]:
    """A finished exec's (stdout, stderr, exit code), read to the end."""
    import asyncio

    stdout, stderr, exit_code = await asyncio.gather(
        process.stdout.read.aio(),
        process.stderr.read.aio(),
        process.wait.aio(),
    )
    return str(stdout), str(stderr), int(exit_code)


class FlooProvider(SandboxProvider):
    """Provider that manages sandboxes through the floo-sandbox SDK.

    Construction does no I/O: the SDK builds its client from the
    environment on the first call, so ``__init__`` only bridges the
    config's key into the name the SDK reads.
    """

    label = "Floo"
    # A persistent sandbox lives at most a day on Floo, so a computer on
    # it cannot be kept always-on past that.
    holds_always_on = False
    platform_secret_namespace_env = FlooConfig.ENV_FIELDS["secret_namespace"]
    # Floo fixes a sandbox's env at create, and a pause keeps every
    # process, so only a replacement sandbox would be clean.
    scrubs_platform_secrets = False
    reports_metrics = False
    reports_allocation = False

    def __init__(
        self,
        config: FlooConfig,
        working_dir: str | None = None,
        *,
        platform_secrets: Sequence[PlatformSecretDefinition] = (),
    ) -> None:
        self._config = config
        self._working_dir = working_dir or DEFAULT_SANDBOX_ROOT
        self._platform_secrets = platform_secrets
        _bridge_sdk_env(config)

    # -- SandboxProvider interface --

    async def create(
        self,
        *,
        env_vars: dict[str, str] | None = None,
        platform_secret_bindings: dict[str, str] | None = None,
        mcp_packages: list[str] | None = None,
        tier: str | None = None,
        auto_stop_minutes: int | None = None,
        **kwargs: Any,
    ) -> FlooRuntime:
        """Create a persistent Floo sandbox sized by the tier.

        ``mcp_packages`` is accepted for interface parity with E2B and
        ignored: Floo has no per-tier template build, so a computer's
        toolset converges after create, as it does on a fresh E2B base.

        Bound platform secrets reach the sandbox as its env at create
        (see the module docstring): the bindings name Secrets this
        deployment reconciled elsewhere, and Floo holds no provider-side
        Secret for them, so a binding whose value the caller did not also
        pass in ``env_vars`` cannot be honored and fails the create.
        """
        import floo_sandbox

        choice = resolve_tier(
            tier,
            default_tier=self._config.default_tier,
            resource_tiers=self._config.resource_tiers,
        )
        preset = choice.preset or self._config.resource_tiers[self._config.default_tier]
        envs = dict(env_vars or {})
        secrets = []
        if platform_secret_bindings:
            values = {
                env_var: envs[env_var]
                for env_var in platform_secret_bindings
                if env_var in envs
            }
            if len(values) != len(platform_secret_bindings):
                missing = sorted(set(platform_secret_bindings) - set(values))
                raise SandboxTransientError(
                    "Floo delivers platform secrets as sandbox env at create; "
                    f"no value was passed for {missing}"
                )
            secrets.append(floo_sandbox.Secret.from_dict(values))
        window = (
            auto_stop_minutes * 60
            if auto_stop_minutes
            else self._config.auto_stop_interval
        )
        app = await floo_sandbox.App.lookup.aio(
            self._config.app_name, create_if_missing=True
        )
        sandbox = await floo_sandbox.Sandbox.create.aio(
            app=app,
            env=envs or None,
            secrets=secrets or None,
            cpu=preset.cpu,
            memory=preset.memory * 1024,
            # No ``workdir``: Sandbox.create refuses one that is set, so a
            # command that needs the working dir names it itself, as the
            # SandboxRuntime contract already requires of callers.
            encrypted_ports=list(self._config.preview_ports),
            _experimental_persistent=True,
            experimental_options={"keep_warm": window},
        )
        return FlooRuntime(
            sandbox.object_id,
            sandbox=sandbox,
            default_working_dir=self._working_dir,
            window_s=window,
            preview_ports=self._config.preview_ports,
        )

    async def get(self, sandbox_id: str) -> FlooRuntime:
        return FlooRuntime(
            sandbox_id,
            default_working_dir=self._working_dir,
            window_s=self._config.auto_stop_interval,
            preview_ports=self._config.preview_ports,
        )

    async def allocation(self, sandbox_id: str) -> SandboxAllocation:
        raise NotImplementedError("Floo provider does not report allocation")

    async def metrics_since(
        self,
        sandbox_id: str,
        since: datetime,
        *,
        until: datetime | None = None,
    ) -> list[MetricSample]:
        return []

    async def close(self) -> None:
        # The SDK holds its client per process and has nothing to close.
        return None

    def is_transient_error(self, exc: Exception) -> bool:
        """Whether *exc* may clear on retry, judged conservatively by type.

        Connection and timeout failures are transient; the SDK's own
        error type (``floo_sandbox.Error``) is not, since it also carries
        refusals a retry would only repeat.
        """
        return isinstance(exc, (SandboxTransientError, ConnectionError, TimeoutError))

    def classify_error(self, exc: Exception) -> SandboxFailureKind:
        """Classify a Floo failure by exception type, as the E2B provider does.

        A missing file is told apart by the SDK's filesystem error name;
        authentication failures stay ``UNKNOWN``: gone authorizes
        replacing the sandbox, which a bad key must never do.
        """
        if isinstance(exc, FileNotFoundError) or (
            type(exc).__name__ == "SandboxFilesystemNotFoundError"
        ):
            return SandboxFailureKind.PATH_ABSENT
        if self.is_transient_error(exc):
            return SandboxFailureKind.TRANSIENT
        return SandboxFailureKind.UNKNOWN
