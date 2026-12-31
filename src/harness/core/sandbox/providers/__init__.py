"""Sandbox provider factory."""

from collections.abc import Sequence
from importlib import import_module

from harness.config.core import (
    CoreConfig,
    DaytonaConfig,
    DaytonaV2Config,
    DockerConfig,
    E2BConfig,
    LocalConfig,
    PlatformSecretDefinition,
    SandboxConfig,
    SSHConfig,
)
from harness.core.sandbox.runtime import SandboxProvider

ProviderConfig = (
    DaytonaConfig | DaytonaV2Config | DockerConfig | E2BConfig | SSHConfig | LocalConfig
)

# Imported on first use: each provider module loads its vendor's SDK.
_PROVIDERS: dict[str, str] = {
    "daytona": "harness.core.sandbox.providers.daytona:DaytonaProvider",
    "daytona_v2": "harness.core.sandbox.providers.daytona_v2:DaytonaV2Provider",
    "docker": "harness.core.sandbox.providers.docker:DockerProvider",
    "e2b": "harness.core.sandbox.providers.e2b:E2BProvider",
    "local": "harness.core.sandbox.providers.local:LocalProvider",
    "ssh": "harness.core.sandbox.providers.ssh:SSHProvider",
}

PROVIDER_KINDS = tuple(_PROVIDERS)

# The facts the usage ledger asks of every kind at once, kept here so that
# answering imports no provider module: reading them off each class loaded every
# vendor's SDK on the event loop (Daytona's alone about 3s) on a deployment that
# uses none of them. Each class still declares its own (``SandboxProvider.metered``,
# ``reports_metrics``, ``reports_allocation``) for the callers holding one kind,
# and a test holds the two equal.
METERED_KINDS: tuple[str, ...] = ("daytona", "daytona_v2", "docker", "e2b")
METRIC_KINDS: tuple[str, ...] = ("daytona", "e2b")
ALLOCATION_KINDS: tuple[str, ...] = ("daytona", "daytona_v2", "e2b")
COST_KINDS: tuple[str, ...] = ("daytona_v2",)
# Kinds whose sandbox shows only the memory attached so far, less than it may
# use, so the agent has to be told how much that is.
GROWING_MEMORY_KINDS: tuple[str, ...] = ("daytona_v2",)
# Kinds whose provider stops an idle sandbox on its own at ``auto_stop_interval``
# (Daytona's auto-stop, the idle pause of its second platform, E2B's pause
# deadline). The server's idle sweep runs
# ahead of that only for these; for the rest the setting is the sweep's.
SELF_STOPPING_KINDS: tuple[str, ...] = ("daytona", "daytona_v2", "e2b")
# Kinds whose stopped sandbox holds memory the deployment is billed for until
# its provider is told to let it go (``SandboxRuntime.release_memory``), each
# after its settings' ``keep_memory_hours``. E2B's pause holds memory too, and
# bills nothing for it.
MEMORY_KEEPING_KINDS: tuple[str, ...] = ("daytona_v2",)
# Two ways to split the kinds, each into a pair, asked without importing a
# provider module (a turn's admission asks where Home's stand-in may run).
#
# By what the computer is. RECREATABLE_KINDS: the cloud computers, which the
# deployment builds and can build again; a tier sizes them and the idle sweep
# stops them. A test holds this pair equal to each class's ``recreatable``.
RECREATABLE_KINDS: tuple[str, ...] = ("daytona", "daytona_v2", "docker", "e2b")
# MACHINE_KINDS: every other kind, a whole machine that is there apart from
# the deployment (one the user brings, or the one the server runs on). It is
# never rebuilt, never stopped for being idle, is sized by itself, and
# reports its own system and hardware.
MACHINE_KINDS: tuple[str, ...] = tuple(
    kind for kind in _PROVIDERS if kind not in RECREATABLE_KINDS
)
# By who supplies the machine. PROVIDED_KINDS: what the deployment makes a computer on without the user
# bringing a machine: the recreatable kinds, and the server's own machine,
# which is never rebuilt but is there for as long as the deployment is.
PROVIDED_KINDS: tuple[str, ...] = (*RECREATABLE_KINDS, "local")
# BROUGHT_KINDS: the machines their owner brings rather than the deployment
# providing them, which a policy may keep the user's work off. No cap counts
# them; the server's own machine is not metered either, but it is provided.
BROUGHT_KINDS: tuple[str, ...] = tuple(
    kind for kind in _PROVIDERS if kind not in PROVIDED_KINDS
)


def provider_class(kind: str) -> type[SandboxProvider]:
    """The provider class for ``kind``, for facts a caller reads without
    building one (building a provider can set up its client).

    Raises:
        ValueError: If ``kind`` names no known provider.
    """
    target = _PROVIDERS.get(kind) if isinstance(kind, str) else None
    if target is None:
        raise ValueError(f"Unknown sandbox provider: {kind!r}")
    module, _, name = target.partition(":")
    return getattr(import_module(module), name)


def provider_runs_remote(kind: str | None) -> bool:
    """Whether sandboxes of ``kind`` run off this host; an unknown kind reads as local."""
    try:
        return provider_class(kind).runs_remote  # type: ignore[arg-type]
    except ValueError:
        return False


def provider_reaches_host_through_alias(kind: str | None) -> bool:
    """Whether sandboxes of ``kind`` dial this host by another name than its
    loopback; an unknown kind reads as a container, as it reads as local."""
    try:
        return provider_class(kind).reaches_host_through_alias  # type: ignore[arg-type]
    except ValueError:
        return True


def is_machine_kind(kind: str) -> bool:
    """Whether a computer of ``kind`` is a whole machine (``MACHINE_KINDS``),
    which the deployment never rebuilds nor stops for being idle.

    Raises:
        ValueError: If ``kind`` names no known provider.
    """
    if not isinstance(kind, str) or kind not in _PROVIDERS:
        raise ValueError(f"Unknown sandbox provider: {kind!r}")
    return kind in MACHINE_KINDS


def builds_computers(sandbox: SandboxConfig) -> bool:
    """Whether the deployment can make a user a computer on its own: some kind
    a new computer may be created on is one it provides. Without one, a
    user's computers are only the machines they bring.
    """
    return any(kind in PROVIDED_KINDS for kind in sandbox.creatable_providers())


def build_provider(
    kind: str,
    provider_config: ProviderConfig,
    *,
    working_dir: str | None = None,
    platform_secrets: Sequence[PlatformSecretDefinition] = (),
) -> SandboxProvider:
    """Build a provider from one backend's own kind and settings.

    The whole identity of the returned provider arrives through these
    arguments, so two backends can be addressed from one process.
    ``platform_secrets`` is the deployment's catalog.

    Raises:
        ValueError: If ``kind`` names no known provider.
    """
    return provider_class(kind)(
        provider_config,
        working_dir=working_dir,
        platform_secrets=platform_secrets,
    )


def create_provider(config: CoreConfig) -> SandboxProvider:
    """Build the provider one CoreConfig selects.

    Raises:
        ValueError: If ``sandbox.provider`` names no known provider.
    """
    kind = config.sandbox.provider
    return build_provider(
        kind,
        config.sandbox.settings_for(kind),
        # filesystem.working_directory is the single source of truth for both
        # providers; the per-provider working_dir field is only a fallback.
        working_dir=config.filesystem.working_directory,
        platform_secrets=config.sandbox.platform_secrets,
    )
