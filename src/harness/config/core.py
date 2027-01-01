"""Core configuration classes for the agent harness's infrastructure.

This module defines pure data classes for core configuration:
- Sandbox settings (Daytona, Docker, E2B, SSH)
- MCP server configurations
- Filesystem access settings
- Security settings
- Logging settings
"""

import ipaddress
import logging
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, ClassVar, Literal, Self
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

logger = logging.getLogger(__name__)

# Default security lists — used by SecurityConfig defaults and create_default_security_config()
DEFAULT_ALLOWED_IMPORTS = [
    "os", "sys", "json", "yaml", "requests", "datetime",
    "pathlib", "typing", "re", "math", "random", "time",
    "collections", "itertools", "functools", "subprocess", "shutil",
]

DEFAULT_BLOCKED_PATTERNS: list[str] = []


_RESOURCES = ("cpu", "memory", "disk")
_CUSTOM_TIER = re.compile(r"c([1-9]\d{0,3})-m([1-9]\d{0,4})-d([1-9]\d{0,5})")


class ResourceTier(BaseModel):
    """A sandbox size (vCPU cores, memory GiB, disk GiB): a named preset, or a
    custom one its owner set, whose tier id spells the size out."""

    cpu: int = Field(ge=1)
    memory: int = Field(ge=1)
    disk: int = Field(ge=1)

    @property
    def custom_id(self) -> str:
        """The tier id of this size where no preset names it: ``c4-m6-d30``."""
        return f"c{self.cpu}-m{self.memory}-d{self.disk}"


def tier_size(
    tier: str | None, resource_tiers: Mapping[str, ResourceTier]
) -> ResourceTier | None:
    """The size a tier id stands for: its preset, or what a custom id spells.

    A custom id is read whatever the config offers now, so a computer keeps its
    size after the values it was made of are taken off the list.
    """
    if not tier:
        return None
    preset = resource_tiers.get(tier)
    if preset is not None:
        return preset
    found = _CUSTOM_TIER.fullmatch(tier)
    if found is None:
        return None
    cpu, memory, disk = map(int, found.groups())
    return ResourceTier(cpu=cpu, memory=memory, disk=disk)


class CustomSizes(BaseModel):
    """The values a user may size a computer with, beside the named tiers."""

    cpu: list[int] = Field(min_length=1)
    memory: list[int] = Field(min_length=1)
    disk: list[int] = Field(min_length=1)

    @field_validator("cpu", "memory", "disk")
    @classmethod
    def _smallest_first(cls, v: list[int]) -> list[int]:
        if v != sorted(set(v)):
            raise ValueError("values must be listed once each, smallest first")
        return v

    def allows(self, size: ResourceTier) -> bool:
        return all(getattr(size, r) in getattr(self, r) for r in _RESOURCES)


# Daytona's largest sandbox; a tier above it is refused at create.
DAYTONA_TIER_CEILING = ResourceTier(cpu=4, memory=8, disk=10)
# E2B Pro's largest template without asking E2B for more; above 8 vCPU or 8 GiB
# the build is refused. Its disk is free space on top of the image, and a 50 GiB
# build is accepted (2026-12: 53 GiB root, 51 GiB free, 48 GiB written). Hobby
# stops at 25, so a tier past that is a Pro deployment's to set.
E2B_TIER_CEILING = ResourceTier(cpu=8, memory=8, disk=50)


# The largest sandbox Daytona's second platform builds an account by default, as
# its limits call answers (2026-12): 64 cores, which are 128 vCPU, and 32 GiB.
DAYTONA_V2_TIER_CEILING = ResourceTier(cpu=128, memory=32, disk=500)


def _default_resource_tiers() -> dict[str, ResourceTier]:
    return {
        "standard": ResourceTier(cpu=1, memory=2, disk=5),
        "performance": ResourceTier(cpu=2, memory=4, disk=10),
        "max": ResourceTier(cpu=2, memory=8, disk=10),
    }


def _large_resource_tiers() -> dict[str, ResourceTier]:
    # xlarge exceeds the ceiling of Daytona's first platform, so it is offered
    # only by the kinds that can build it.
    return {**_default_resource_tiers(), "xlarge": ResourceTier(cpu=4, memory=8, disk=20)}


class ResourceTieredConfig(BaseModel):
    """Named cpu/memory/disk presets, declared by every provider that sizes sandboxes.

    A tier name is persisted on the computer row and outlives any config edit,
    so every provider that offers a name resolves it to the same size. A
    provider may offer fewer names than another: a tier above its ceiling is
    left out rather than shrunk to fit.
    """

    # The largest sandbox the provider builds; None when it sets no limit.
    TIER_CEILING: ClassVar[ResourceTier | None] = None

    default_tier: str = "standard"
    resource_tiers: dict[str, ResourceTier] = Field(
        default_factory=_default_resource_tiers, validate_default=True
    )
    # Values users may size a computer with themselves; None offers the named
    # tiers alone. A provider builds one image for each size in use.
    custom_sizes: CustomSizes | None = None
    # Whether running jobs' live progress is streamed from this kind of
    # computer (one long-lived ``tail -F`` a computer) where its runtime can
    # stream a process; else, or when off, it is read by held reads.
    progress_stream: bool = True
    # How often, in seconds, a held read looks for progress on this kind of
    # computer: at most one exec a tick for all its followed jobs while they
    # write (``jobs/LIVE_PROGRESS.md``).
    progress_tick_s: float = Field(default=1.0, ge=1.0)

    def code_run_tiers(self) -> dict[str, ResourceTier]:
        """The tiers as code runs are admitted by them (``code_admission``)."""
        return self.resource_tiers

    @field_validator("resource_tiers")
    @classmethod
    def _tiers_fit_the_ceiling(
        cls, v: dict[str, ResourceTier]
    ) -> dict[str, ResourceTier]:
        """Refuse a tier the provider cannot build.

        Clamping one sold a size the machine never had, and the provider
        refuses it at create anyway, so the error belongs at load.
        """
        ceiling = cls.TIER_CEILING
        if ceiling is None:
            return v
        for name, tier in v.items():
            over = [
                f"{resource}={getattr(tier, resource)} (max {getattr(ceiling, resource)})"
                for resource in _RESOURCES
                if getattr(tier, resource) > getattr(ceiling, resource)
            ]
            if over:
                raise ValueError(
                    f"resource_tiers[{name!r}] exceeds what {cls.__name__} "
                    f"can build: {', '.join(over)}"
                )
        return v

    @model_validator(mode="after")
    def _default_tier_must_exist(self) -> "ResourceTieredConfig":
        """The default tier must resolve to a real preset — the create path
        relies on it to size base sandboxes, so a missing default is a config bug."""
        if self.default_tier not in self.resource_tiers:
            raise ValueError(
                f"default_tier {self.default_tier!r} is not defined in "
                f"resource_tiers (available: {sorted(self.resource_tiers)})"
            )
        return self

    @model_validator(mode="after")
    def _custom_sizes_fit(self) -> "ResourceTieredConfig":
        """Fit the custom values to the tiers, and hold them to what the
        provider builds.

        Every tier is a point on the lists, since a user starts from one and
        moves a value, so a tier's own values join them. None is below the
        default tier, so a custom size is always one a plan counts as larger
        than it.
        """
        custom = self.custom_sizes
        if custom is None:
            return self
        base, ceiling = self.resource_tiers[self.default_tier], self.TIER_CEILING
        fitted = {}
        for r in _RESOURCES:
            values = {*getattr(custom, r), *(getattr(t, r) for t in self.resource_tiers.values())}
            fitted[r] = sorted(v for v in values if v >= getattr(base, r))
            if ceiling is not None and fitted[r][-1] > getattr(ceiling, r):
                raise ValueError(
                    f"custom_sizes.{r} exceeds what {type(self).__name__} "
                    f"can build (max {getattr(ceiling, r)})"
                )
        self.custom_sizes = CustomSizes(**fitted)
        return self

    def size_of(self, tier: str | None) -> ResourceTier | None:
        """The size ``tier`` stands for (``tier_size``)."""
        return tier_size(tier, self.resource_tiers)

    def tier_for(self, size: ResourceTier) -> str | None:
        """The tier id a computer of ``size`` is kept under: a preset's name
        where one is that size, else its custom id; None where it is not offered."""
        for name, preset in self.resource_tiers.items():
            if preset == size:
                return name
        if self.custom_sizes is not None and self.custom_sizes.allows(size):
            return size.custom_id
        return None

    def offers(self, tier: str) -> bool:
        """Whether a computer may be put on ``tier`` now."""
        if tier in self.resource_tiers:
            return True
        size = self.size_of(tier)
        return size is not None and self.tier_for(size) == tier

    def outsized(self, size: ResourceTier) -> bool:
        """Whether no named tier is as large as ``size``, so that no plan
        entitlement told by name covers it."""
        return not any(
            p.cpu >= size.cpu and p.memory >= size.memory and p.disk >= size.disk
            for p in self.resource_tiers.values()
        )

    def plan_tier(self, tier: str | None) -> str:
        """The named tier whose plan entitlement covers ``tier``.

        What a plan opens is told by name, so a custom size takes the smallest
        named one with its CPU and memory, or the largest where none has them.
        Disk opens nothing: it is paid for where its provider charges for it.
        """
        name = tier or self.default_tier
        size = self.size_of(name)
        if name in self.resource_tiers or size is None:
            return name
        by_size = sorted(
            self.resource_tiers.items(), key=lambda i: (i[1].cpu, i[1].memory, i[1].disk)
        )
        return next(
            (n for n, p in by_size if p.cpu >= size.cpu and p.memory >= size.memory),
            by_size[-1][0],
        )


class CredentialedSandboxConfig(ResourceTieredConfig):
    """Settings of a provider reached with an API key.

    Its credentials and endpoints come from the environment and the rest from
    the YAML section, so a key never has to be written into a config file.
    """

    # Field to the environment variable that alone sets it.
    ENV_FIELDS: ClassVar[dict[str, str]] = {}
    # The line naming the missing key in the error a deployment without it gets.
    API_KEY_HELP: ClassVar[str] = ""

    api_key: str = ""
    # A deployment-unique prefix for its platform Secrets, so two deployments
    # sharing one provider account never reconcile one Secret.
    secret_namespace: str = ""

    @classmethod
    def from_section(cls, data: Mapping[str, Any] | None = None) -> Self:
        """Build from a YAML section with the environment laid over it.

        An ``ENV_FIELDS`` value in the YAML is never read, and an unknown key
        is ignored. ``None`` is an absent section: every tunable keeps its
        model default.
        """
        tunables = {
            key: value
            for key, value in (data or {}).items()
            if key in cls.model_fields and key not in cls.ENV_FIELDS
        }
        env = {field: os.getenv(var, "") for field, var in cls.ENV_FIELDS.items()}
        return cls(**tunables, **env)

    def require_api_key(self) -> None:
        """Raise ValueError when the API key is missing."""
        if not self.api_key:
            raise ValueError(
                "Missing required credentials in .env file:\n"
                f"  - {self.API_KEY_HELP}\n"
                "Please add these credentials to your .env file."
            )


class DaytonaConfig(CredentialedSandboxConfig):
    """Daytona sandbox configuration.

    All fields have sensible defaults. Only api_key needs to be set
    (via DAYTONA_API_KEY environment variable).
    """

    ENV_FIELDS: ClassVar[dict[str, str]] = {
        "api_key": "DAYTONA_API_KEY",
        "secret_namespace": "DAYTONA_SECRET_NAMESPACE",
    }
    API_KEY_HELP: ClassVar[str] = "DAYTONA_API_KEY"
    TIER_CEILING: ClassVar[ResourceTier | None] = DAYTONA_TIER_CEILING

    base_url: str = "https://app.daytona.io/api"
    # Daytona stops the sandbox itself after this. A backstop: the server stops
    # it first (``IdleStopConfig``), and no stay is longer than this less ten
    # minutes.
    auto_stop_interval: int = 4200
    auto_archive_interval: int = 604800  # 7 days, keep stopped (fast restart) before cold storage
    auto_delete_interval: int = 7776000  # 90 days, total dormant lifetime
    # How long a computer's starts may be refused by a recovering host before
    # it is rebuilt from its backup instead; the old sandbox is kept. 0 waits.
    host_unavailable_rebuild_after_minutes: int = Field(default=60, ge=0)
    # How long a create may take before it is given up on. Daytona answers a
    # create only once the sandbox runs, and a slow one still comes up after
    # the caller stops waiting, so a short wait turns slowness into a leak.
    create_timeout_seconds: int = Field(default=180, ge=10)
    python_version: str = "3.12"

    # Snapshot configuration for faster sandbox initialization
    snapshot_enabled: bool = True
    snapshot_name: str | None = None
    snapshot_auto_create: bool = True

    @classmethod
    def from_section(cls, data: Mapping[str, Any] | None = None) -> Self:
        """A section that is present must state the intervals and image it runs."""
        if data is not None:
            from harness.config.utils import (
                DAYTONA_REQUIRED_FIELDS,
                validate_section_fields,
            )

            validate_section_fields(data, DAYTONA_REQUIRED_FIELDS, "daytona")
        return super().from_section(data)


class E2BConfig(CredentialedSandboxConfig):
    """E2B sandbox configuration.

    Only ``api_key`` needs to be set (E2B_API_KEY). The URLs stay empty for E2B
    Cloud; a self-hosted E2B sets ``domain``, or ``api_url`` and ``sandbox_url``.
    """

    ENV_FIELDS: ClassVar[dict[str, str]] = {
        "api_key": "E2B_API_KEY",
        "domain": "E2B_DOMAIN",
        "api_url": "E2B_API_URL",
        "sandbox_url": "E2B_SANDBOX_URL",
        "secret_namespace": "E2B_SECRET_NAMESPACE",
    }
    API_KEY_HELP: ClassVar[str] = (
        "E2B_API_KEY (create one at https://e2b.dev/dashboard?tab=keys)"
    )
    TIER_CEILING: ClassVar[ResourceTier | None] = E2B_TIER_CEILING

    resource_tiers: dict[str, ResourceTier] = Field(
        default_factory=_large_resource_tiers, validate_default=True
    )
    domain: str = ""
    api_url: str = ""
    sandbox_url: str = ""
    # Seconds without activity before E2B pauses a sandbox itself, a backstop as
    # Daytona's is, up to ``max_timeout``. E2B keeps a paused sandbox (memory
    # included) indefinitely and bills nothing for it.
    auto_stop_interval: int = Field(default=4200, ge=60)
    # The plan's longest continuous run (3600 on Hobby, 86400 on Pro). It caps
    # every timeout we ask for.
    max_timeout: int = Field(default=3600, ge=300, le=86400)
    # Prefix of the per-tier template names; None uses "langalpha".
    template_name: str | None = None
    template_auto_create: bool = True
    # Whether a sandbox's ports answer anyone who has its URL. False makes each
    # port require E2B's traffic token, which only the preview proxy holds, so
    # the deployment must set PREVIEW_PROXY_BASE_URL. Fixed when a sandbox is
    # created: changing it reaches new computers only.
    public_traffic: bool = True

    @field_validator("custom_sizes")
    @classmethod
    def _cpu_is_one_or_even(cls, v: CustomSizes | None) -> CustomSizes | None:
        # E2B refuses the build otherwise.
        odd = [cpu for cpu in v.cpu if cpu > 1 and cpu % 2] if v else []
        if odd:
            raise ValueError(f"E2B builds 1 vCPU or an even number, not {odd}")
        return v


class DaytonaV2Config(CredentialedSandboxConfig):
    """Settings for Daytona's second platform, whose computers are microVMs.

    A kind of its own beside ``daytona``: the two platforms hold their own
    sandboxes and images, so a deployment serves computers on both. Its key has
    its own variable because one Daytona key can open both, and a deployment
    offers this kind only when it says so.
    """

    ENV_FIELDS: ClassVar[dict[str, str]] = {
        "api_key": "DAYTONA_V2_API_KEY",
        "secret_namespace": "DAYTONA_SECRET_NAMESPACE",
    }
    API_KEY_HELP: ClassVar[str] = (
        "DAYTONA_V2_API_KEY (create one at https://app.daytona.io/dashboard/keys)"
    )
    TIER_CEILING: ClassVar[ResourceTier | None] = DAYTONA_V2_TIER_CEILING

    resource_tiers: dict[str, ResourceTier] = Field(
        default_factory=_large_resource_tiers, validate_default=True
    )
    # Where computers run; empty takes the project's default. A wide region
    # ("us") lets Daytona place each one where it has room.
    region: str = "us"
    # Where the image is built, which must be one place rather than a wide
    # region. Computers anywhere can start from it.
    image_region: str = "us-east-ash-1"
    # Seconds without activity before Daytona pauses a computer itself, a
    # backstop as the first platform's is.
    auto_stop_interval: int = Field(default=4200, ge=60)
    # Hours a stopped computer keeps its memory before only its disk is kept.
    # Within them it comes back with its processes running; Daytona bills the
    # memory it holds. 0 never keeps it.
    keep_memory_hours: float = Field(default=24, ge=0)
    # The longest one run may last before Daytona pauses the computer whatever
    # it is doing. Use renews it.
    max_timeout: int = Field(default=86400, ge=3600, le=86400)
    # The cores and memory (MiB) held for a computer at all times. It can use
    # up to its tier's size, and Daytona bills what it uses above these.
    reserved_cores: float = Field(default=0.125, gt=0)
    reserved_memory_mib: int = Field(default=512, ge=128)
    # How long a create may take before it is given up on.
    create_timeout_seconds: int = Field(default=180, ge=10)
    # Prefix of the image's name; None uses "langalpha".
    image_name: str | None = None
    image_auto_create: bool = True


class SecurityConfig(BaseModel):
    """Security configuration for code execution.

    All fields have sensible defaults for safe code execution.
    """

    max_execution_time: int = 300  # 5 minutes
    max_code_length: int = 10000
    max_file_size: int = 10485760  # 10MB
    enable_code_validation: bool = True
    allowed_imports: list[str] = Field(
        default_factory=lambda: list(DEFAULT_ALLOWED_IMPORTS)
    )
    blocked_patterns: list[str] = Field(
        default_factory=lambda: list(DEFAULT_BLOCKED_PATTERNS)
    )


class VaultBlueprint(BaseModel):
    """Credential an MCP server expects users to set in their vault.

    Pure metadata — never touches actual values. Surfaced via
    GET /api/v1/mcp/vault/blueprints as a 'recommended but not set' list on
    the Plugins page's Secrets tab, so users don't have to read docs to learn
    the exact secret name for each integration.
    """

    # Same regex as CreateSecretRequest in src/server/models/vault.py.
    # Blueprint name becomes a vault key, so it must satisfy the same rule.
    # The regex's {0,63} already caps length at 64 — no separate max_length needed.
    name: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
    label: str = Field(..., min_length=1, max_length=80)
    # max_length matches CreateSecretRequest.description in src/server/models/vault.py
    # so that pre-filling the add-secret form from a blueprint never produces a
    # description that the create endpoint would reject with a 422.
    description: str = Field("", max_length=256)
    docs_url: str | None = None
    # Optional client-side hint for the secret *value*. Stored as a string (not
    # compiled at runtime on the value) because it ships to the frontend for
    # validation. The backend never runs it against values — keeps secrets opaque.
    regex: str | None = None

    @field_validator("regex")
    @classmethod
    def _validate_regex_compiles(cls, v: str | None) -> str | None:
        """Fail-fast at config-load time if an operator typos the pattern."""
        if v is None:
            return v
        try:
            re.compile(v)
        except re.error as exc:
            raise ValueError(f"vault_blueprint regex is not a valid pattern: {exc}")
        return v

    @field_validator("docs_url")
    @classmethod
    def _validate_docs_url_scheme(cls, v: str | None) -> str | None:
        # docs_url renders directly into an <a href>; rel=noopener noreferrer
        # does not block javascript:/data: schemes, so reject them at load time.
        if v is None:
            return v
        if not (v.startswith("https://") or v.startswith("http://")):
            raise ValueError("vault_blueprint docs_url must start with https:// or http://")
        return v


#: The one ``MCPServerConfig.auth`` word the harness acts on itself: the
#: computer's own data token, which the client runtime reads and sends.
DATA_TOKEN_AUTH = "data_token"

#: What an ``auth`` word, and any word a part declares for config, is spelled as.
CONFIG_WORD = re.compile(r"[a-z][a-z0-9_]*")

#: What a parameter ``MCPServerConfig.host_arguments`` fills is spelled as:
#: the vendor's own spelling of a top-level argument (``tenant``,
#: ``tenant-id``, ``scope.team``), with nothing a YAML key or a log line would
#: hide, such as edge whitespace.
PARAMETER_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]*")

#: What a header ``MCPServerConfig.identity_headers`` names is spelled as: an
#: HTTP field name starting ``X-``, the prefix no standard field takes, and
#: without ``_``, which a CGI or WSGI vendor reads as ``-`` (``header_key``).
#: It does not keep out a name a proxy or a vendor's scheme reads
#: (``X-Forwarded-For``, ``X-Api-Key``); naming one is the operator's call.
IDENTITY_HEADER_NAME = re.compile(r"[Xx]-[!#$%&'*+.^`|~0-9A-Za-z-]+")


def header_key(name: str) -> str:
    """``name`` as a vendor may read it: without case, as HTTP compares
    names, trimmed, and with ``_`` as ``-``, as a CGI or WSGI server merges
    them into one variable. Two names with one key are one header there."""
    return name.strip().lower().replace("_", "-")

#: The value word every deployment has for ``identity_headers``: the id of the
#: user a relayed call is for.
USER_ID_VALUE = "user_id"

#: Headers the relay sets on every call to a built-in it dials, after the
#: configured headers and the credential kind's: the deployment's product
#: name as the client.
RELAY_CLIENT_HEADERS = frozenset({"user-agent"})

#: The longest ``MCPServerConfig.timeout_seconds``. What outlasts a call (the
#: relay's concurrency key, a paid call's hold) is sized from it.
MAX_RELAY_TIMEOUT_S = 300

#: A built-in's own relay time limit, in seconds: a number as written (not a
#: string or a boolean), finite, at least one second, since below that every
#: call fails, and at most ``MAX_RELAY_TIMEOUT_S``.
RelayTimeout = Annotated[
    float, Field(ge=1, le=MAX_RELAY_TIMEOUT_S, strict=True, allow_inf_nan=False)
]


class ConfigRefused(ValueError):
    """The config names a key or a word this build does not have. Loading it
    anyway would run without what the operator asked for, so a boot stops on
    it, and a reload keeps the config it had."""


def auth_refusal(word: str | None) -> str | None:
    """Why a built-in cannot name ``word`` as its ``auth``, or None. Only the
    data token is the harness's own; the host says which other words the
    application defines, and with no host none is defined."""
    from harness.agent.host import host

    if word is None or word == DATA_TOKEN_AUTH:
        return None
    words = host().mcp_words
    if words is None:
        return (
            f"{word!r} names a credential kind, and no application is installed "
            f"to define one; only {DATA_TOKEN_AUTH!r} needs none"
        )
    return words.refusal("auth", word)


def headers_refusal(server: "MCPServerConfig") -> str | None:
    """Why ``server`` cannot configure the headers it does beside its
    ``auth`` word, or None; the host judges a word it defines."""
    from harness.agent.host import host

    words = host().mcp_words
    if server.auth in (None, DATA_TOKEN_AUTH) or words is None or not server.headers:
        return None
    return words.headers_refusal(server.auth, list(server.headers))


def host_arguments_refusal(arguments: Mapping[str, str]) -> str | None:
    """Why a built-in cannot have ``arguments`` (its ``host_arguments``)
    filled, or None, said from the key on: ``host_arguments.<parameter>: ...``
    for a word, ``host_arguments: ...`` for what one word fills. The host
    says which words the application defines; with no host none is."""
    from harness.agent.host import host

    if not arguments:
        return None
    words = host().mcp_words
    by_word: dict[str, list[str]] = {}
    for param, word in arguments.items():
        by_word.setdefault(word, []).append(param)
    for word, params in by_word.items():
        if words is None:
            return (
                f"host_arguments.{params[0]}: {word!r} names an argument source, and no "
                f"application is installed to define one"
            )
        refusal = words.refusal("host_arguments", word)
        if refusal is not None:
            return f"host_arguments.{params[0]}: {refusal}"
        refusal = words.host_arguments_refusal(word, sorted(params))
        if refusal is not None:
            return f"host_arguments: {refusal}"
    return None


def identity_headers_refusal(server: "MCPServerConfig") -> str | None:
    """Why ``server`` cannot send its caller's values under the headers its
    ``identity_headers`` name, or None, said from the key on
    (``identity_headers.<header>: ...``). The host says which value words
    the application defines and which headers a credential kind sets; with
    no host none is defined."""
    from harness.agent.host import host

    if not server.identity_headers:
        return None
    words = host().mcp_words
    if words is None:
        name, word = next(iter(server.identity_headers.items()))
        return (
            f"identity_headers.{name}: {word!r} names a caller value, and no "
            f"application is installed to define one"
        )
    for name, word in server.identity_headers.items():
        refusal = words.refusal("identity_headers", word)
        if refusal is not None:
            return f"identity_headers.{name}: {refusal}"
    if server.auth in (None, DATA_TOKEN_AUTH):
        return None
    refusal = words.identity_headers_refusal(server.auth, list(server.identity_headers))
    return None if refusal is None else f"identity_headers: {refusal}"


def audience_refusal(audience: "MCPAudience | None") -> str | None:
    """Why a built-in cannot name ``audience``'s ``role_source``, or None,
    said from the key on (``audience.role_source: ...``). The host says which
    words the application defines; with no host none is."""
    from harness.agent.host import host

    if audience is None or audience.role_source is None:
        return None
    word = audience.role_source
    words = host().mcp_words
    if words is None:
        return (
            f"audience.role_source: {word!r} names an audience source, and no "
            f"application is installed to define one"
        )
    refusal = words.refusal("audience", word)
    return None if refusal is None else f"audience.role_source: {refusal}"


def _audience_names(field: str, names: list[str]) -> list[str]:
    for name in names:
        # Compared as written, so an edge space or a control character would
        # be a name no user id or role ever equals.
        if not name or name != name.strip() or any(ord(c) < 32 or ord(c) == 127 for c in name):
            raise ValueError(f"{name!r} is not a {field}: no edge spaces or control characters")
    return names


class MCPAudience(BaseModel):
    """Who a built-in is offered to: each user listed in ``users`` by id, and
    each user who holds one of ``roles``, as the audience source the word
    ``role_source`` names says. Ids and roles are compared exactly as
    written. Anyone else, and anyone the source cannot answer for, gets none
    of the server's tools, wrappers, docs or prompt text, does not find it in
    the built-in list, the plugin cards, the vault's suggested secrets or
    the subagent settings, and is refused every call to it by the relay. Its
    name stays reserved, so a route that takes any server's name still
    knows it. A shared workspace's computer, whose calls are made for no
    person, goes without it.

    Skills go with a bundle, not a server: whoever goes without a server
    goes without every skill its bundle ships, from their computers, the
    skills listing and pages and the subagent settings. An open server
    sharing a bundle with a limited one costs those users its skills too, so
    give a limited server a bundle of its own."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    users: list[str] = Field(default_factory=list)
    roles: list[str] = Field(default_factory=list)
    role_source: str | None = None

    @field_validator("users")
    @classmethod
    def _users_are_ids(cls, v: list[str]) -> list[str]:
        return _audience_names("user id", v)

    @field_validator("roles")
    @classmethod
    def _roles_are_names(cls, v: list[str]) -> list[str]:
        return _audience_names("role", v)

    @field_validator("role_source")
    @classmethod
    def _role_source_is_a_word(cls, v: str | None) -> str | None:
        if v is not None and not CONFIG_WORD.fullmatch(v):
            raise ValueError(f"{v!r} is not a word: lower-case letters, digits and underscores")
        return v

    @model_validator(mode="after")
    def _admits_someone(self) -> Self:
        # An audience admitting no one would take the server from every user
        # without a word, which reads as the server being down.
        if not self.users and not self.roles:
            raise ValueError(
                "names no user and no role, so it would offer the server to no one; "
                "list users or roles, or switch the server off with enabled: false"
            )
        if self.roles and self.role_source is None:
            raise ValueError(
                "roles needs role_source, the word of the audience source that says "
                "which roles a user holds"
            )
        if self.role_source is not None and not self.roles:
            raise ValueError("role_source is asked only which roles a user holds, and no roles are listed")
        return self


def _backend_url_refusal(url: str) -> str | None:
    """Why ``url`` cannot be a server's ``backend_url``, or None.

    One still holding an unexpanded ``${VAR}`` is left to the dial, which
    warns of the variable and fails that server alone; what can be read
    of it without the variable is still checked.
    """
    if not url.strip():
        return "is empty, which would dial url; leave it out to dial url"
    # urlsplit drops tabs and line breaks, and the client that dials does not.
    if any(ord(char) <= 0x20 or ord(char) == 0x7F for char in url):
        return "holds a space or a control character"
    if "${" in url:
        # A variable name holds no "@", so one in the authority is userinfo.
        authority = re.split(r"[/?#]", url.partition("://")[2], maxsplit=1)[0]
        if "@" in authority:
            return "carries credentials; send them in headers"
        return None
    try:
        parts = urlsplit(url)
        parts.port  # noqa: B018 - raises on a port that is not one
    except ValueError:
        return "is not a URL"
    if parts.scheme not in ("http", "https") or not parts.hostname:
        return "needs an http or https URL with a host"
    if parts.username is not None or parts.password is not None:
        return "carries credentials; send them in headers"
    # The client that dials it parses more strictly (a dotted host that is
    # no IPv4 address), so its reading is asked too.
    import httpx2

    try:
        httpx2.URL(url)
    except httpx2.InvalidURL:
        return "is not a URL"
    return None


ToolExposureMode = Literal["summary", "compact", "detailed"]


class MCPServerConfig(BaseModel):
    """Configuration for a single MCP server."""

    name: str
    enabled: bool = True  # Whether this server is enabled (default: True)
    description: str = ""  # What the MCP server does
    instruction: str = ""  # When/how to use this server
    transport: Literal["stdio", "sse", "http"] = "stdio"
    command: str | None = None
    args: list[str] = Field(default_factory=list)
    env: dict[str, str] = Field(default_factory=dict)
    url: str | None = None  # For SSE/HTTP transports
    # Where this process dials a built-in http server, in place of ``url``,
    # which computers keep: a server running beside the backend is reached at
    # a private address while computers use the public one. Discovery sends
    # the configured headers to it, and ``${VAR}`` expands as in ``url``.
    # None dials ``url``. Empty is refused, since it would dial ``url`` with
    # those headers unseen, and so is userinfo, which belongs in headers. Not
    # on a server the relay dials (``relay_bound``): computers never dial that
    # one, so its url is this process's already.
    backend_url: str | None = None
    headers: dict[str, str] = Field(default_factory=dict)  # For SSE/HTTP transports
    tool_exposure_mode: ToolExposureMode | None = None  # Per-server override
    vault_blueprints: list[VaultBlueprint] = Field(default_factory=list)
    # 'builtin' = from agent_config.yaml; 'user' = user-level server inherited
    # by every workspace of the user unless that workspace switched it off;
    # 'org' = a connector the user's organization sets up. User and org
    # servers are untrusted: vault-only secret resolution, neutral prompt
    # framing, sanitized discovery.
    source: Literal["builtin", "user", "org"] = "builtin"
    discovery_uses_secrets: bool = False  # user servers: resolve vault secrets during discovery (default off = secret-less probe)
    # Set at resolve time when the user has a non-revoked OAuth connection for
    # this server — the server is then bound through the egress relay and its
    # sandbox config carries a grant reference instead of the vendor URL.
    oauth_connection_id: str | None = None
    # An organization connector's id and revision (``source='org'`` only). Its
    # url is dialled by the relay alone and it carries no headers: the sandbox
    # entry is relay-bound whatever the connector authenticates with.
    org_connector_id: str | None = None
    org_revision: str | None = None
    # The credential a built-in http server is reached with. ``data_token`` is
    # the computer's own data token, read from the token file the server keeps
    # current, so the server holds no key of its own; the client resends such a
    # server's requests on a refused token, a rate limit or a gateway error, so
    # it must be one whose tools only read. Any other word names a credential
    # kind the application defines (``create_mcp_config`` asks the host), whose
    # credential the egress relay attaches, so the sandbox dials the relay and
    # no key reaches it.
    auth: str | None = None
    # The tools this server exposes, when it lists more than the agent should
    # see. None exposes every tool the server lists.
    tools: list[str] | None = None
    # A built-in http server the computer never dials: its calls go through
    # the egress relay, which sends ``headers`` expanded from the backend's
    # environment on each one, so neither the url nor a header value reaches
    # the computer. Its headers are expanded strictly (``header_env``): a
    # variable unset or empty fails the server, and a value the grammar
    # refuses has no escape, so a literal like that goes in a variable. Only
    # such a server may be dialled on ``MCPConfig.private_networks``, and over
    # http there; one on a credential kind (``auth``) that lives on a private
    # network sets ``relay`` too.
    relay: bool = False
    # Whether this worker's readiness waits on the server, for a built-in
    # remote one: ``required`` makes ``/health`` 503 while it has failed
    # discovery, ``optional`` leaves it 200 and names it as degraded. A
    # server awaiting a credential fails neither.
    readiness: Literal["required", "optional"] = "required"
    # How long, in seconds, the relay lets one tools/call to this server run,
    # in place of its fixed wall clock; the computer waits that long plus the
    # margin it keeps over the fixed one. Only for a built-in http server the
    # relay dials (``relay`` or a credential kind). Discovery keeps its own
    # limits. A proxy between a computer and the relay has a read timeout of
    # its own: a limit longer than it is cut there first, without the relay's
    # error code, while the relay goes on with the call, so raise that hop
    # before setting a longer limit.
    timeout_seconds: RelayTimeout | None = None
    # Parameters the host fills from the caller on every call, by parameter
    # name, each with the word of the argument source the application
    # defines for it. The relay overwrites them in every tools/call frame,
    # and discovery takes them out of every tool's top-level `properties`.
    # A key is the vendor's exact spelling: a tool that spells one otherwise
    # fails discovery, since the relay writes only this spelling and takes
    # out every other. A spelling the vendor reads that does not fold to
    # this one (`tenantId` beside `tenant_id`) is not covered. A tool whose
    # schema is not a plain object (a root `$ref` or combinator,
    # `additionalProperties` other than false) is always filled; a parameter
    # it declares only through such a reference stays shown to the model by
    # name, its value still overwritten, so check a vendor's schemas before
    # naming one of its parameters here. Only tools/call frames are filled:
    # a scope a vendor binds at `initialize` is not. Only for a built-in http
    # server the relay dials with a credential of the deployment's
    # (configured headers or a credential kind): without one, anyone who
    # learnt its url could call it with arguments of their own.
    host_arguments: dict[str, str] = Field(default_factory=dict)
    # Who this server is offered to (``MCPAudience``); None offers it to
    # every user. Only for a built-in http server the relay dials with a
    # credential of the deployment's, as ``host_arguments``: the relay is
    # where the audience holds, and without a credential anyone who learnt
    # its url could call it around the relay. The skills of its bundle go
    # with it, so a limited server wants a bundle of its own.
    audience: MCPAudience | None = None
    # Headers the relay sends with every request to this server saying who
    # it is for, by header name (``X-`` and a token without ``_``), each with
    # the word of the caller value the application defines for it:
    # ``user_id`` is the user's id, and a pack may define more. They are laid
    # over the configured headers and the credential kind's, so neither the
    # computer nor the config can send another value under those names, and
    # so a configured header or one the kind sets may not be named here, in
    # any case and with ``_`` for ``-`` (``header_key``). A caller the
    # application has no value for (None) goes without the header; a value
    # that cannot be read, or cannot be sent as one header, refuses the call.
    # A host's discovery of the server is for no one and sends none of them.
    # Only for a built-in http server the relay dials with a credential of
    # the deployment's, as ``host_arguments``: one anyone could call directly
    # would believe whichever value they sent. They name a person to the
    # vendor, so a shared workspace's computer, whose calls are its holder's,
    # goes without the server.
    identity_headers: dict[str, str] = Field(default_factory=dict)
    # Whether the computer's client keeps a copy of each successful reply
    # this server gives the agent's code, in the calling workspace's
    # ``WorkspaceLayout.TOOL_RESULTS_DIR``, so a script that dies after a
    # paid call can read the reply back rather than pay again. Only for a
    # trusted server: the client ignores it on a user or organization one.
    save_results: bool = False
    # Whether boot may read this server's tools from a process it shares with
    # others that say so (``harness.core.mcp_shared_listing``). Only for a
    # bundle's own script, which lists there what it lists alone.
    listed_together: bool = False
    # How many calls the computer's client lets this stdio server answer at
    # once. One by default, since a server may keep state between calls or
    # block on each. Only for a trusted server, and only one whose tools are
    # async: the client ignores it on a user or organization one. An http
    # server's calls always overlap.
    concurrent_calls: int = Field(default=1, ge=1, le=16)

    @property
    def relay_bound(self) -> bool:
        """Whether the sandbox reaches this server only through the egress relay.

        An organization connector is relay-bound whether or not the member
        holds a connection: its credential is resolved per call host-side.
        """
        return (
            self.oauth_connection_id is not None
            or self.source == "org"
            or self.relay
            or self.auth not in (None, DATA_TOKEN_AUTH)
        )

    @field_validator("auth")
    @classmethod
    def _auth_is_a_word(cls, v: str | None) -> str | None:
        if v is not None and not CONFIG_WORD.fullmatch(v):
            raise ValueError(f"auth {v!r} is not a word: lower-case letters, digits and underscores")
        return v

    @field_validator("host_arguments")
    @classmethod
    def _host_arguments_are_names_and_words(cls, v: dict[str, str]) -> dict[str, str]:
        from harness.core.mcp_schema import fold_name

        folded: dict[str, str] = {}
        for param, word in v.items():
            if not PARAMETER_NAME.fullmatch(param):
                raise ValueError(f"host_arguments: {param!r} is not a parameter name")
            if not CONFIG_WORD.fullmatch(word):
                raise ValueError(
                    f"host_arguments.{param}: {word!r} is not a word: lower-case "
                    f"letters, digits and underscores"
                )
            # The relay matches an argument's name without case, so two
            # spellings of one name would be one parameter filled twice.
            if (other := folded.setdefault(fold_name(param), param)) != param:
                raise ValueError(
                    f"host_arguments: {other!r} and {param!r} differ only in case"
                )
        return v

    @field_validator("identity_headers")
    @classmethod
    def _identity_headers_are_names_and_words(cls, v: dict[str, str]) -> dict[str, str]:
        from src.utils.egress_guard import RESERVED_HEADERS

        seen: dict[str, str] = {}
        for name, word in v.items():
            if "_" in name:
                raise ValueError(
                    f"identity_headers: {name!r} holds '_', which many servers read "
                    f"as '-': spell it with '-'"
                )
            if not IDENTITY_HEADER_NAME.fullmatch(name):
                raise ValueError(
                    f"identity_headers: {name!r} is not a header name starting X-"
                )
            if header_key(name) in RESERVED_HEADERS | RELAY_CLIENT_HEADERS:
                raise ValueError(f"identity_headers: {name!r} is the relay's to set")
            if not CONFIG_WORD.fullmatch(word):
                raise ValueError(
                    f"identity_headers.{name}: {word!r} is not a word: lower-case "
                    f"letters, digits and underscores"
                )
            # Header names are compared without case on the wire, so two
            # spellings would be one header sent twice.
            if (other := seen.setdefault(header_key(name), name)) != name:
                raise ValueError(f"identity_headers: {other!r} and {name!r} differ only in case")
        return v

    def _needs_a_credentialed_relayed_builtin(self, key: str, around: str) -> None:
        # Only the relay holds what ``key`` asks, and only a server that
        # refuses a caller without the deployment's credential cannot be
        # called around it.
        if (
            self.source != "builtin"
            or self.transport != "http"
            or not self.url
            or not self.relay_bound
        ):
            raise ValueError(
                f"MCP server {self.name!r}: {key} needs a built-in http server "
                f"with a url that the relay dials (relay: true, or an auth credential kind)"
            )
        if not self.headers and self.auth in (None, DATA_TOKEN_AUTH):
            raise ValueError(
                f"MCP server {self.name!r}: {key} needs a credential the relay "
                f"sends (configured headers, or an auth credential kind), or anyone who "
                f"learnt its url could call it {around}"
            )

    @model_validator(mode="after")
    def _host_arguments_need_a_credentialed_relayed_builtin(self) -> Self:
        if self.host_arguments:
            self._needs_a_credentialed_relayed_builtin(
                "host_arguments", "with arguments of their own"
            )
        return self

    @model_validator(mode="after")
    def _identity_headers_need_a_credentialed_relayed_builtin(self) -> Self:
        if not self.identity_headers:
            return self
        self._needs_a_credentialed_relayed_builtin(
            "identity_headers", "naming whoever they like"
        )
        # The configured value would never be sent, and reads as if it were.
        named = {header_key(name) for name in self.identity_headers}
        configured = sorted(name for name in self.headers if header_key(name) in named)
        if configured:
            raise ValueError(
                f"MCP server {self.name!r}: header {configured[0]!r} is configured and "
                f"named in identity_headers; the relay sends the caller's value under it"
            )
        return self

    @model_validator(mode="after")
    def _audience_needs_a_credentialed_relayed_builtin(self) -> Self:
        if self.audience is not None:
            self._needs_a_credentialed_relayed_builtin("audience", "whoever they are")
        return self

    @model_validator(mode="after")
    def _timeout_is_relayed_builtin_only(self) -> Self:
        # Only the relay enforces it, and only a server the operator declared
        # may hold the relay that long.
        if self.timeout_seconds is None:
            return self
        if (
            self.source != "builtin"
            or self.transport != "http"
            or not self.url
            or not self.relay_bound
        ):
            raise ValueError(
                f"MCP server {self.name!r}: timeout_seconds needs a built-in http server "
                f"with a url that the relay dials (relay: true, or an auth credential kind)"
            )
        return self

    @model_validator(mode="after")
    def _auth_is_builtin_http_only(self) -> Self:
        # Any such credential reaches the vendor on the user's behalf, so only a
        # server the operator configured may name one, and only over the one
        # transport whose requests the client stamps and the relay dials.
        if self.auth is None:
            return self
        if self.source != "builtin" or self.transport != "http" or not self.url:
            raise ValueError(
                f"MCP server {self.name!r}: auth {self.auth!r} needs a built-in http server with a url"
            )
        return self

    @model_validator(mode="after")
    def _relay_is_builtin_http_only(self) -> Self:
        # The relay dials streamable HTTP with the deployment's environment
        # behind it, so only a server the operator declared, at an address.
        if not self.relay:
            return self
        if self.source != "builtin" or self.transport != "http" or not self.url:
            raise ValueError(
                f"MCP server {self.name!r}: relay needs a built-in http server with a url"
            )
        if self.auth == DATA_TOKEN_AUTH:
            raise ValueError(
                f"MCP server {self.name!r}: relay cannot go with auth {DATA_TOKEN_AUTH!r}, "
                f"which the computer sends on a server it dials itself"
            )
        return self

    @model_validator(mode="after")
    def _backend_url_is_direct_builtin_http_only(self) -> Self:
        # This process can reach addresses no user may make it dial, so only
        # a server the operator declared names one; and only one a computer
        # dials at its url, since the relay dials the url of any other,
        # pinned to the addresses it allows.
        if self.backend_url is None:
            return self
        if self.source != "builtin" or self.transport != "http" or not self.url:
            raise ValueError(
                f"MCP server {self.name!r}: backend_url needs a built-in http server with a url"
            )
        if self.relay_bound:
            setting = "relay" if self.relay else f"auth {self.auth!r}"
            raise ValueError(
                f"MCP server {self.name!r}: backend_url cannot go with {setting}: the relay "
                f"dials this server at its url and computers never do, so write the address "
                f"the backend should dial as url (with relay, a private one is reached by "
                f"listing its network in mcp.private_networks)"
            )
        refusal = _backend_url_refusal(self.backend_url)
        if refusal is not None:
            raise ValueError(f"MCP server {self.name!r}: backend_url {refusal}")
        return self

    @model_validator(mode="after")
    def _readiness_is_builtin_remote_only(self) -> Self:
        # Only a built-in remote server is waited for at boot and healed in
        # the background, so only its failure is readiness's to weigh.
        if self.readiness == "optional" and (
            self.source != "builtin" or self.transport not in ("http", "sse")
        ):
            raise ValueError(
                f"MCP server {self.name!r}: readiness 'optional' needs a built-in "
                f"http or sse server"
            )
        return self

    @model_validator(mode="after")
    def _relayed_headers_leave_the_framing_to_the_relay(self) -> Self:
        # The relay lays these over a request it framed: a reserved name would
        # override the pinned host, the framing, or the MCP session, and the
        # client the relay names (``RELAY_CLIENT_HEADERS``) is laid over them.
        if self.source != "builtin" or not self.relay_bound:
            return self
        from src.utils.egress_guard import RESERVED_HEADERS

        reserved = sorted(
            name
            for name in self.headers
            if header_key(name) in RESERVED_HEADERS | RELAY_CLIENT_HEADERS
        )
        if reserved:
            raise ValueError(
                f"MCP server {self.name!r}: header {reserved[0]!r} is the relay's to set, "
                f"not the config's"
            )
        return self


class MCPConfig(BaseModel):
    """MCP server configurations.

    By default, no MCP servers are configured. Add servers to enable
    additional tools for the agent.
    """

    servers: list[MCPServerConfig] = Field(default_factory=list)
    tool_discovery_enabled: bool = True
    lazy_load: bool = True
    cache_duration: int | None = None
    tool_exposure_mode: ToolExposureMode = "summary"
    # Networks (CIDR) where the relay, and discovery, may dial a built-in
    # that sets ``relay``, over http as well as https. Anywhere else it dials public addresses only, over
    # https; link-local is never reachable, and a list reaching into it is
    # refused. Loopback is reachable only when listed.
    private_networks: list[str] = Field(default_factory=list)

    @field_validator("private_networks")
    @classmethod
    def _networks_are_networks(cls, v: list[str]) -> list[str]:
        from src.utils.egress_guard import overlaps_never_listed

        for written in v:
            try:
                network = ipaddress.ip_network(written, strict=True)
            except ValueError as e:
                raise ValueError(f"private_networks: {written!r} is not a network: {e}") from e
            if overlaps_never_listed(network):
                raise ValueError(
                    f"private_networks: {written!r} reaches link-local addresses "
                    f"(169.254.0.0/16, fe80::/10), or an IPv6 range that can carry "
                    f"them (6to4, Teredo, local-use NAT64), which the relay never dials"
                )
        return v

    @property
    def allowed_networks(self) -> tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...]:
        """``private_networks`` as networks, for the relay's pin."""
        return tuple(ipaddress.ip_network(n) for n in self.private_networks)


class LoggingConfig(BaseModel):
    """Logging configuration with sensible defaults."""

    level: str = "INFO"
    file: str = "logs/agent.log"


class FilesystemConfig(BaseModel):
    """Filesystem access configuration for first-class filesystem tools.

    ``allowed_directories`` and ``denied_directories`` are derived from
    ``working_directory`` by default so you only need to set one value.

    Note: this validation is enforced for first-class filesystem tools only.
    """

    # SandboxLayout.default().root. Spelled out because harness.core imports
    # this module, so importing the layout at module scope would cycle; the
    # layout test pins this literal to it.
    working_directory: str = "/home/workspace"
    allowed_directories: list[str] | None = None
    denied_directories: list[str] | None = None
    enable_path_validation: bool = True

    def model_post_init(self, __context: Any) -> None:
        """Derive allowed/denied directories from working_directory when not set."""
        # Imported here, not at module scope: harness.core.__init__ imports
        # this module, so the layout can only be reached once both exist.
        from harness.core.paths import SandboxLayout

        layout = SandboxLayout(self.working_directory)
        if self.allowed_directories is None:
            object.__setattr__(self, "allowed_directories", layout.allowed_directories)
            self.__pydantic_fields_set__.discard("allowed_directories")
        if self.denied_directories is None:
            object.__setattr__(self, "denied_directories", layout.denied_directories)
            self.__pydantic_fields_set__.discard("denied_directories")


class DockerConfig(ResourceTieredConfig):
    """Docker sandbox provider configuration.

    Mount options (combined freely):

    * **dev_mode + host_work_dir** — bind-mount a host directory as the
      sandbox working directory, a folder of its own per container under
      ``host_work_dir``.  Files appear on both sides instantly.  Only an
      open-source server (``HOST_MODE=oss``) runs it.
    * **volumes** — arbitrary extra mounts in Docker bind format
      (``"host_path:container_path[:ro]"``), mounted into every container
      this provider creates, whoever it belongs to.  Useful for datasets or
      models every sandbox may read.

    Examples::

        # Dev mode — edit files on host, see changes in sandbox
        docker:
          dev_mode: true
          host_work_dir: "/Users/me/project/sandbox-work"

        # Extra read-only data mount
        docker:
          volumes:
            - "/data/datasets:/mnt/datasets:ro"

        # Both
        docker:
          dev_mode: true
          host_work_dir: "/Users/me/work"
          volumes:
            - "/data/models:/mnt/models:ro"
    """

    # No TIER_CEILING: the host is the limit, and Docker refuses a container
    # above it at create.
    image: str = "langalpha-sandbox:latest"
    working_dir: str = "/home/workspace"  # fallback; filesystem.working_directory is authoritative
    # Docker never stops a container on idle, only the server does. The longest
    # it leaves one up, whatever its owner's stay (``IdleStopConfig``).
    auto_stop_interval: int = 3600
    # Floor for every tier: a single-host deployment sized its containers here
    # before tiers existed, and a named tier may only raise that, never lower it.
    memory_limit: str = "4g"
    cpu_count: float = 2.0
    # A tier's disk only reaches the container on a storage driver that supports
    # per-container quotas (overlay2 on xfs with pquota, btrfs, zfs, devicemapper);
    # every other driver rejects the option outright, so it is opt-in.
    storage_quota_enabled: bool = False
    dev_mode: bool = False
    host_work_dir: str | None = None
    volumes: list[str] = Field(default_factory=list)
    # "bridge" joins a bridge network of the provider's own on which containers
    # cannot reach one another, though each reaches the internet and this
    # host. Anything else is Docker's own network mode or a network's name
    # ("none", "host", "default" for Docker's default bridge, where containers
    # reach one another).
    network_mode: str = "bridge"
    preview_proxy_ports: str = "13000-13009"
    preview_base_url: str | None = None
    # The host address preview ports are published on, where the browser
    # opens them. Loopback keeps them from other machines on the network. A
    # server in a container on a native Linux daemon (the compose stack)
    # reaches the host only by a bridge gateway, which loopback does not
    # answer, so an open-source server publishes each port there as well,
    # found on its own; every container on the host reaches that address. A
    # multi-user server never adds it: one there, or a preview_base_url naming
    # another host, needs this set to an address those reach.
    publish_address: str = "127.0.0.1"


def _single_tier() -> dict[str, ResourceTier]:
    return {"standard": ResourceTier(cpu=1, memory=1, disk=1)}


class SSHConfig(ResourceTieredConfig):
    """A machine the user brings, reached over SSH.

    The deployment's section holds only the tunables; the target (host, user,
    pinned host key, whose client key) is each computer's own
    ``provider_config``, set by the server when the computer is added, never
    by the YAML. The machine's size is its own, so the kind has one tier and
    the tier is never shown.
    """

    host: str = ""
    port: int = Field(default=22, ge=1, le=65535)
    username: str = ""
    # The machine's public host key as an OpenSSH line ("ssh-ed25519 AAAA..."),
    # pinned when the computer is added. A connection presenting any other key
    # is refused.
    host_key: str = ""
    # The user whose client key authenticates, which only the server sets.
    key_owner: str = ""
    runtime_profile: Literal["full", "minimal"] = "full"
    reuse_dependencies: bool = False
    runtime_options: tuple[str, ...] = ()
    # The tunnel of a machine that connects out to the deployment's gateway,
    # which only the server sets. With one, ``host`` is the machine's name and
    # ``port`` its sshd's port on the machine itself; nothing dials either.
    tunnel: str = ""
    # LangAlpha's helper answers for the machine rather than an sshd, which
    # only the server sets, from the probe. The helper keeps the key in its
    # own folder, so nothing of ours is in the login's ~/.ssh.
    helper: bool = False
    # The machine's system as ``uname -s`` names it ("Darwin", "Linux"), which
    # only the server sets, from the probe. Nothing connects by it: it tells
    # the agent a Mac's command line tools are not GNU's.
    os: str = ""
    # How long a quiet computer keeps each worker's session for it. The
    # server never stops the computer for being quiet: the machine is its
    # owner's, costs the deployment nothing running, and a stop would end the
    # owner's own work there. Only the server's own state for it goes.
    auto_stop_interval: int = Field(default=7200, ge=60)
    # The server dials each machine itself, so by default it connects only to
    # public addresses: a user's machine is never a way into the network the
    # server sits on. A deployment whose users' machines are on its own LAN or
    # VPN turns this on.
    allow_private_addresses: bool = False
    # Dials per user per hour to addresses the user names (a probe, a pairing
    # report, a create), counted by host and port tried. Starting a computer
    # that exists is not counted. 0 is no limit.
    dials_per_hour: int = Field(default=60, ge=0)
    # The machine belongs to whoever added it, so by default nothing this
    # deployment holds reaches it (``SandboxProvider.trusted_host``). A
    # deployment whose every user may hold its keys, one person self-hosting
    # most often, turns this on, and its machines get the env any computer
    # does, the built-in servers' keys included. Each machine's env follows
    # this at its next open, so turning it off takes those keys off.
    trusted_host: bool = False
    # The addresses this deployment's SSH connections reach machines from, as
    # the machines see them (IPs or CIDR networks). Named, the key's line on
    # every machine admits logins only from these and from the machine itself,
    # so a copy of the key is no use elsewhere. Empty, it admits any address,
    # since where a self-hosted server's connections come from is not known.
    login_from: list[str] = Field(default_factory=list)
    connect_timeout: int = Field(default=10, ge=1)
    keepalive_interval: int = Field(default=15, ge=1)
    keepalive_count_max: int = Field(default=3, ge=1)
    # The first start installs the Python runtime, which downloads about a
    # gigabyte of packages on the machine's own network.
    bootstrap_timeout: int = Field(default=1800, ge=60)
    helper_prepare_browsing: bool = False
    # SSH computers one user may have, 0 for no limit. The plan's computer
    # cap leaves them out, the machines being their owners', but each still
    # holds a connection, a tunnel and its sweeps on this server.
    max_computers_per_user: int = Field(default=20, ge=0)
    resource_tiers: dict[str, ResourceTier] = Field(
        default_factory=_single_tier, validate_default=True
    )

    # Each computer's own, in its ``provider_config``.
    TARGET_FIELDS: ClassVar[tuple[str, ...]] = (
        "host",
        "port",
        "username",
        "host_key",
        "key_owner",
        "runtime_profile",
        "reuse_dependencies",
        "runtime_options",
        "tunnel",
        "helper",
        "os",
    )

    @field_validator("login_from")
    @classmethod
    def _login_sources(cls, entries: list[str]) -> list[str]:
        # As sshd's from= reads them. A host name is refused: sshd matches one
        # only where it resolves clients by name, which it does not by default.
        sources = []
        for entry in entries:
            try:
                network = ipaddress.ip_network(str(entry).strip(), strict=False)
            except ValueError:
                raise ValueError(
                    f"sandbox.ssh.login_from: {entry!r} is not an IP address or network"
                ) from None
            sources.append(
                str(network.network_address)
                if network.num_addresses == 1
                else str(network)
            )
        return list(dict.fromkeys(sources))

    @classmethod
    def from_section(cls, data: Mapping[str, Any] | None = None) -> Self:
        """The deployment's section, which may not name any computer's target.

        A computer's ``provider_config`` is laid over these settings, so a
        target set here would reach every computer that lacks the key, and a
        tunnel would route them all through one machine without a word.
        """
        named = [key for key in cls.TARGET_FIELDS if key in (data or {})]
        if named:
            raise ValueError(
                f"sandbox.ssh cannot set {', '.join(named)}: each computer has "
                "its own, which the server sets when the computer is added"
            )
        return cls(**(data or {}))


def _this_machine_cpus() -> int:
    """The CPUs of this machine that code may run on at once: no more than the
    largest tier a cloud computer has, nor than one for each share of memory
    that tier gives a CPU. The machine is its owner's, and at work on other
    things too."""
    most = _large_resource_tiers()["xlarge"]
    try:
        memory = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") / 2**30
    except (AttributeError, OSError, ValueError):
        memory = 0.0  # not said here: one run at a time
    # Rounded, since a machine reports a little less than it was sold with.
    by_memory = round(memory * most.cpu / most.memory)
    return max(1, min(os.cpu_count() or 1, most.cpu, by_memory))


class LocalConfig(ResourceTieredConfig):
    """The machine the server itself runs on, as the desktop app bundles it.

    Only a build that turns it on offers it (``providers.local``). The machine's
    size is its own, so the kind has one tier and the tier is never shown.
    """

    # How long a quiet computer keeps each worker's session for it. As on any
    # machine of its owner's, the server never stops it for being quiet: only
    # the server's own state for it goes.
    auto_stop_interval: int = Field(default=3600, ge=60)
    # The first start installs the Python runtime on the owner's own network.
    bootstrap_timeout: int = Field(default=1800, ge=60)
    resource_tiers: dict[str, ResourceTier] = Field(
        default_factory=_single_tier, validate_default=True
    )

    def code_run_tiers(self) -> dict[str, ResourceTier]:
        """With this machine's CPUs, which the placeholder tier does not say;
        tiers the deployment wrote stand."""
        if "resource_tiers" in self.model_fields_set:
            return self.resource_tiers
        cpu = _this_machine_cpus()
        return {n: t.model_copy(update={"cpu": cpu}) for n, t in self.resource_tiers.items()}


class PlatformSecretDefinition(BaseModel):
    """One backend-owned platform credential, declared in agent_config.yaml.

    The set of entries is the deployment's platform-secret catalog: convergence,
    certification, and the fleet generation all operate on every entry at once,
    and any set change registers as an identity change that re-pends the fleet.
    Declared in deployment config (not code) so the OSS repo reveals the
    mechanism without the hosted vendor list.

    ``header`` is the request header that carries the credential. Daytona
    substitutes the placeholder wherever the sandbox puts it and ignores this;
    E2B sets this one header, and only it, on requests to ``hosts``.
    """

    model_config = ConfigDict(frozen=True)

    source_env_var: str
    sandbox_env_var: str
    name_suffix: str
    description: str
    hosts: tuple[str, ...]
    header: str | None = None

    @field_validator("source_env_var", "sandbox_env_var")
    @classmethod
    def _validate_env_var(cls, v: str) -> str:
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*", v):
            raise ValueError(f"invalid environment variable name: {v!r}")
        return v

    @field_validator("name_suffix")
    @classmethod
    def _validate_name_suffix(cls, v: str) -> str:
        # Length-bounded so the derived Secret name (namespace + '-' + suffix)
        # stays under the provider/DB limit enforced in resolve_platform_secrets.
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,62}", v):
            raise ValueError(f"invalid Secret name suffix: {v!r}")
        return v

    @field_validator("hosts")
    @classmethod
    def _validate_hosts(cls, v: tuple[str, ...]) -> tuple[str, ...]:
        if not v:
            raise ValueError("hosts must name at least one egress target")
        for host in v:
            if not re.fullmatch(r"[a-z0-9]([a-z0-9.-]*[a-z0-9])?", host):
                raise ValueError(f"invalid egress host: {host!r}")
        return v

    @field_validator("header")
    @classmethod
    def _validate_header(cls, v: str | None) -> str | None:
        if v is not None and not re.fullmatch(r"[A-Za-z0-9!#$%&'*+.^_`|~-]+", v):
            raise ValueError(f"invalid header name: {v!r}")
        return v


class IdleStays(BaseModel):
    """Seconds a computer stays up once nothing runs on it, by what used it last."""

    model_config = ConfigDict(extra="forbid")

    # An automation's or a wakeup's turn, which leaves nobody waiting.
    unattended: int = Field(ge=60)
    # A start ahead of a message (a click in the app, a workspace opened) that
    # none followed. The web app asks again every 4 minutes while someone works
    # in it, so a shorter one stops a computer under them.
    warm: int = Field(ge=60)
    # A person's use: a message, a file edit, a terminal.
    inactive: int = Field(ge=60)

    @model_validator(mode="after")
    def _longer_for_a_likelier_return(self) -> Self:
        # Every use moves the stamp ``unattended`` counts from, so a shorter
        # stay for another use would never be the one that counts.
        if not self.unattended <= self.warm <= self.inactive:
            raise ValueError("an idle_stop profile needs unattended <= warm <= inactive")
        return self

    def capped(self, longest: int) -> "IdleStays":
        return IdleStays(**{use: min(s, longest) for use, s in self.model_dump().items()})


class IdleStopConfig(BaseModel):
    """The profiles a computer's owner picks from (``Readiness``). A provider's
    ``auto_stop_interval`` caps every stay, and a machine the user brings is
    never stopped."""

    model_config = ConfigDict(extra="forbid")

    saver: IdleStays = IdleStays(unattended=120, warm=300, inactive=300)
    balanced: IdleStays = IdleStays(unattended=300, warm=300, inactive=1200)
    ready: IdleStays = IdleStays(unattended=300, warm=600, inactive=3600)

    def profile(self, readiness: str | None) -> IdleStays:
        """The one named, balanced when none is."""
        return {"saver": self.saver, "ready": self.ready}.get(readiness or "", self.balanced)


class SandboxConfig(BaseModel):
    """Provider-agnostic sandbox configuration wrapper."""

    provider: Literal["daytona", "daytona_v2", "docker", "e2b", "local", "memory"] = "daytona"
    # Kinds a new computer may be created on besides ``provider``, which stays
    # the default. Only this list offers a kind: holding its credentials does
    # not, since one environment often carries keys for several providers. A
    # self-hosted owner who chose where code runs in the app has said which
    # keys are meant, so there the list also holds what can run now
    # (``KindsInReach``, applied by ``create_sandbox_config``). ``ssh`` is only
    # ever offered: a computer on it needs a machine its owner names, so it
    # cannot be the default.
    offered_providers: tuple[
        Literal["daytona", "daytona_v2", "docker", "e2b", "local", "ssh"], ...
    ] = ()
    # Kinds only some people may pick, whom the server knows by a grant rather
    # than by their plan. One listed in ``offered_providers`` too is open to all.
    granted_providers: tuple[Literal["daytona", "daytona_v2", "docker", "e2b"], ...] = ()
    daytona: DaytonaConfig = Field(default_factory=DaytonaConfig)
    daytona_v2: DaytonaV2Config = Field(default_factory=DaytonaV2Config)
    e2b: E2BConfig = Field(default_factory=E2BConfig)
    docker: DockerConfig = Field(default_factory=DockerConfig)
    ssh: SSHConfig = Field(default_factory=SSHConfig)
    local: LocalConfig = Field(default_factory=LocalConfig)
    idle_stop: IdleStopConfig = Field(default_factory=IdleStopConfig)
    platform_secrets: tuple[PlatformSecretDefinition, ...] = ()
    # Held progress reads a second each server worker may spend across the
    # computers it follows; past it every such follower's tick stretches to
    # fit (``jobs/LIVE_PROGRESS.md``). A streamed computer costs none.
    progress_exec_budget: float = Field(default=20.0, gt=0)
    # The most computers one server worker follows progress on at once; the
    # rest wait for a worker with room.
    progress_followers_max: int = Field(default=64, ge=1)

    def creatable_providers(self) -> tuple[str, ...]:
        """The kinds a new computer may be created on, the default first.

        Deduplicated because ``SANDBOX_PROVIDER`` can move the deployment onto
        a kind the config also offers. A kind the build does not offer is left
        out whatever the config says: ``local`` runs agent code as the server's
        own user, and a build that turned Docker off knows its containers could
        not reach this server.
        """
        refused = kind_refusals()
        return tuple(
            kind
            for kind in dict.fromkeys(
                (self.provider, *self.offered_providers, *self.granted_providers)
            )
            if refused.get(kind) != KIND_NOT_OFFERED
        )

    def needs_grant(self, kind: str) -> bool:
        """Whether ``kind`` is offered through ``granted_providers`` alone."""
        return kind in self.granted_providers and kind not in (
            self.provider, *self.offered_providers
        )

    def settings_for(
        self, kind: str
    ) -> DaytonaConfig | DaytonaV2Config | DockerConfig | E2BConfig | SSHConfig | LocalConfig:
        """The settings computers of ``kind`` are built from.

        Each kind's settings sit under a field of the kind's own name, so a
        kind is known exactly when such a field holds provider settings.

        Raises:
            ValueError: If ``kind`` names no provider with settings here.
        """
        settings = (
            getattr(self, kind)
            if isinstance(kind, str) and kind in type(self).model_fields
            else None
        )
        if not isinstance(settings, ResourceTieredConfig):
            raise ValueError(f"Unknown sandbox provider: {kind!r}")
        return settings  # type: ignore[return-value]

    @model_validator(mode="after")
    def _validate_unique_platform_secrets(self) -> "SandboxConfig":
        # Both keys must be unique across the catalog: a duplicate
        # sandbox_env_var collapses the binding map (and collides the rollout
        # row keyed on it), and a duplicate name_suffix resolves two entries to
        # one provider Secret — either silently mounts the wrong credential.
        for field in ("sandbox_env_var", "name_suffix"):
            values = [getattr(d, field) for d in self.platform_secrets]
            duplicates = sorted({v for v in values if values.count(v) > 1})
            if duplicates:
                raise ValueError(
                    f"duplicate {field} in platform_secrets: {duplicates}"
                )
        return self


def detect_provider_kind(
    daytona_api_key: str = "", environ: Mapping[str, str] | None = None
) -> str:
    """The provider a deployment that names none runs on, read from its keys.

    Daytona wins when several keys are set, then E2B, and a deployment with none runs
    sandboxes on the local Docker daemon. That holds where the build turned
    Docker off too: it is then the fallback a self-hosted owner is asked to
    replace, and ``creatable_providers`` never creates a computer on it.
    """
    environ = os.environ if environ is None else environ
    if daytona_api_key or environ.get("DAYTONA_API_KEY"):
        return "daytona"
    if environ.get("E2B_API_KEY"):
        return "e2b"
    if environ.get("DAYTONA_V2_API_KEY"):
        return "daytona_v2"
    return "docker"


#: Why a kind cannot run a computer now, as ``kind_availability`` answers.
KIND_NOT_OFFERED = "not_offered"
KIND_NO_KEY = "no_key"
KIND_DAEMON_UNREACHABLE = "daemon_unreachable"

#: The kinds reached with an API key, by the variable that holds it.
KEYED_KINDS: dict[str, str] = {
    "daytona": DaytonaConfig.ENV_FIELDS["api_key"],
    "e2b": E2BConfig.ENV_FIELDS["api_key"],
    "daytona_v2": DaytonaV2Config.ENV_FIELDS["api_key"],
}


def kind_refusals(environ: Mapping[str, str] | None = None) -> dict[str, str | None]:
    """What stands in a kind's way however long one waits: the build's gates
    and the API keys. None where nothing does.

    ``kind_availability`` adds the one fact that changes by the moment, whether
    the Docker daemon answers; callers that cannot wait on it read this alone.
    A kind not listed (``ssh``) has nothing to refuse it here.
    """
    from harness.core.sandbox.providers.local import local_computer_allowed

    environ = os.environ if environ is None else environ
    # A build sets LANGALPHA_DOCKER_COMPUTERS=0 where it knows a container
    # could not reach this server: one listening on loopback, on a system where
    # containers have only the bridge.
    refusals: dict[str, str | None] = {
        "local": None if local_computer_allowed() else KIND_NOT_OFFERED,
        "docker": (
            KIND_NOT_OFFERED if environ.get("LANGALPHA_DOCKER_COMPUTERS") == "0" else None
        ),
    }
    for kind, key in KEYED_KINDS.items():
        refusals[kind] = None if environ.get(key) else KIND_NO_KEY
    return refusals


async def docker_reachable(timeout: float = 1.5) -> bool:
    """A real ping of the daemon, the same socket lookup the provider uses."""
    import asyncio

    try:
        import aiodocker
    except ImportError:
        return False
    client = None
    try:
        async with asyncio.timeout(timeout):
            client = aiodocker.Docker()
            await client.version()
        return True
    except Exception as exc:  # noqa: BLE001 - every failure means the same thing here
        logger.debug("Docker daemon not reachable: %s", type(exc).__name__)
        return False
    finally:
        if client is not None:
            try:
                await client.close()
            except Exception:  # noqa: BLE001
                pass


async def kind_availability(
    environ: Mapping[str, str] | None = None,
) -> dict[str, str | None]:
    """Whether each kind could run a computer now: None, or why not.

    The daemon is asked once, and only where the build offers Docker.
    """
    availability = kind_refusals(environ)
    if availability["docker"] is None and not await docker_reachable():
        availability["docker"] = KIND_DAEMON_UNREACHABLE
    return availability


@dataclass(frozen=True)
class KindsInReach:
    """Where a self-hosted owner said code runs, in the app, and what each
    kind could do at that moment. Its presence means the owner chose."""

    chosen: str
    availability: Mapping[str, str | None]

    def offered(self) -> tuple[str, ...]:
        """The choice beside every other kind that would work now. ``local`` only
        as the choice: it runs the agent with no isolation, and choosing it in
        the app is where that is said."""
        kinds = (self.chosen, *KEYED_KINDS, "docker")
        return tuple(
            kind
            for kind in dict.fromkeys(kinds)
            if self.availability.get(kind, KIND_NOT_OFFERED) is None
            and (kind != "local" or kind == self.chosen)
        )


def validate_sandbox_api_keys(sandbox: SandboxConfig) -> None:
    """Require the credentials of every kind a new computer may be created on.

    An offered kind without them would accept computers that can never start.

    Raises:
        ValueError: If a creatable kind's API key is missing
    """
    for kind in sandbox.creatable_providers():
        try:
            settings = sandbox.settings_for(kind)
        except ValueError:
            # The in-memory test provider has no settings and no key.
            continue
        if isinstance(settings, CredentialedSandboxConfig):
            settings.require_api_key()


class CoreConfig(BaseModel):
    """Core infrastructure configuration.

    Contains settings for sandbox, MCP servers, filesystem, security, and logging.
    LLM configuration is handled separately in src/config/agent.py.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    # Sub-configurations
    sandbox: SandboxConfig
    security: SecurityConfig
    mcp: MCPConfig
    logging: LoggingConfig
    filesystem: FilesystemConfig
    config_file_dir: Path | None = Field(default=None, exclude=True)

    @property
    def daytona(self) -> DaytonaConfig:
        """Backward-compat shim: config.daytona -> config.sandbox.daytona."""
        return self.sandbox.daytona

    def validate_api_keys(self) -> None:
        """Validate that required API keys are present.

        Raises:
            ValueError: If required API keys are missing
        """
        validate_sandbox_api_keys(self.sandbox)


def create_default_security_config() -> SecurityConfig:
    """Create SecurityConfig with sensible defaults for Daytona sandbox execution."""
    return SecurityConfig()
