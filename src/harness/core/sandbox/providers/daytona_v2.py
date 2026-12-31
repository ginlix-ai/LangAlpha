"""Sandboxes on Daytona's second platform: microVMs built from one image.

A kind of its own beside ``daytona``, whose platform keeps its own sandboxes,
images and Secrets. The two share a vendor and a name; no sandbox of one is
reachable through the other.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import structlog
from daytona import v2
from daytona.v2.errors import DaytonaError, NotFoundError

from harness.config.core import DaytonaV2Config, PlatformSecretDefinition, ResourceTier
from harness.core.paths import DEFAULT_SANDBOX_ROOT
from harness.core.sandbox._defaults import SANDBOX_FALLBACK_CPU, sandbox_thread_env
from harness.core.sandbox.abandoned import report_abandoned
from harness.core.sandbox.providers._client_lifetime import shielded
from harness.core.sandbox.providers._daytona_v2_client import (
    DaytonaV2Connection,
    classify,
    error_code,
    in_transition,
    is_transient,
)
from harness.core.sandbox.providers._daytona_v2_copy import copy_disk
from harness.core.sandbox.providers._daytona_v2_costs import cost_hours
from harness.core.sandbox.providers._image_recipe import (
    BASE_IMAGE,
    Copy,
    Env,
    ImageName,
    Recipe,
    Run,
    config_hash,
    image_identity,
    image_name,
    image_recipe,
)
from harness.core.sandbox.providers._tiers import resolve_tier
from harness.core.sandbox.providers.daytona_v2_runtime import (
    GONE_STATES,
    STATES,
    VCPU_PER_CORE,
    DaytonaV2Runtime,
    idle_policy,
)
from harness.core.sandbox.providers.daytona_v2_secrets import (
    DaytonaV2SecretReconciler,
    attachments,
)
from harness.core.sandbox.runtime import (
    SandboxAllocation,
    SandboxCostHour,
    SandboxFailureKind,
    SandboxGoneError,
    SandboxProvider,
    SandboxTransientError,
)

if TYPE_CHECKING:
    from harness.core.sandbox.platform_secrets import (
        ReconciledPlatformSecret,
        ResolvedPlatformSecret,
    )

logger = structlog.get_logger(__name__)

# How every sandbox id here starts.
_ID_PREFIX = "sbx_"
_IMAGE_NAME_INVALID = re.compile(r"[^a-z0-9_-]+")
# Bump when the translation of the recipe changes in a way the recipe's own
# identity does not record.
_IMAGE_REVISION = 1
IMAGE_READY = "ready"
IMAGE_IN_PROGRESS = frozenset({"queued", "pending", "building"})
# How long a create waits on an image some other process is building. A first
# build runs longer; the create then fails as transient and a retry waits again.
_IMAGE_WAIT_S = 300
# How long a build started here may run before it counts as failed.
_IMAGE_BUILD_S = 30 * 60
# What a failed create may spend finding and deleting the sandbox it named,
# past which the name goes to the abandoned-sandbox sweep instead.
_RECLAIM_BUDGET_S = 30


def _size_env(preset: ResourceTier) -> dict[str, str]:
    """What a program has to be told of the sandbox's size.

    A sandbox shows about 2 GB of memory until something uses more, so a program
    that sets its own limit from the total as it starts sets it far too low:
    DuckDB spills to disk past 1.5 GB and Node dies at 1.1, on any size. Daytona
    says to size such programs explicitly. What the agent installs itself
    (Java, Dask) it sizes by langalpha-doc's page on the computer.
    """
    return {
        **sandbox_thread_env(preset.cpu),
        # DuckDB has no variable of its own but reads Slurm's before it asks the
        # machine, and takes 80%. ``G`` is 10^9 bytes, so three quarters of the
        # real size. langalpha-doc names it as where the size is read.
        "SLURM_MEM_PER_NODE": f"{preset.memory}G",
        # In MB, for each process: a cap, which holds nothing until it is used.
        "NODE_OPTIONS": f"--max-old-space-size={preset.memory * 1024 // 2}",
    }


class DaytonaV2Provider(SandboxProvider):
    """Construction does no I/O: the server builds a provider per computer just
    to classify an error, and the client only dials when a call is made."""

    label = "Daytona"
    platform_secret_namespace_env = DaytonaV2Config.ENV_FIELDS["secret_namespace"]
    # Its env can be rewritten, and a stop (not the usual pause) ends every
    # process that read the old one.
    scrubs_platform_secrets = True
    holds_always_on = False
    reports_allocation = True
    reports_costs = True
    copies_disk = True

    def __init__(
        self,
        config: DaytonaV2Config,
        working_dir: str | None = None,
        *,
        # Daytona holds a Secret's routing itself, so the catalog is not needed.
        platform_secrets: Sequence[PlatformSecretDefinition] = (),
    ) -> None:
        self._config = config
        self._working_dir = working_dir or DEFAULT_SANDBOX_ROOT
        self._connection = DaytonaV2Connection(config.api_key)

    @property
    def _api(self) -> Any:
        return self._connection.api

    # -- SandboxProvider interface --

    async def reconcile_platform_secrets(
        self, secrets: Sequence[ResolvedPlatformSecret]
    ) -> list[ReconciledPlatformSecret]:
        return list(await DaytonaV2SecretReconciler(self._api).reconcile(secrets))

    async def create(
        self,
        *,
        env_vars: dict[str, str] | None = None,
        platform_secret_bindings: dict[str, str] | None = None,
        mcp_packages: list[str] | None = None,
        tier: str | None = None,
        auto_stop_minutes: int | None = None,
        copy_of: str | None = None,
        on_created: Callable[[str], Awaitable[None]] | None = None,
        **kwargs: Any,
    ) -> DaytonaV2Runtime:
        """Create a sandbox of the tier's size from our image, never a bare one.

        One image serves every size, since a create states its own, so what
        depends on the size (``_size_env``) is set per sandbox. An unknown
        (removed-from-config) tier runs at the default tier's size, so the
        computer stays recoverable.
        """
        source = await self.get(copy_of) if copy_of else None
        choice = resolve_tier(
            tier,
            default_tier=self._config.default_tier,
            resource_tiers=self._config.resource_tiers,
        )
        tier_name = choice.name if choice.preset else self._config.default_tier
        preset = choice.preset or self._config.resource_tiers[tier_name]
        # Named by us, so a create given up on can be found.
        name = f"langalpha-{uuid.uuid4().hex}"
        options = {
            "name": name,
            "env": {**_size_env(preset), **(env_vars or {})},
            "labels": {"created_by": "langalpha", "tier": tier_name},
            "secrets": attachments(platform_secret_bindings or {}) or None,
            "resources": self._resources(preset),
            # Without it nothing survives a stop or a pause.
            "persistent": True,
            "region": self._config.region or None,
            "lifecycle_policy": {
                "timeout_seconds": self._config.max_timeout,
                "on_timeout": self._rest_action,
                "wake_on_request": False,
                **idle_policy(
                    auto_stop_minutes,
                    default_s=self._config.auto_stop_interval,
                    action=self._rest_action,
                ),
            },
            "wait_seconds": self._config.create_timeout_seconds,
            "create_timeout_seconds": self._config.create_timeout_seconds,
        }

        # The create goes first: an image name is a hash of its recipe, so one
        # that exists is the one asked for. Only a refusal naming the image has
        # it checked, waited on or built.
        # A copy starts from the image its source did, so that only what was
        # done since has to travel; from any other, more does.
        wanted = str(self._image_name(mcp_packages or []))
        if source is not None and source.sandbox.image is not None:
            wanted = source.sandbox.image.id
        try:
            sandbox = await self._create_named(wanted, options)
        except DaytonaError as e:
            if e.code not in ("IMAGE_NOT_FOUND", "IMAGE_NOT_READY"):
                raise
            image = await self._ensure_image(mcp_packages or [])
            sandbox = await self._create_named(image, options)
        runtime = self._runtime(sandbox, auto_stop_minutes)
        runtime.note_reached()
        try:
            if on_created is not None:
                await on_created(runtime.id)
            if source is not None:
                await copy_disk(source, runtime)
            if platform_secret_bindings:
                await runtime.trust_egress_ca()
        except BaseException as e:
            await shielded(self._reclaim(runtime.id, f"create failed: {type(e).__name__}"))
            raise
        return runtime

    @property
    def _rest_action(self) -> str:
        """What stopping a sandbox does: keep its memory for a while, or not."""
        return "pause" if self._config.keep_memory_hours else "stop"

    def _resources(self, preset: ResourceTier) -> Any:
        """The tier as the most a sandbox may use, over the little held for it."""
        cores = preset.cpu / VCPU_PER_CORE
        memory_mib = preset.memory * 1024
        return v2.Resources(
            cpu=min(self._config.reserved_cores, cores),
            cpu_max=cores,
            memory_mib=min(self._config.reserved_memory_mib, memory_mib),
            memory_max_mib=memory_mib,
            disk_max_mib=preset.disk * 1024,
        )

    def _runtime(self, sandbox: Any, auto_stop_minutes: int | None = None) -> DaytonaV2Runtime:
        window = (auto_stop_minutes or 0) * 60 or self._config.auto_stop_interval
        return DaytonaV2Runtime(
            self._connection,
            sandbox,
            default_working_dir=self._working_dir,
            max_timeout_s=self._config.max_timeout,
            idle_window_s=window,
            rest_action=self._rest_action,
        )

    async def _create_named(self, image: str, options: dict[str, Any]) -> Any:
        """Create, taking back whatever a create that failed left behind: one
        that ran out of time here may still come up after it."""
        try:
            return await self._api.create(image, **options)
        except BaseException as e:
            # A refusal made nothing.
            refused = isinstance(e, DaytonaError) and 400 <= (e.status_code or 0) < 500
            if not refused or e.source == "SDK":
                await shielded(
                    self._reclaim(options["name"], f"create failed: {type(e).__name__}")
                )
            raise

    async def _reclaim(self, ref: str, reason: str) -> None:
        """Delete what a failed create made or named, or report it.

        A name nothing answers to is reported too: search learns of a sandbox
        shortly after its create, and the sweep drops the name once it stays
        absent.
        """
        try:
            async with asyncio.timeout(_RECLAIM_BUDGET_S):
                found = (
                    [await self._lookup(ref)]
                    if ref.startswith(_ID_PREFIX)
                    else await self._api.find_by_name(ref)
                )
                if found and all([await self._delete(sandbox) for sandbox in found]):
                    return
            reason = f"{reason}; {'delete refused' if found else 'not listed'} yet"
        except Exception as e:  # noqa: BLE001 - the caller's error is the one that counts
            reason = f"{reason}; {type(e).__name__} on cleanup"
        await report_abandoned("daytona_v2", ref, reason)

    async def remove_abandoned(self, ref: str) -> bool:
        if ref.startswith(_ID_PREFIX):
            # Left by a computer that moved away; a failed create reports a name.
            try:
                return await self._delete(await self._lookup(ref))
            except (NotFoundError, SandboxGoneError):
                return True
        found = await self._api.find_by_name(ref)
        return all([await self._delete(sandbox) for sandbox in found])

    async def _delete(self, sandbox: Any) -> bool:
        """False while Daytona refuses because the sandbox is mid-transition."""
        try:
            await self._api.delete(sandbox, timeout=_RECLAIM_BUDGET_S)
        except NotFoundError:
            return True
        except DaytonaError as e:
            if in_transition(e):
                return False
            raise
        return True

    async def get(self, sandbox_id: str) -> DaytonaV2Runtime:
        return self._runtime(await self._lookup(sandbox_id))

    async def _lookup(self, sandbox_id: str) -> Any:
        if not sandbox_id.startswith(_ID_PREFIX):
            # Another kind's, on a computer that moved here. Daytona reads a
            # region out of an id, and answers this one with an unknown region.
            raise SandboxGoneError(sandbox_id, "not a sandbox of this platform")
        # A plain read, which leaves a paused sandbox paused.
        sandbox = await self._api.get(sandbox_id)
        if sandbox.state in GONE_STATES:
            raise SandboxGoneError(sandbox_id, f"Daytona reports it {sandbox.state}")
        return sandbox

    async def allocation(self, sandbox_id: str) -> SandboxAllocation:
        sandbox = await self._lookup(sandbox_id)
        return SandboxAllocation(
            # An outright error holds nothing we would count.
            state=STATES.get(sandbox.state),
            cpu=sandbox.cpu_max * VCPU_PER_CORE if sandbox.cpu_max else None,
            memory_gb=sandbox.memory_max_mib / 1024 if sandbox.memory_max_mib else None,
            disk_gb=sandbox.disk_max_mib / 1024 if sandbox.disk_max_mib else None,
        )

    async def cost_hours(
        self, sandbox_id: str, since: datetime, until: datetime
    ) -> list[SandboxCostHour]:
        return cost_hours(await self._connection.bill(sandbox_id, since, until))

    async def close(self) -> None:
        await self._connection.close()

    def is_transient_error(self, exc: Exception) -> bool:
        return is_transient(exc)

    def is_transition_in_progress(self, exc: Exception) -> bool:
        return in_transition(exc)

    def classify_error(self, exc: Exception) -> SandboxFailureKind:
        return classify(exc)

    # -- The image --

    def _recipe(self, mcp_packages: Sequence[str]) -> Recipe:
        return image_recipe(
            working_dir=self._working_dir,
            mcp_packages=mcp_packages,
            cpu=SANDBOX_FALLBACK_CPU,
        )

    def image_name(self, mcp_packages: Sequence[str]) -> str:
        """The image ``create`` starts a sandbox from."""
        return str(self._image_name(mcp_packages))

    def _image_name(self, mcp_packages: Sequence[str]) -> ImageName:
        identity = image_identity(self._recipe(mcp_packages), None)
        identity["builder"] = {"daytona_v2": _IMAGE_REVISION}
        prefix = self._config.image_name or "langalpha"
        raw = f"{prefix}-{config_hash(identity)}".lower()
        return image_name(_IMAGE_NAME_INVALID.sub("-", raw))

    def image_definition(self, mcp_packages: Sequence[str]) -> Any:
        """The shared image recipe, as Daytona's builder takes it."""
        builder = v2.ImageBuilder.from_registry(BASE_IMAGE)
        for step in self._recipe(mcp_packages).steps:
            if isinstance(step, Run):
                builder = builder.run_commands(*step.commands)
            elif isinstance(step, Env):
                builder = builder.env(dict(step.values))
            elif isinstance(step, Copy):
                for name in step.files:
                    builder = builder.add_local_file(
                        str(Path(step.source) / name), f"{step.dest}/{name}"
                    )
            else:
                builder = builder.workdir(step.path)
        return builder

    async def image_status(self, name: str) -> str | None:
        """The image's build status; None when it was never built."""
        image = await self._image(name)
        return None if image is None else image.status

    async def _image(self, name: str) -> Any | None:
        try:
            return await self._api.images.get(name)
        except NotFoundError:
            return None

    async def _newest_ready_sibling(self, wanted: ImageName) -> str | None:
        """The newest ready image of ``wanted``'s family under another tag. A
        failed listing means no fallback, never a failed create."""
        listed: list[tuple[str, datetime]] = []
        try:
            async for image in self._api.images.iter(limit=100):
                if image.name and image.status == IMAGE_READY:
                    listed.append((image.name, image.created_at))
        except Exception as e:  # noqa: BLE001 - the exact name's own path decides
            logger.warning("Could not list Daytona images", error=str(e))
            return None
        return next(iter(wanted.siblings(listed)), None)

    async def build_image(
        self, mcp_packages: Sequence[str], *, on_status: Callable[[str], None] | None = None
    ) -> str:
        """Build the image and return its name once it is ready; takes minutes."""
        name = self.image_name(mcp_packages)
        previous = await self._image(name)
        if previous is not None and previous.status == "failed":
            # A name keeps its content, a failed build's included.
            await self._api.images.delete(previous.id)
        logger.info("Building Daytona image", image=name)
        region = self._config.image_region
        image = await self._api.images.build(
            self.image_definition(mcp_packages),
            name=name,
            builder_sandbox={"region": region} if region else None,
            cpu_arch="amd64",
        )
        async with asyncio.timeout(_IMAGE_BUILD_S):
            while image.status in IMAGE_IN_PROGRESS:
                if on_status is not None:
                    on_status(image.status)
                image = await self._api.images.get(image.id, wait=IMAGE_READY)
        if image.status != IMAGE_READY:
            raise RuntimeError(f"Daytona image {name} did not build: {image.error}")
        logger.info("Built Daytona image", image=name)
        return name

    async def _ensure_image(self, mcp_packages: Sequence[str]) -> str:
        """The image's name once a create can use it, building it if allowed.

        Short of the exact name, the newest ready image of its family serves
        (see ``ImageName``); only a new base builds here.
        """
        wanted = self._image_name(mcp_packages)
        name = str(wanted)
        # A lookup that fails propagates rather than start a build that may
        # already be running: the caller's retry repeats the create.
        image = await self._image(name)
        if image is not None and image.status == IMAGE_READY:
            return name
        sibling = await self._newest_ready_sibling(wanted)
        if sibling is not None:
            logger.info(
                "Using an image of the same base; its toolset converges at the first acquire",
                image=sibling,
                wanted=name,
            )
            return sibling
        if image is not None and image.status in IMAGE_IN_PROGRESS:
            image = await self._api.images.get(image.id, wait=IMAGE_READY, timeout=_IMAGE_WAIT_S)
            if image.status == IMAGE_READY:
                return name
            if image.status in IMAGE_IN_PROGRESS:
                raise SandboxTransientError(f"Daytona image {name} is still building")
        if not self._config.image_auto_create:
            raise RuntimeError(
                f"Daytona image {name} is not built; run `make daytona-v2-image` "
                "or set sandbox.daytona_v2.image_auto_create"
            )
        try:
            return await self.build_image(mcp_packages)
        except DaytonaError as e:
            # Another process can start the same build between the check and
            # this one. The caller's retry then waits on the one that won.
            if error_code(e) != "IMAGE_NAME_TAKEN":
                raise
            raise SandboxTransientError(
                f"Daytona image {name} is being built elsewhere"
            ) from None
