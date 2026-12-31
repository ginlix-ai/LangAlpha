"""Secrets on Daytona's second platform, for platform credentials.

A sandbox's env holds a placeholder, which Daytona's proxy swaps for the
Secret's current value on HTTPS requests to its allowed hosts, wherever the
request carries it. Each sandbox gets a random placeholder of its own per
attachment, so what a sandbox holds is certified by its shape, not by one value
the whole fleet shares (``SandboxRuntime.platform_secret_pattern``).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from daytona.v2.errors import DaytonaError

from harness.core.sandbox.platform_secrets import (
    PlatformSecretReconciler,
    ReconciledPlatformSecret,
    ResolvedPlatformSecret,
    placeholder_marker,
)
from harness.core.sandbox.providers._daytona_v2_client import is_transient

# What a sandbox's env holds in place of a Secret, in full.
PLACEHOLDER_PATTERN = "dtns_[A-Za-z0-9]{16,64}"


def attachments(bindings: Mapping[str, str]) -> list[dict[str, str]]:
    """Env-var to Secret-name bindings, as Daytona takes them."""
    return [{"name": name, "env": env_var} for env_var, name in sorted(bindings.items())]


class DaytonaV2SecretReconciler(PlatformSecretReconciler):
    """Creates or updates one project Secret per catalog entry."""

    label = "Daytona"
    key_error_statuses = frozenset({401, 403})
    key_error_message = "DAYTONA_V2_API_KEY cannot manage Secrets (status={status})"

    def __init__(self, api: Any) -> None:
        self._secrets = api.secrets

    async def _reconcile_one(
        self, secret: ResolvedPlatformSecret
    ) -> ReconciledPlatformSecret:
        # The value is write-only, so every boot writes it; sandboxes read the
        # current one per request, under the placeholder they already hold.
        stored = await self._secrets.set(
            secret.name,
            secret.value,
            allowed_domains=list(secret.definition.hosts),
            description=secret.definition.description,
        )
        return ReconciledPlatformSecret(
            definition=secret.definition,
            name=stored.name,
            # A Secret has no id apart from its name.
            provider_secret_id=stored.name,
            placeholder=placeholder_marker(secret.definition.sandbox_env_var),
        )

    def _status(self, exc: Exception) -> int | None:
        return exc.status_code if isinstance(exc, DaytonaError) else None

    def _retryable(self, exc: Exception, status: int | None) -> bool:
        # Daytona refuses all but one of several first writes at once, as when a
        # server's workers boot together; the Secret exists by the next attempt.
        return status == 409 or is_transient(exc)
