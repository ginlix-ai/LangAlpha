"""Optional installation capabilities of a sandbox runtime."""

from abc import ABC, abstractmethod
from pathlib import Path
from typing_extensions import TypedDict


class RuntimeHealth(TypedDict):
    python: bool
    packages: bool
    tools: bool
    files: bool
    browser: bool


class BrowserArtifactProvider(ABC):
    """A machine that can stage browser downloads through its release channel."""

    @abstractmethod
    async def prepare_browser(self, requirements: dict[str, str]) -> None:
        """Stage the requested pins available in this deployment."""


class AssetRepair(ABC):
    """A runtime whose reinstall must also replace the managed files."""

    @abstractmethod
    async def asset_state(self, receipt: str, limit: int) -> tuple[bytes, str]:
        """A bounded package receipt and any outstanding repair token in one read."""

    @abstractmethod
    async def finish_asset_repair(
        self, request: str, config_dir: Path | None = None
    ) -> None:
        """Acknowledge the specific repair verified by this sync."""
