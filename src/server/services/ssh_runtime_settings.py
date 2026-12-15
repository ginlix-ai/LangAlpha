"""Runtime choices for the next start of a stopped SSH computer."""

from src.server.database.computer import update_ssh_runtime
from src.server.models.computer_ssh import ComputerRuntimeChoice
from src.server.services.ssh_computer_info import ssh_info


class RuntimeSettingsConflict(RuntimeError):
    """The computer cannot accept a runtime change in its current state."""


async def save_runtime_choice(
    computer: dict, *, user_id: str, choice: ComputerRuntimeChoice
) -> dict:
    info = ssh_info(computer)
    if not info or not info.runtime_profile:
        raise RuntimeSettingsConflict("Runtime choices are unavailable.")
    if computer["status"] != "stopped":
        raise RuntimeSettingsConflict("Stop the computer before changing its runtime.")
    updated = await update_ssh_runtime(
        str(computer["computer_id"]),
        user_id=user_id,
        expected=computer["provider_config"],
        choice=choice.model_dump(include={"runtime_profile", "reuse_dependencies"}),
    )
    if updated is None:
        raise RuntimeSettingsConflict("Computer changed. Refresh and try again.")
    return updated
