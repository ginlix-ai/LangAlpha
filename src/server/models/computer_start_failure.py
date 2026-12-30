"""Why a computer's last start failed, as its row keeps it and the API tells it."""

from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, Field

StartFailureRemedy = Literal["reinstall", "reconnect", "retry"]


class StartFailure(BaseModel):
    """Why the computer's last start failed, kept until one succeeds."""

    code: str = Field(
        description=(
            "folder_marked (another computer's mark is on the root), an SSH "
            "connect code (root_dir, not_connected, paired_elsewhere, auth_failed, "
            "host_key_mismatch, unreachable, refused, timeout, gateway_unreachable, "
            "unsupported, private_address, host_key_invalid, install_failed: Python "
            "could not be installed on it), use_refused (its "
            "owner may not use it now: a suspended account, or own machines the "
            "policy forbids), or start_failed for anything else"
        )
    )
    message: str = Field(description="A sentence the client may show as is")
    owner: Optional[str] = Field(
        None,
        description="With folder_marked: the computer the folder's mark names",
    )
    owner_unfinished: Optional[bool] = Field(
        None,
        description=(
            "With folder_marked: whether that computer's setup never finished, so "
            "nothing has run there, though it may be under way. Null when not known"
        ),
    )
    remedy: StartFailureRemedy = Field(
        description=(
            "What fixes it: reinstall (take the folder back or pick another), "
            "reconnect (pair the machine again), or retry (start again)"
        )
    )
    at: datetime = Field(description="When the start failed")
