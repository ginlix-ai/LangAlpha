"""Why a workspace's routine backups are failing, as stored and as answered.

Shared by the database layer that records it and the models that answer it,
so it sits beneath both.
"""

from typing import Literal

BackupFailure = Literal["result_too_large", "unreachable", "failed"]
