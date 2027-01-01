"""The sandbox package: the Sandbox class and the names re-exported beside it."""

from harness.core.sandbox._shared import (
    SkillDelivery,
    SyncResult,
    _hash_dict,
    _resolve_local_path,
    _sha256_file,
)
from harness.core.sandbox.livefs_mount import TranscriptSearch
from harness.core.sandbox.retry import RetryPolicy
from harness.core.sandbox.runtime import SandboxGoneError, SandboxTransientError
from harness.core.sandbox.sandbox import Sandbox
from harness.core.sandbox.unreachable import unanswered_code

# Backward-compat alias: _DaytonaRetryPolicy was renamed to RetryPolicy
_DaytonaRetryPolicy = RetryPolicy

__all__ = [
    "Sandbox",
    "SkillDelivery",
    "SyncResult",
    "SandboxGoneError",
    "SandboxTransientError",
    "TranscriptSearch",
    "_DaytonaRetryPolicy",
    "_hash_dict",
    "_resolve_local_path",
    "_sha256_file",
    "unanswered_code",
]
