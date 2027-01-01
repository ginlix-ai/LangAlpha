"""Agent middleware components.

This module provides middleware for LangChain/LangGraph agents:

- background/: Background subagent orchestration
- tool/: Tool argument parsing, error handling, result normalization
- file_operations/: File operation SSE event emission and vision middleware
- compaction/: SSE-enabled context window compaction
"""

# Background subagent middleware
from .background_subagent import (
    BackgroundSubagentMiddleware,
    BackgroundSubagentOrchestrator,
)

# Ask user middleware
from .ask_user import AskUserMiddleware

# Runtime credit gate (model-boundary spend enforcement). Only the middleware
# is re-exported: the lease, the lane state and the ContextVar are the gate's
# own wiring and their callers import them from the module directly.
from .credit_gate import CreditGateMiddleware
from .repeat_guard import RepeatCallGuardMiddleware

# Tool middleware (argument parsing, error handling, result normalization, leak detection, code validation, empty call retry)
from .tool import (
    AssetGateMiddleware,
    CodeValidationMiddleware,
    ComputerArgumentGuardMiddleware,
    ComputerUnreachableStopMiddleware,
    EmptyToolCallRetryMiddleware,
    LeakDetectionMiddleware,
    ProtectedPathMiddleware,
    ToolArgumentParsingMiddleware,
    ToolErrorHandlingMiddleware,
    ToolResultNormalizationMiddleware,
    UnfinishedCallMiddleware,
)

# File operations middleware (includes the multimodal write/read halves)
from .file_operations import (
    FileOperationMiddleware,
    MultimodalMiddleware,
    MultimodalStripMiddleware,
)

# Provenance middleware (data-access tracing → provenance SSE events)
from .provenance import (
    ProvenanceMiddleware,
)

# Compaction middleware
from .compaction import (
    CompactionMiddleware,
)

# Skills middleware (registry + dynamic loader)
from .skills import (
    SkillsMiddleware,
)

# Large result eviction middleware
from .large_result_eviction import (
    LargeResultEvictionMiddleware,
)

# Steering middleware
from .steering import (
    SteeringMiddleware,
)

# Cross-provider reasoning sanitizer (origin + shape gates, origin stamping)
from .reasoning_compat import (
    ReasoningCompatibilityMiddleware,
)

# Stream heartbeat (wakes the stream's delta lanes while a model call runs)
from .stream_heartbeat import (
    StreamHeartbeatMiddleware,
)

# Subagent steering middleware
from .background_subagent.steering import (
    SubagentSteeringMiddleware,
)

# Subagent middleware
from .background_subagent.subagent import (
    SubAgentMiddleware,
)

__all__ = [
    "AssetGateMiddleware",
    # Background subagent
    "BackgroundSubagentMiddleware",
    "BackgroundSubagentOrchestrator",
    # Ask user
    "AskUserMiddleware",
    "CreditGateMiddleware",
    "RepeatCallGuardMiddleware",
    # Multimodal middleware (for read_file image/PDF support)
    "MultimodalMiddleware",
    "MultimodalStripMiddleware",
    # Tool middleware
    "CodeValidationMiddleware",
    "ComputerArgumentGuardMiddleware",
    "ComputerUnreachableStopMiddleware",
    "EmptyToolCallRetryMiddleware",
    "LeakDetectionMiddleware",
    "ProtectedPathMiddleware",
    "ToolArgumentParsingMiddleware",
    "ToolErrorHandlingMiddleware",
    "ToolResultNormalizationMiddleware",
    "UnfinishedCallMiddleware",
    # File operations
    "FileOperationMiddleware",
    # Provenance
    "ProvenanceMiddleware",
    # Compaction
    "CompactionMiddleware",
    # Skills
    "SkillsMiddleware",
    # Large result eviction
    "LargeResultEvictionMiddleware",
    # Steering
    "SteeringMiddleware",
    # Subagent steering
    "SubagentSteeringMiddleware",
    # Cross-provider reasoning sanitizer
    "ReasoningCompatibilityMiddleware",
    # Stream heartbeat
    "StreamHeartbeatMiddleware",
    # Subagent middleware
    "SubAgentMiddleware",
]
