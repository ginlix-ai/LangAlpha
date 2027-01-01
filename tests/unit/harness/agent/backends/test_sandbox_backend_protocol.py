"""`SandboxBackend` stays a deepagents `SandboxBackendProtocol`."""

from __future__ import annotations

from deepagents.backends.protocol import SandboxBackendProtocol

from harness.agent.backends.sandbox import SandboxBackend


def test_sandbox_backend_inherits_protocol():
    """Structural: SandboxBackend must be a SandboxBackendProtocol subclass."""
    assert issubclass(SandboxBackend, SandboxBackendProtocol)
