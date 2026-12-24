"""Provider-aware relay reachability: the OSS Docker default must work with
zero configuration, an explicit value must always be honored verbatim, and a
remote (Daytona) provider pointed at a local address must produce a warning —
never a silent sandbox-side connection failure."""

from __future__ import annotations

import pytest

from src.server.services.egress import reachability
from src.server.services.egress.reachability import (
    effective_relay_base_url,
    relay_reachability_warning,
)


@pytest.fixture
def env(monkeypatch):
    """Set the two inputs: the relay base (empty = unconfigured) and the
    server base it falls back to."""

    def _set(*, relay: str = "", server: str = "http://localhost:8000") -> None:
        monkeypatch.setattr("src.config.env.SERVER_SANDBOX_URL", relay)
        monkeypatch.setattr("src.config.env.SERVER_BASE_URL", server)

    return _set


class TestEffectiveBaseUrl:
    @pytest.mark.parametrize(
        "base,expected",
        [
            ("http://localhost:8000", "http://host.docker.internal:8000"),
            ("http://127.0.0.1:8060", "http://host.docker.internal:8060"),
            ("http://0.0.0.0:8000", "http://host.docker.internal:8000"),
            ("http://localhost", "http://host.docker.internal"),
        ],
    )
    def test_docker_rewrites_a_defaulted_loopback_to_the_host_gateway(
        self, env, base, expected
    ):
        env(server=base)
        assert effective_relay_base_url("docker") == expected

    def test_a_computer_on_this_machine_dials_loopback_as_it_is(self, env):
        env(server="http://127.0.0.1:8000")
        assert effective_relay_base_url("local") == "http://127.0.0.1:8000"
        assert relay_reachability_warning("local", "http://127.0.0.1:8000") is None

    def test_docker_leaves_a_defaulted_public_base_alone(self, env):
        env(server="https://app.example.com")
        assert effective_relay_base_url("docker") == "https://app.example.com"

    def test_an_explicit_value_is_honored_verbatim_even_when_loopback(self, env):
        env(relay="http://localhost:8000", server="https://app.example.com")
        assert effective_relay_base_url("docker") == "http://localhost:8000"

    def test_daytona_never_gets_the_docker_rewrite(self, env):
        env(server="http://localhost:8000")
        assert effective_relay_base_url("daytona") == "http://localhost:8000"


class TestReachabilityWarning:
    @pytest.mark.parametrize(
        "base",
        [
            "http://localhost:8000",
            "http://127.0.0.1:8060",
            "http://wt3.localhost",
            "http://host.docker.internal:8000",
            "http://10.0.0.5:8000",
            "http://192.168.1.20:8000",
            "http://172.17.0.1:8000",
        ],
    )
    def test_daytona_plus_a_local_address_warns(self, base):
        warning = relay_reachability_warning("daytona", base)
        assert warning is not None
        assert base in warning
        assert "SERVER_SANDBOX_URL" in warning

    @pytest.mark.parametrize(
        "base",
        [
            "https://api.example.com",
            "https://something.trycloudflare.com",
            "http://93.184.216.34:8000",
        ],
    )
    def test_daytona_plus_a_routable_address_is_silent(self, base):
        assert relay_reachability_warning("daytona", base) is None

    def test_e2b_plus_a_local_address_warns(self):
        warning = relay_reachability_warning("e2b", "http://localhost:8000")
        assert warning is not None
        assert "E2B" in warning

    def test_local_providers_never_warn(self):
        assert relay_reachability_warning("docker", "http://localhost:8000") is None


class TestRoutedEgressWarning:
    """A multi-user server that may give its users Docker sandboxes on a bridge
    network is told, once at start, what only the host's firewall closes."""

    @pytest.fixture(autouse=True)
    def _docker_offered(self, monkeypatch):
        monkeypatch.delenv("LANGALPHA_DOCKER_COMPUTERS", raising=False)

    @staticmethod
    def _warning(monkeypatch, *, many_users=True, **sandbox):
        from harness.config.core import SandboxConfig

        monkeypatch.setattr(reachability, "multi_user", lambda: many_users)
        return reachability.routed_egress_warning(SandboxConfig(**sandbox))

    @pytest.mark.parametrize("mode", ["bridge", "default", "my-net"])
    def test_a_multi_user_server_on_a_bridge_is_told(self, monkeypatch, mode):
        warning = self._warning(
            monkeypatch, provider="docker", docker={"network_mode": mode}
        )
        assert warning is not None
        assert "169.254.169.254" in warning
        assert reachability.FIREWALL_DOC in warning

    @pytest.mark.parametrize(
        ("many_users", "sandbox"),
        [
            (False, {"provider": "docker"}),
            (True, {"provider": "docker", "docker": {"network_mode": "none"}}),
            (True, {"provider": "docker", "docker": {"network_mode": "host"}}),
            (True, {"provider": "daytona"}),
        ],
        ids=["single user", "no network", "host network", "docker not offered"],
    )
    def test_otherwise_it_is_not(self, monkeypatch, many_users, sandbox):
        assert self._warning(monkeypatch, many_users=many_users, **sandbox) is None
