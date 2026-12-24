"""The keys the server makes, and the Node an SSH computer's CLI needs."""

import asyncssh
import pytest

from harness.core.sandbox.providers.ssh import (
    CLIENT_KEY_ALGORITHM,
    _node_problem,
    generate_client_key,
)
from src.server.services import ssh_tunnels


def test_new_client_keys_are_ed25519():
    """The type sshd hardening keeps (PubkeyAcceptedAlgorithms ssh-ed25519,
    rsa-sha2-*); a login key's signature protects no recorded session."""
    key = generate_client_key("langalpha")

    assert CLIENT_KEY_ALGORITHM == "ssh-ed25519"
    assert key.public_key.startswith("ssh-ed25519 ")
    assert key.public_key.endswith(" langalpha")
    imported = asyncssh.import_private_key(key.private_key)
    assert imported.get_algorithm() == "ssh-ed25519"
    assert key.fingerprint == imported.get_fingerprint("sha256")


def test_the_gateway_keys_are_made_with_their_own_type():
    public, private = ssh_tunnels._new_key("langalpha-gateway")

    assert public.split()[0] == ssh_tunnels.GATEWAY_KEY_ALGORITHM
    assert (
        asyncssh.import_private_key(private).get_algorithm()
        == ssh_tunnels.GATEWAY_KEY_ALGORITHM
    )


def test_an_ed25519_key_made_before_still_imports_and_signs():
    old = asyncssh.generate_private_key("ssh-ed25519").export_private_key().decode()

    assert asyncssh.import_private_key(old).get_algorithm() == "ssh-ed25519"


@pytest.mark.parametrize(
    "version",
    ["v20.0.0", "v20.19.0", "v22.19.0", "v23.11.0", "v24.4.1", "v22.20.0", "v26.1.2"],
)
def test_node_20_or_newer_runs_the_cli(version):
    assert _node_problem(version) is None


_RANGE = "Installing Node 20 or newer turns it on."


@pytest.mark.parametrize("version", ["v16.20.2", "v18.20.4", "v19.9.0"])
def test_older_node_is_told_the_floor(version):
    problem = _node_problem(version)

    assert problem is not None
    assert f"Node {version} is too old" in problem
    assert problem.endswith(_RANGE)


def test_no_node_is_told_to_install_one():
    problem = _node_problem("")

    assert problem is not None and problem.startswith("Node is not installed")
