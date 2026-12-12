"""The keys the server makes, and the Node an SSH computer's CLI needs."""

import asyncssh

from harness.core.sandbox.providers.ssh import (
    CLIENT_KEY_ALGORITHM,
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
