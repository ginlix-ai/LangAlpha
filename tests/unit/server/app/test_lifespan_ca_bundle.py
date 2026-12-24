"""Start-up says when outbound TLS verifies against a bundle other than certifi's."""

import logging

import certifi

from src.server.app.lifespan import _note_ca_bundle


def _lines(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.getMessage().startswith("[guard:tls.ca_bundle]")]


def test_a_bundle_the_deployment_names_is_logged(monkeypatch, caplog):
    caplog.set_level(logging.WARNING)
    monkeypatch.setenv("SSL_CERT_FILE", "/etc/ssl/private-ca.pem")
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", certifi.where())
    _note_ca_bundle()
    (line,) = _lines(caplog)
    assert "SSL_CERT_FILE=/etc/ssl/private-ca.pem" in line


def test_certifi_s_own_bundle_is_quiet(monkeypatch, caplog):
    caplog.set_level(logging.WARNING)
    monkeypatch.setenv("SSL_CERT_FILE", certifi.where())
    monkeypatch.delenv("REQUESTS_CA_BUNDLE", raising=False)
    _note_ca_bundle()
    assert _lines(caplog) == []
