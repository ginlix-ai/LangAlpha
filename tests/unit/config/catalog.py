"""Put a feature in the catalog for one test."""

from __future__ import annotations

from types import MappingProxyType

import pytest

import src.config.features as features
from src.config.features import FeatureSpec


def put_feature(monkeypatch: pytest.MonkeyPatch, spec: FeatureSpec) -> None:
    """Add ``spec`` after the catalog's features, or replace the one with its
    key where it stands, until the test ends."""
    built = features._built()
    running = MappingProxyType({**built.running, spec.key: spec})
    monkeypatch.setattr(features, "_built", lambda: built._replace(running=running))
