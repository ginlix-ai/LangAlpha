"""Add a feature to the catalog for one test, the way a pack's agent part
places its flags."""

from __future__ import annotations

from collections.abc import Callable

from ptc_agent.agent import parts
from ptc_agent.agent.parts import AgentPart
from src.config.features import FeatureSpec, PlacedFeature, feature_catalog


def add_feature(installing: Callable[..., None], spec: FeatureSpec) -> None:
    """Install, beside the parts already installed, a probe part placing
    ``spec`` after the catalog's last feature. ``installing`` is the fixture
    of ``tests.unit.packs.deployment``, which puts the parts back when the
    test ends."""
    last = list(feature_catalog())[-1]
    probe = AgentPart(name="probe", features=lambda: (PlacedFeature(spec, last),))
    installing((*parts.installed(), probe), absent=parts.absent())
