"""Add a feature to the catalog for one test, the way a pack's agent part
places its flags.

The root ``conftest.py`` registers this module as a plugin, so every test
can ask for ``sample_feature`` by name."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from ptc_agent.agent import parts
from ptc_agent.agent.parts import AgentPart
from src.config.features import (
    FeatureCategory,
    FeatureGate,
    FeatureGuide,
    FeatureSpec,
    PlacedFeature,
    feature_catalog,
)

#: A feature of the test's own, on and opt-in as a pack's would be, so a test
#: of the gates or the endpoint holds whichever packs the session runs.
SAMPLE = "sample"


def add_feature(installing: Callable[..., None], spec: FeatureSpec) -> None:
    """Install, beside the parts already installed, a probe part placing
    ``spec`` after the catalog's last feature. ``installing`` is the fixture
    of ``tests.unit.packs.deployment``, which puts the parts back when the
    test ends."""
    last = list(feature_catalog())[-1]
    probe = AgentPart(name="probe", features=lambda: (PlacedFeature(spec, last),))
    installing((*parts.installed(), probe), absent=parts.absent())


@pytest.fixture
def sample_feature(installing: Callable[..., None]) -> None:
    """Places ``SAMPLE`` for one test."""
    add_feature(
        installing,
        FeatureSpec(
            key=SAMPLE,
            label="Sample",
            description="A feature to list.",
            enabled=True,
            gate=FeatureGate.OPT_IN,
            category=FeatureCategory.CHAT,
            guide=FeatureGuide(on_if="on.", off_if="off.", cost="None"),
        ),
    )
