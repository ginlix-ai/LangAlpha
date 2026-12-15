"""What the institutional pack adds to an agent: its connector bundles.

Each bundle's server description and instruction are its prompt surface. The
Marquee bundle also ships the ``goldman-marquee`` skill, which reaches the
computer with the bundle and which that server's instruction points to, as
``x_api``'s does to its own; a pack outside ``src`` places no skill in the
registry.
"""

from __future__ import annotations

from harness.agent.parts import AgentPart


def _bundles() -> tuple[str, ...]:
    return ("goldman-sachs-marquee", "jpmorgan-dataquery", "bloomberg")


AGENT = AgentPart(name="institutional", bundles=_bundles)
