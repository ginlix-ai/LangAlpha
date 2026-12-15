"""What the institutional pack adds: its agent part, which ships two bundles."""

from __future__ import annotations

from src.packs import Pack
from src.packs.institutional.agent import AGENT

PACK = Pack(name="institutional", agent=AGENT)
