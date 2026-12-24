"""How a pack's name is written, and each name it puts under its own: a
refusal's code and a feed event's type, read ``<pack>.<name>``."""

from __future__ import annotations

import re

#: A lower-case identifier, so the one dot in ``<pack>.<name>`` is the
#: namespace's.
NAME_PART = re.compile(r"[a-z][a-z0-9_]*")
