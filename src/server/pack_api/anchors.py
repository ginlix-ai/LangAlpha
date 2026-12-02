"""Wording a comment's anchor of a kind the pack owns.

The server calls a pack's renderers for a pack that does not run too, so this
imports the anchor vocabulary and nothing else.
"""

from src.server.services.artifacts.anchors import AnchorRenderer as AnchorRenderer
from src.server.services.artifacts.anchors import FilePlace as FilePlace
from src.server.services.artifacts.anchors import Parts as Parts
from src.server.services.artifacts.anchors import attr as attr
from src.server.services.artifacts.anchors import data as data
from src.server.services.artifacts.anchors import picture_line as picture_line

__all__ = ["AnchorRenderer", "FilePlace", "Parts", "attr", "data", "picture_line"]
