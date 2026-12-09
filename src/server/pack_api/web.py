"""The web search and fetch tools, for a pack's own graphs."""

from src.tools.web.fetch import web_fetch_tool as web_fetch_tool
from src.tools.web.search import get_web_search_tool as get_web_search_tool

__all__ = ["get_web_search_tool", "web_fetch_tool"]
