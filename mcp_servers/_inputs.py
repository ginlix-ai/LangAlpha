"""Input examples shared by the market data servers."""

from typing import Annotated

from mcp.types import ToolAnnotations
from pydantic import Field

# The wire alias works with both the 1.x and 2.x MCP SDKs.
READ_ONLY = ToolAnnotations.model_validate({"readOnlyHint": True})

Ticker = Annotated[str, Field(examples=["AAPL"])]
Tickers = Annotated[list[str], Field(examples=[["AAPL", "MSFT"]])]
