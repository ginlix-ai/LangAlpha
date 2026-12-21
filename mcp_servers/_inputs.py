"""Input schemas shared by the market data servers."""

from typing import Annotated

from mcp.types import ToolAnnotations
from pydantic import Field

from mcp_servers._envelope import STOCK_INTERVALS

# The wire alias works with both the 1.x and 2.x MCP SDKs.
READ_ONLY = ToolAnnotations.model_validate({"readOnlyHint": True})

Ticker = Annotated[str, Field(examples=["AAPL"])]
Tickers = Annotated[list[str], Field(examples=[["AAPL", "MSFT"]])]

# Advertise canonical values while letting resolve_interval handle legacy spellings.
StockInterval = Annotated[str, Field(json_schema_extra={"enum": list(STOCK_INTERVALS)})]
