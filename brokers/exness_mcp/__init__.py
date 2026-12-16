"""An MCP server that trades an Exness account through the Exness Trader API.

Exness's own MCP server reads accounts but places no orders, so this one stands
in as the vendor's: an OAuth authorization server and MCP endpoint at a public
https address, which LangAlpha connects to as the ``exness`` brokerage. See
README.md.
"""
