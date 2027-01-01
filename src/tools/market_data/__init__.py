"""
Data Agent Tools - Market data retrieval and analysis tools.

Provides comprehensive market data tools supporting US stocks, A-shares (Chinese),
and HK stocks. Tools are organized with clear separation between LangChain interface
(@tool decorators) and business logic implementations.

Available tools:
- get_daily_prices: Historical daily OHLCV price data
- get_company_overview: Comprehensive investment intelligence overview (includes real-time quote)
- get_quote: Real-time quotes only — cheap and fast
- get_market_overview: Single-day market snapshot — index closes + US sector performance
- screen_stocks: Stock screener with filters for market cap, price, sector, etc.
"""
