"""Tests for yf_fundamentals_mcp_server — standard envelope + machine codes.

yfinance is mocked — no live network. Neutral placeholder symbols only.
"""

from unittest.mock import Mock, patch

import pandas as pd
import pytest

from plugins.yfinance.yf_fundamentals_mcp_server import (
    compare_financials,
    compare_valuations,
    get_balance_sheet,
    get_cash_flow,
    get_company_info,
    get_earnings_data,
    get_earnings_dates,
    get_income_statement,
    get_multiple_stocks_earnings,
)

from .conftest import assert_error, assert_ok_envelope


# ============================================================================
# Fixtures
# ============================================================================


@pytest.fixture
def mock_financial_df():
    """Financial statement DataFrame: metrics as rows, dates as columns."""
    dates = pd.DatetimeIndex(["2024-03-31", "2023-12-31"])
    return pd.DataFrame(
        {
            dates[0]: [1000000, 500000, 300000],
            dates[1]: [900000, 450000, 270000],
        },
        index=["Total Revenue", "Gross Profit", "Net Income"],
    )


@pytest.fixture
def mock_info():
    return {
        "shortName": "Placeholder Inc.",
        "currency": "USD",
        "sector": "Technology",
        "industry": "Consumer Electronics",
        "marketCap": 3000000000000,
        "trailingPE": 30.5,
        "forwardPE": 28.0,
        "priceToBook": 45.0,
        "currentPrice": 195.0,
        "beta": 1.2,
        "fiftyTwoWeekHigh": 200.0,
        "fiftyTwoWeekLow": 150.0,
        "dividendYield": 0.005,
        "emptyField": None,
    }


@pytest.fixture
def mock_earnings_dates_df():
    dates = pd.DatetimeIndex(["2024-04-25", "2024-01-25"])
    return pd.DataFrame(
        {
            "EPS Estimate": [1.50, 1.45],
            "Reported EPS": [1.55, 1.48],
            "Surprise(%)": [3.33, 2.07],
        },
        index=dates,
    )


@pytest.fixture
def mock_earnings_history_df():
    dates = pd.DatetimeIndex(["2024-03-31", "2023-12-31", "2023-09-30"])
    return pd.DataFrame(
        {
            "epsEstimate": [1.50, 1.45, 1.40],
            "epsActual": [1.55, 1.48, 1.42],
            "epsDifference": [0.05, 0.03, 0.02],
            "surprisePercent": [3.33, 2.07, 1.43],
        },
        index=dates,
    )


# ============================================================================
# Income Statement
# ============================================================================


class TestGetIncomeStatement:
    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_success_quarterly(self, mock_ticker_cls, mock_financial_df):
        mock_stock = Mock()
        mock_stock.quarterly_income_stmt = mock_financial_df
        mock_ticker_cls.return_value = mock_stock

        result = get_income_statement("AAPL", period="quarter")
        assert_ok_envelope(result, source="yfinance", symbol="AAPL", count=2)  # periods
        assert result["quarterly"] is True
        assert "revenue" in result["data"][-1]

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_success_annual(self, mock_ticker_cls, mock_financial_df):
        mock_stock = Mock()
        mock_stock.income_stmt = mock_financial_df
        mock_ticker_cls.return_value = mock_stock

        result = get_income_statement("AAPL", period="annual")
        assert result["quarterly"] is False
        assert "revenue" in result["data"][-1]

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_empty_is_not_found(self, mock_ticker_cls):
        mock_stock = Mock()
        mock_stock.quarterly_income_stmt = pd.DataFrame()
        mock_ticker_cls.return_value = mock_stock

        result = get_income_statement("AAPL")
        assert_error(result, "not_found", symbol="AAPL")

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_exception_is_sanitized(self, mock_ticker_cls):
        mock_ticker_cls.side_effect = Exception("API error")
        result = get_income_statement("AAPL")
        assert_error(result, "upstream_error", detail_excludes=("API error",))


# ============================================================================
# Balance Sheet
# ============================================================================


class TestGetBalanceSheet:
    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_success(self, mock_ticker_cls, mock_financial_df):
        mock_stock = Mock()
        mock_stock.quarterly_balance_sheet = mock_financial_df
        mock_ticker_cls.return_value = mock_stock

        result = get_balance_sheet("AAPL")
        assert_ok_envelope(result, symbol="AAPL")
        assert "revenue" in result["data"][-1]

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_empty(self, mock_ticker_cls):
        mock_stock = Mock()
        mock_stock.quarterly_balance_sheet = pd.DataFrame()
        mock_ticker_cls.return_value = mock_stock

        result = get_balance_sheet("AAPL")
        assert_error(result, "not_found")

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_exception(self, mock_ticker_cls):
        mock_ticker_cls.side_effect = Exception("Network error")
        result = get_balance_sheet("AAPL")
        assert_error(result, "upstream_error")


# ============================================================================
# Cash Flow
# ============================================================================


class TestGetCashFlow:
    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_success(self, mock_ticker_cls, mock_financial_df):
        mock_stock = Mock()
        mock_stock.quarterly_cashflow = mock_financial_df
        mock_ticker_cls.return_value = mock_stock

        result = get_cash_flow("MSFT")
        assert_ok_envelope(result, symbol="MSFT")

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_empty(self, mock_ticker_cls):
        mock_stock = Mock()
        mock_stock.quarterly_cashflow = pd.DataFrame()
        mock_ticker_cls.return_value = mock_stock

        result = get_cash_flow("MSFT")
        assert_error(result, "not_found")


# ============================================================================
# Company Info
# ============================================================================


class TestGetCompanyInfo:
    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_success(self, mock_ticker_cls, mock_info):
        mock_stock = Mock()
        mock_stock.info = mock_info
        mock_ticker_cls.return_value = mock_stock

        result = get_company_info("AAPL")
        assert_ok_envelope(result, symbol="AAPL", currency="USD", count=1)
        assert result["data"]["short_name"] == "Placeholder Inc."
        # None values should be stripped
        assert "empty_field" not in result["data"]

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_empty_info(self, mock_ticker_cls):
        mock_stock = Mock()
        mock_stock.info = {}
        mock_ticker_cls.return_value = mock_stock

        result = get_company_info("AAPL")
        assert_error(result, "not_found")

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_currency_omitted_when_yahoo_declares_none(self, mock_ticker_cls):
        mock_stock = Mock()
        mock_stock.info = {"shortName": "Placeholder Inc."}  # no currency field
        mock_ticker_cls.return_value = mock_stock

        result = get_company_info("AAPL")
        # No declared currency and no ref-currency guess → key omitted.
        assert "currency" not in result

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_declared_minor_unit_prices_converted(self, mock_ticker_cls):
        mock_stock = Mock()
        mock_stock.info = {"shortName": "Placeholder Inc.", "currency": "GBp", "currentPrice": 125.6, "marketCap": 900}
        mock_ticker_cls.return_value = mock_stock

        result = get_company_info("TEST.L")
        assert_ok_envelope(result, currency="GBP")
        assert result["data"]["current_price"] == 1.256
        assert result["data"]["market_cap"] == 900

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_exception(self, mock_ticker_cls):
        mock_ticker_cls.side_effect = Exception("Timeout")
        result = get_company_info("AAPL")
        assert_error(result, "upstream_error")


# ============================================================================
# Earnings Dates
# ============================================================================


class TestGetEarningsDates:
    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_success(self, mock_ticker_cls, mock_earnings_dates_df):
        mock_stock = Mock()
        mock_stock.earnings_dates = mock_earnings_dates_df
        mock_ticker_cls.return_value = mock_stock

        result = get_earnings_dates("AAPL")
        assert_ok_envelope(result, symbol="AAPL", count=2)
        record = result["data"][0]
        assert "eps_estimated" in record
        assert "eps_actual" in record
        assert "surprise_fraction" in record

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_empty(self, mock_ticker_cls):
        mock_stock = Mock()
        mock_stock.earnings_dates = pd.DataFrame()
        mock_ticker_cls.return_value = mock_stock

        result = get_earnings_dates("AAPL")
        assert_error(result, "not_found")


# ============================================================================
# Earnings Data (uses earnings_history)
# ============================================================================


class TestGetEarningsData:
    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_success(self, mock_ticker_cls, mock_earnings_history_df):
        mock_stock = Mock()
        mock_stock.earnings_history = mock_earnings_history_df
        mock_ticker_cls.return_value = mock_stock

        result = get_earnings_data("AAPL")
        assert_ok_envelope(result, symbol="AAPL", count=3)
        record = result["data"][0]
        assert "eps_estimated" in record
        assert "eps_actual" in record
        assert "eps_difference" in record
        assert "surprise_fraction" in record

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_empty(self, mock_ticker_cls):
        mock_stock = Mock()
        mock_stock.earnings_history = pd.DataFrame()
        mock_ticker_cls.return_value = mock_stock

        result = get_earnings_data("AAPL")
        assert_error(result, "not_found")

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_none(self, mock_ticker_cls):
        mock_stock = Mock()
        mock_stock.earnings_history = None
        mock_ticker_cls.return_value = mock_stock

        result = get_earnings_data("AAPL")
        assert_error(result, "not_found")

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_exception(self, mock_ticker_cls):
        mock_ticker_cls.side_effect = Exception("API down")
        result = get_earnings_data("AAPL")
        assert_error(result, "upstream_error", detail_excludes=("API down",))


# ============================================================================
# Compare Financials
# ============================================================================


@pytest.mark.parametrize(
    ("read", "attribute"),
    [
        (get_income_statement, "income_stmt"),
        (get_balance_sheet, "balance_sheet"),
        (get_cash_flow, "cashflow"),
    ],
)
@patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
def test_statement_limit_counts_only_nonempty_periods(
    ticker, read, attribute, mock_financial_df
):
    mock_financial_df[pd.Timestamp("2024-06-30")] = None
    setattr(ticker.return_value, attribute, mock_financial_df)
    cut = read("AAPL", period="annual", limit=1)
    assert cut["truncated"] is True
    assert cut["available_periods"] == 2
    assert [row["date"] for row in cut["data"]] == ["2024-03-31"]

    full = read("AAPL", period="annual", limit=cut["available_periods"])
    assert full["count"] == 2 and full["data"][-1:] == cut["data"]
    assert "truncated" not in full and "available_periods" not in full


class TestCompareFinancials:
    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_only_cut_symbols_need_a_larger_limit(self, ticker, mock_financial_df):
        frames = {
            "AAPL": mock_financial_df,
            "MSFT": mock_financial_df.iloc[:, :1],
            "BAD": pd.DataFrame(),
        }
        ticker.side_effect = lambda symbol: Mock(quarterly_income_stmt=frames[symbol])
        cut = compare_financials(list(frames), limit=1)
        assert cut["count"] == 2 and cut["truncated"] is True
        assert cut["errors"][0]["symbol"] == "BAD"
        available = cut["available_periods_by_symbol"]
        assert available == {"AAPL": 2}

        full = compare_financials(list(available), limit=max(available.values()))
        assert full["count"] == 2
        assert full["data"]["AAPL"][-1:] == cut["data"]["AAPL"]
        assert "truncated" not in full and "available_periods_by_symbol" not in full

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_success(self, mock_ticker_cls, mock_financial_df):
        mock_stock = Mock()
        mock_stock.quarterly_income_stmt = mock_financial_df
        mock_ticker_cls.return_value = mock_stock

        result = compare_financials(["AAPL", "MSFT"])
        assert_ok_envelope(result, source="yfinance", count=4)  # 2 periods x 2 tickers
        assert result["statement_type"] == "income"
        assert "AAPL" in result["data"]
        assert "MSFT" in result["data"]
        assert result["successful_tickers"] == ["AAPL", "MSFT"]

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_partial_failure(self, mock_ticker_cls, mock_financial_df):
        def side_effect(ticker):
            mock_stock = Mock()
            if ticker == "AAPL":
                mock_stock.quarterly_income_stmt = mock_financial_df
            else:
                mock_stock.quarterly_income_stmt = pd.DataFrame()
            return mock_stock

        mock_ticker_cls.side_effect = side_effect

        result = compare_financials(["AAPL", "BAD"])
        assert "AAPL" in result["data"]
        assert "BAD" not in result["data"]
        assert result["errors"][0]["error"] == "not_found"
        assert result["errors"][0]["symbol"] == "BAD"
        assert "truncated" not in result and "available_periods_by_symbol" not in result

    def test_invalid_statement_type(self):
        result = compare_financials(["AAPL"], statement_type="invalid")
        assert_error(result, "invalid_argument")
        assert "supported" in result


# ============================================================================
# Compare Valuations
# ============================================================================


class TestCompareValuations:
    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_success(self, mock_ticker_cls, mock_info):
        mock_stock = Mock()
        mock_stock.info = mock_info
        mock_ticker_cls.return_value = mock_stock

        result = compare_valuations(["AAPL", "MSFT"])
        assert_ok_envelope(result, source="yfinance", count=2)
        assert "AAPL" in result["data"]
        assert "trailing_pe" in result["data"]["AAPL"]
        assert result["data"]["AAPL"]["current_price"] == 195.0

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_empty_info(self, mock_ticker_cls):
        mock_stock = Mock()
        mock_stock.info = {}
        mock_ticker_cls.return_value = mock_stock

        result = compare_valuations(["AAPL"])
        assert result["data"] == {}
        assert result["errors"][0]["error"] == "not_found"

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_exception(self, mock_ticker_cls):
        mock_ticker_cls.side_effect = Exception("Timeout")
        result = compare_valuations(["AAPL"])
        assert result["errors"][0]["error"] == "upstream_error"


# ============================================================================
# Multiple Stocks Earnings (uses earnings_history)
# ============================================================================


class TestGetMultipleStocksEarnings:
    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_success(self, mock_ticker_cls, mock_earnings_history_df):
        mock_stock = Mock()
        mock_stock.earnings_history = mock_earnings_history_df
        mock_ticker_cls.return_value = mock_stock

        result = get_multiple_stocks_earnings(["AAPL", "MSFT"])
        assert_ok_envelope(result, source="yfinance", count=6)  # 3 records x 2 tickers
        assert "AAPL" in result["data"]
        assert "MSFT" in result["data"]
        assert result["data"]["AAPL"]["count"] == 3
        record = result["data"]["AAPL"]["earnings"][0]
        assert "eps_estimated" in record
        assert "eps_actual" in record

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_partial_failure(self, mock_ticker_cls, mock_earnings_history_df):
        def side_effect(ticker):
            mock_stock = Mock()
            if ticker == "AAPL":
                mock_stock.earnings_history = mock_earnings_history_df
            else:
                mock_stock.earnings_history = pd.DataFrame()
            return mock_stock

        mock_ticker_cls.side_effect = side_effect

        result = get_multiple_stocks_earnings(["AAPL", "BAD"])
        assert "AAPL" in result["data"]
        assert "BAD" not in result["data"]
        assert result["errors"][0]["symbol"] == "BAD"

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_exception(self, mock_ticker_cls):
        mock_ticker_cls.side_effect = Exception("Network error")
        result = get_multiple_stocks_earnings(["AAPL"])
        assert result["data"] == {}
        assert result["errors"][0]["error"] == "upstream_error"


# ============================================================================
# Currencies
# ============================================================================


class TestStatementCurrency:
    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_statement_names_its_reporting_currency(
        self, mock_ticker_cls, mock_financial_df
    ):
        stock = Mock()
        stock.quarterly_income_stmt = mock_financial_df
        stock.info = {"currency": "HKD", "financialCurrency": "CNY"}
        mock_ticker_cls.return_value = stock

        result = get_income_statement("0700.HK")

        assert result["currency"] == "CNY"

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_missing_cells_are_null_not_a_string(self, mock_ticker_cls):
        stock = Mock()
        stock.quarterly_income_stmt = pd.DataFrame(
            {pd.Timestamp("2024-03-31"): [1.0, 2], pd.Timestamp("2023-12-31"): [None, 1]},
            index=["Total Revenue", "Net Income"],
        )
        stock.info = {}
        mock_ticker_cls.return_value = stock

        result = get_income_statement("AAPL")

        assert result["data"][0]["revenue"] is None
        assert "currency" not in result

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_compare_financials_maps_currencies_by_symbol(
        self, mock_ticker_cls, mock_financial_df
    ):
        stock = Mock()
        stock.quarterly_income_stmt = mock_financial_df
        stock.info = {"financialCurrency": "TWD"}
        mock_ticker_cls.return_value = stock

        result = compare_financials(["TSM"])

        assert result["currencies"] == {"TSM": "TWD"}


class TestValuationCurrencies:
    @staticmethod
    def _info(currency, financial_currency):
        return {
            "currency": currency,
            "financialCurrency": financial_currency,
            "trailingPE": 26.0,
            "priceToBook": 77.0,
            "priceToSalesTrailing12Months": 0.4,
            "enterpriseToEbitda": 3.7,
            "enterpriseToRevenue": 2.7,
            "enterpriseValue": 1.3e13,
            "marketCap": 2.1e12,
        }

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_multiples_across_currencies_are_null(self, mock_ticker_cls):
        mock_ticker_cls.return_value = Mock(info=self._info("USD", "TWD"))

        row = compare_valuations(["TSM"])["data"]["TSM"]

        assert (row["currency"], row["financial_currency"]) == ("USD", "TWD")
        for key in (
            "price_to_book",
            "price_to_sales_trailing12_months",
            "enterprise_to_ebitda",
            "enterprise_to_revenue",
            "enterprise_value",
        ):
            assert row[key] is None
        assert row["trailing_pe"] == 26.0
        assert row["market_cap"] == 2.1e12

    @patch("plugins.yfinance.yf_fundamentals_mcp_server.yf.Ticker")
    def test_same_currency_and_minor_units_keep_their_multiples(self, mock_ticker_cls):
        for currency, financial in (("USD", "USD"), ("GBp", "GBP"), ("ILA", "ILS")):
            mock_ticker_cls.return_value = Mock(info=self._info(currency, financial))
            row = compare_valuations(["X"])["data"]["X"]
            assert row["price_to_book"] == 77.0
