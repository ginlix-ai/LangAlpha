"""Yahoo field semantics shared by the four bundled Yahoo servers."""

from __future__ import annotations

import inspect
from functools import wraps

from data_client.market_units import normalize_records, snake_case
from mcp_servers._market import MarketDataServer, NormalizedMarketServer
from mcp_servers._yf_common import minor_unit

# serialize_records lowercases DataFrame labels before these provider-specific
# renames. These are wire keys, never substrings of symbols or article text.
_NAMES = {
    "pctheld": "pct_held",
    "pctchange": "pct_change",
    "marketcap": "market_cap",
    "epsestimate": "eps_estimated",
    "eps_estimate": "eps_estimated",
    "reported_eps": "eps_actual",
    "epsactual": "eps_actual",
    "epsdifference": "eps_difference",
    "numberofanalysts": "number_of_analysts",
    "yearagoeps": "year_ago_eps",
    "yearagorevenue": "year_ago_revenue",
    "stocktrend": "stock_trend",
    "indextrend": "index_trend",
    "strongbuy": "strong_buy",
    "strongsell": "strong_sell",
    "fromgrade": "from_grade",
    "tograde": "to_grade",
    "gradedate": "grade_date",
    "pricetargetaction": "price_target_action",
    "currentpricetarget": "current_price_target",
    "priorpricetarget": "prior_price_target",
    "shortname": "short_name",
    "longname": "long_name",
    "52_week_change": "year_change_fraction",
    "sand_p52_week_change": "sp500_year_change_fraction",
}
# Similar names have different input scales, even on the same quote.
_PERCENT = {
    "debt_to_equity": "debt_to_equity_ratio",
    "dividend_yield": "dividend_yield",
    "five_year_avg_dividend_yield": "five_year_avg_dividend_yield",
    "regular_market_change_percent": "change_fraction",
    "pre_market_change_percent": "pre_market_change_fraction",
    "post_market_change_percent": "post_market_change_fraction",
    "fullday_change_percent": "full_day_change_fraction",
    "fifty_two_week_change_percent": "fifty_two_week_change_fraction",
}
_FRACTIONS = {
    f"{base}_change_percent": f"{base}_change_fraction"
    for base in (
        "fifty_day_average",
        "two_hundred_day_average",
        "fifty_two_week_high",
        "fifty_two_week_low",
    )
}
_PRICES = frozenset(
    """
    open day_high day_low previous_close current_price regular_market_price regular_market_previous_close
    regular_market_open regular_market_day_high regular_market_day_low regular_market_change
    pre_market_price post_market_price pre_market_change post_market_change fullday_price fullday_change
    fifty_two_week_high fifty_two_week_low fifty_day_average two_hundred_day_average
    fifty_two_week_high_change fifty_two_week_low_change fifty_day_average_change two_hundred_day_average_change
    bid ask all_time_high all_time_low target_mean_price target_median_price target_high_price target_low_price
""".split()
)
_UNITS = {
    "fraction": """growth stock_trend index_trend pct_held pct_change payout_ratio
            trailing_annual_dividend_yield market_weight ytd_return growth_estimate
            held_percent_insiders held_percent_institutions short_percent_of_float shares_percent_shares_out
            profit_margins gross_margins operating_margins ebitda_margins revenue_growth earnings_growth
            earnings_quarterly_growth return_on_assets return_on_equity year_change_fraction sp500_year_change_fraction""",
    "multiple": """trailing_pe forward_pe peg_ratio trailing_peg_ratio price_to_book
            price_to_sales_trailing12_months enterprise_to_ebitda enterprise_to_revenue beta
            quick_ratio current_ratio ratio price_eps_current_year""",
    "currency": """market_cap enterprise_value total_revenue gross_profits total_cash total_debt
            operating_cashflow free_cashflow ebitda net_income_to_common year_ago_revenue""",
    "currency_per_share": """eps_actual eps_estimated eps_difference year_ago_eps trailing_eps
            forward_eps revenue_per_share book_value total_cash_per_share amount eps_trailing_twelve_months eps_forward eps_current_year""",
    "shares": """shares shares_outstanding float_shares shares_owned_directly shares_owned_indirectly
            shares_short shares_short_prior_month implied_shares_outstanding""",
    "count": """count number_of_analysts companies_count industries_count full_time_employees
            start total employee_count number_of_analyst_opinions strong_buy buy hold sell strong_sell""",
    "epoch_seconds": """regular_market_time post_market_time pre_market_time provider_publish_time
            ex_dividend_date dividend_date last_dividend_date earnings_timestamp earnings_timestamp_start
            earnings_timestamp_end earnings_call_timestamp_start earnings_call_timestamp_end
            last_fiscal_year_end next_fiscal_year_end most_recent_quarter last_split_date
            governance_epoch_date compensation_as_of_epoch_date shares_short_previous_month_date date_short_interest""",
    "provider": "current_price_target prior_price_target target_price last_price dividend_rate trailing_annual_dividend_rate last_dividend_value",
    "epoch_milliseconds": "first_trade_date_milliseconds",
    "decimal_places": "price_hint",
    "year": "year_born fiscal_year",
    "years": "age",
    "days": "short_ratio",
    "pixels": "width height original_width original_height",
    "milliseconds": "gmt_off_set_milliseconds",
    "seconds": "max_age",
    "minutes": "source_interval exchange_data_delayed_by",
}
_UNIT = {key: unit for unit, keys in _UNITS.items() for key in keys.split()}
_STATEMENTS = {
    "get_income_statement",
    "get_cash_flow",
    "get_balance_sheet",
    "compare_financials",
}
_BY_SYMBOL = {
    "compare_financials",
    "compare_valuations",
    "get_multiple_stocks_earnings",
    "get_multiple_stocks_dividends",
}


def _field(tool, key, parent, context, row):
    name = snake_case(key.replace(" ", "_").replace("-", "_").strip("$"))
    name = _NAMES.get(name, name)
    if tool in _STATEMENTS:
        if name in {"basic_eps", "diluted_eps"}:
            return (
                "eps" if name == "basic_eps" else "eps_diluted"
            ), "currency_per_share"
        if name in {
            "basic_average_shares",
            "diluted_average_shares",
            "ordinary_shares_number",
            "share_issued",
            "treasury_shares_number",
        }:
            return name, "shares"
        if name == "tax_rate_for_calcs":
            return name, "fraction"
        return (
            "revenue" if name == "total_revenue" else name
        ), None if name == "date" else "currency"
    if name == "surprise_pct":
        return "surprise_fraction", "percent"
    if name == "surprisepercent":
        return "surprise_fraction", "fraction"
    if name in _PERCENT:
        return _PERCENT[name], "percent"
    if name in _FRACTIONS:
        return _FRACTIONS[name], "fraction"
    if name in {"avg", "low", "high"} and tool in {
        "get_earnings_estimates",
        "get_revenue_estimates",
    }:
        return (
            name,
            "currency" if tool == "get_revenue_estimates" else "currency_per_share",
        )
    if name in {
        "score",
        "recommendation_mean",
        "bid_size",
        "ask_size",
    } or name.endswith("_risk"):
        return name, "provider"
    if parent == "company_officers" and name in {
        "total_pay",
        "exercised_value",
        "unexercised_value",
    }:
        return name, "currency"
    if name == "value":
        if tool == "get_major_holders":
            return name, "per_row"
        if tool in {
            "get_insider_transactions",
            "get_institutional_holders",
            "get_mutualfund_holders",
        }:
            return name, "currency"
    if tool == "get_analyst_price_targets":
        return name, "currency" if context.get("currency") else "provider"
    if name in _PRICES and parent != "status":
        if row.get("quoteType") == "INDEX":
            return name, "index"
        return name, "currency" if row.get("currency") else "provider"
    if name in {
        "volume",
        "regular_market_volume",
        "average_volume",
        "average_daily_volume3_month",
        "average_daily_volume10_day",
        "average_volume10days",
    }:
        return name, "shares" if row.get("quoteType") in {
            "EQUITY",
            "ETF",
        } else "provider"
    return name, _UNIT.get(name)


def major_prices(record: dict, fields=_PRICES) -> dict:
    """Only quoted prices use the minor scale. Market cap is already absolute."""
    if scale := minor_unit(record.get("currency")):
        record["currency"], divisor = scale
        for key, value in record.items():
            if snake_case(key) in fields and type(value) in (int, float):
                record[key] = value / divisor
    return record


def yahoo_output(tool: str, result: dict) -> dict:
    if "data" not in result or "units" in result:
        return result
    data = result["data"]
    keyed = {""} if tool in _BY_SYMBOL else set()
    if tool == "get_market_status":
        keyed.add("summary")
    if tool == "get_sector_info":
        keyed.add("top_etfs")
    if tool == "get_major_holders":
        for row in data:
            key = row.get("breakdown", "")
            row["unit"] = (
                "count"
                if key.endswith("Count")
                else "fraction"
                if key.endswith("PercentHeld")
                else "unknown"
            )
    return normalize_records(tool, result, _field, keyed=keyed)


class YahooServer(MarketDataServer):
    """Keep sync Yahoo handlers and generated clients on one public contract."""

    compact_note = NormalizedMarketServer.compact_note

    def tool(self, *args, **kwargs):
        register = super().tool(*args, **kwargs)

        def publish(fn):
            @wraps(fn)
            def normalized(*args, **kwargs):
                return yahoo_output(fn.__name__, fn(*args, **kwargs))

            normalized.__signature__ = inspect.signature(fn, eval_str=True)
            normalized.__annotations__ = inspect.get_annotations(fn, eval_str=True)
            register(normalized)
            return normalized

        return publish
