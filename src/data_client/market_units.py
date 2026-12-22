"""Market tool output units. Provider rows and existing card payloads stay intact."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from decimal import Decimal, DecimalException
from functools import lru_cache
from math import isfinite
from typing import Any

# Fields here are the units we receive, not guesses based on value magnitudes.
# In particular a percent below one is still a percent and a growth fraction
# above one is still a fraction.
_FIELDS = {
    "fraction": """
        implied_volatility pctheld pctchange pct_of_fund weight insiders_pct
        institutions_pct institutions_float_pct gross_margin operating_margin
        net_margin gross_profit_ratio operating_income_ratio net_income_ratio
        gross_profit_margin operating_profit_margin net_profit_margin
        pretax_profit_margin ebitda_margin ebit_margin effective_tax_rate
        return_on_equity return_on_assets return_on_invested_capital
        return_on_capital_employed return_on_tangible_assets free_cash_flow_yield
        earnings_yield dividend_yield dividend_payout_ratio payout_ratio
        debt_to_assets_ratio debt_to_capital_ratio long_term_debt_to_capital_ratio
        continuous_operations_profit_margin bottom_line_profit_margin operating_return_on_assets
        tax_burden interest_burden capex_to_operating_cash_flow capex_to_revenue
        sales_general_and_administrative_to_revenue research_and_developement_to_revenue
        stock_based_compensation_to_revenue intangibles_to_total_assets operating_cash_flow_sales_ratio
        free_cash_flow_operating_cash_flow_ratio net_income_per_ebt ebt_per_ebit
        revenue_growth net_income_growth eps_growth
    """,
    "multiple": """
        acquired_disposed_ratio income_quality capex_to_depreciation receivables_turnover
        payables_turnover fixed_asset_turnover solvency_ratio forward_price_to_earnings_growth_ratio
        price_to_earnings_diluted_ratio price_to_earnings_diluted_growth_ratio working_capital_turnover_ratio
        operating_cash_flow_ratio debt_service_coverage_ratio short_term_operating_cash_flow_coverage_ratio
        operating_cash_flow_coverage_ratio capital_expenditure_coverage_ratio dividend_paid_and_capex_coverage_ratio
        price_to_fair_value debt_to_market_cap enterprise_value_multiple
        pe pe_ratio price_to_earnings_ratio price_to_book_ratio price_to_sales_ratio
        price_to_free_cash_flow_ratio price_to_operating_cash_flow_ratio
        price_to_earnings_growth_ratio current_ratio quick_ratio cash_ratio
        debt_to_equity_ratio net_debt_to_ebitda ev_to_ebitda ev_to_sales
        ev_to_operating_cash_flow ev_to_free_cash_flow interest_coverage_ratio
        financial_leverage_ratio asset_turnover inventory_turnover beta
    """,
    "shares": """
        shares shares_prior shares_to_sell shares_direct shares_indirect
        shares_outstanding outstanding_shares shares_float float_shares
        insider_shares institution_shares securities_transacted securities_owned
        average_acquired average_disposed total_acquired total_disposed short_interest short_volume total_volume
        exempt_volume non_exempt_volume avg_daily_volume average_daily_volume
        weighted_average_shs_out weighted_average_shs_out_dil weighted_average_shares
        weighted_average_shares_diluted avg_volume average_volume
    """,
    "currency_per_share": """
        graham_number graham_net_net eps eps_diluted eps_actual eps_estimate eps_estimated eps_avg eps_low eps_high
        dividend adj_dividend last_annual_dividend dividend_per_share
        revenue_per_share book_value_per_share cash_per_share net_income_per_share
        free_cash_flow_per_share operating_cash_flow_per_share
    """,
    "currency": """
        general_and_administrative_expenses selling_and_marketing_expenses other_expenses
        cost_and_expenses net_interest_income non_operating_income_excluding_interest
        total_other_income_expenses_net net_income_from_continuing_operations
        net_income_from_discontinued_operations other_adjustments_to_net_income
        net_income_deductions bottom_line_net_income short_term_investments
        cash_and_short_term_investments net_receivables accounts_receivables other_receivables
        inventory prepaids other_current_assets property_plant_equipment_net goodwill
        intangible_assets goodwill_and_intangible_assets long_term_investments tax_assets
        other_non_current_assets total_non_current_assets other_assets total_payables
        account_payables other_payables accrued_expenses capital_lease_obligations_current
        tax_payables deferred_revenue other_current_liabilities
        capital_lease_obligations_non_current deferred_revenue_non_current
        deferred_tax_liabilities_non_current other_non_current_liabilities
        total_non_current_liabilities other_liabilities capital_lease_obligations treasury_stock
        preferred_stock common_stock retained_earnings additional_paid_in_capital
        accumulated_other_comprehensive_income_loss other_total_stockholders_equity
        minority_interest total_liabilities_and_total_equity total_investments deferred_income_tax
        stock_based_compensation change_in_working_capital accounts_payables other_working_capital
        other_non_cash_items investments_in_property_plant_and_equipment acquisitions_net
        purchases_of_investments sales_maturities_of_investments other_investing_activities
        net_debt_issuance long_term_net_debt_issuance short_term_net_debt_issuance
        net_stock_issuance net_common_stock_issuance common_stock_issuance common_stock_repurchased
        net_preferred_stock_issuance net_dividends_paid common_dividends_paid
        preferred_dividends_paid other_financing_activities effect_of_forex_changes_on_cash
        net_change_in_cash cash_at_end_of_period cash_at_beginning_of_period income_taxes_paid
        interest_paid
        average_receivables average_payables average_inventory free_cash_flow_to_equity
        free_cash_flow_to_firm tangible_asset_value net_current_asset_value last_minute_close
        open high low close price change vwap price_target price_when_posted mean median
        ma_20 ma_50 period_high period_low strike_price break_even_price bid ask
        bid_price ask_price previous_close regular_close last_trade_price regular_trading_change
        overnight_trading_change early_trading_change late_trading_change day_high day_low
        year_high year_low market_cap enterprise_value pay market_value proceeds traded_value
        revenue revenue_actual revenue_estimate revenue_estimated gross_profit operating_income
        net_income ebitda ebit income_before_tax income_tax_expense cost_of_revenue
        operating_expenses research_and_development_expenses selling_general_and_administrative_expenses
        interest_expense interest_income depreciation_and_amortization net_debt total_debt
        long_term_debt short_term_debt total_assets total_liabilities total_current_assets
        total_current_liabilities total_stockholders_equity total_equity cash_and_cash_equivalents
        operating_cash_flow free_cash_flow capital_expenditure dividends_paid
        net_cash_provided_by_operating_activities net_cash_provided_by_investing_activities
        net_cash_provided_by_financing_activities working_capital invested_capital
    """,
    "count": """
        acquired_transactions disposed_transactions total_purchases total_sales strong_buy buy hold sell strong_sell
        institutions_count transactions trades numerator denominator
    """,
    "contracts": "open_interest",
    "shares_per_contract": "shares_per_contract",
    "days": "days_of_sales_outstanding days_of_payables_outstanding operating_cycle cash_conversion_cycle days_to_cover days_sales_outstanding days_of_inventory_outstanding days_payables_outstanding",
    "year": "year fiscal_year year_born",
    "quarter": "quarter",
}
_UNITS = {key: unit for unit, keys in _FIELDS.items() for key in keys.split()}
_SCALE = {
    "percent": ("fraction", -2),
    "thousands": ("number", 3),
    "millions": ("number", 6),
    "billions": ("number", 9),
    "trillions": ("number", 12),
    "billions of US dollars": ("currency", 9),
    "millions of US dollars": ("currency", 6),
    "thousands of persons": ("persons", 3),
}
_CALENDAR_UNITS = {
    "%": "percent",
    "percent": "percent",
    "K": "thousands",
    "M": "millions",
    "B": "billions",
    "T": "trillions",
    "Points": "points",
}

_OPTION_TOOLS = {"get_options_chain", "get_options_prices", "get_options_snapshot"}
_OWNERSHIP_USD = {
    "get_institutional_holders",
    "get_manager_holdings",
    "get_mutual_fund_holders",
    "get_proposed_insider_sales",
}


@lru_cache(maxsize=2048)
def snake_case(name: str) -> str:
    name = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", name)
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name).lower()


# Keep renames next to the input scale. A new vendor field in another
# tool must never be divided by 100 just because its name happens to match.
_CHANGE = {
    key: "change_fraction"
    for key in ("change_pct", "change_percent", "change_percentage")
}
_QUOTE = {
    **_CHANGE,
    "regular_change_pct": "regular_trading_change_fraction",
    **{
        f"{session}_trading_change_{suffix}": f"{session}_trading_change_fraction"
        for session in ("regular", "early", "late", "overnight")
        for suffix in ("pct", "percent")
    },
}
_SHORT = {"short_volume_ratio": "short_volume_fraction"}
_PERIOD = {"period_change_pct": "period_change_fraction"}
_PERCENT_FIELDS = {
    "get_quote": _QUOTE,
    "get_company_overview": {
        **_QUOTE,
        **_SHORT,
        "free_float_percent": "free_float_fraction",
    },
    "get_market_overview": {**_PERIOD, **_CHANGE},
    "get_daily_prices": _PERIOD,
    "get_market_movers": _CHANGE,
    "screen_stocks": {"change": "change_fraction"},
    "get_options_chain": _CHANGE,
    "get_options_snapshot": _CHANGE,
    "get_short_data": _SHORT,
    "get_economic_calendar": _CHANGE,
    "get_dividends_and_splits": {"yield": "dividend_yield"},
    "get_shares_float": {"free_float": "free_float_fraction"},
    "get_financial_ratios": {"dividend_yield_percentage": "dividend_yield"},
    "get_market_risk_premium": {
        "country_risk_premium": "country_risk_premium",
        "total_equity_risk_premium": "total_equity_risk_premium",
    },
}
_NAMES = {
    "pctheld": "pct_held",
    "pctchange": "pct_change",
    "eps_estimate": "eps_estimated",
    "revenue_estimate": "revenue_estimated",
}
_GROWTH_NAMES = {
    "epsgrowth": "eps_growth",
    "ebitgrowth": "ebit_growth",
    "epsdiluted_growth": "eps_diluted_growth",
    "book_valueper_share_growth": "book_value_per_share_growth",
    "rdexpense_growth": "rd_expense_growth",
    "sgaexpenses_growth": "sga_expenses_growth",
    "weighted_average_shs_out_growth": "weighted_average_shares_growth",
    "weighted_average_shs_out_dil_growth": "weighted_average_shares_diluted_growth",
}
_INDEX_FIELDS = frozenset(
    """
    price close high low open previous_close change regular_trading_change regular_close last_minute_close
    last_trade_price ma_20 ma_50 period_high period_low day_high day_low year_high year_low
""".split()
)


def _field(
    tool: str, key: str, parent: str, context: dict, row: dict
) -> tuple[str, str | None]:
    if parent in {"revenue_by_geo", "revenue_by_product"}:
        return key, "currency"
    field = snake_case(key)
    if field == "regular_change" and tool in {"get_quote", "get_company_overview"}:
        field = "regular_trading_change"
    if (
        tool == "get_options_snapshot"
        and parent == "underlying_asset"
        and field == "price"
    ):
        if str(row.get("ticker", "")).startswith("I:"):
            return field, "index"
    if tool == "get_company_overview":
        if parent == "performance" and re.fullmatch(r"ytd|[0-9]+[dmy]", key.lower()):
            return f"return_{key.lower()}", "percent"
        if parent == "float" and field == "free_float":
            return "float_shares", "shares"
    if parent == "freshness" and tool in {
        "get_quote",
        "get_company_overview",
        "get_market_overview",
    }:
        if field in {"actual_latest", "expected_latest"}:
            return field, "epoch_ms"
        if field == "lag_s":
            return field, "seconds"
    if (
        tool in {"get_daily_prices", "get_market_overview"}
        and parent == "stats"
        and field == "volatility"
    ):
        return field, "percent"
    if tool == "get_treasury_rates" and (
        term := re.fullmatch(r"(month|year)_?(\d+)", field)
    ):
        return f"{term[1]}_{term[2]}_rate", "percent"
    if tool == "get_growth_metrics" and "growth" in field:
        if field.startswith("growth_"):
            field = field[7:] + "_growth"
        return _GROWTH_NAMES.get(field, field).replace(
            "dividendper_", "dividend_per_"
        ), "fraction"
    if name := _PERCENT_FIELDS.get(tool, {}).get(field):
        return name, "percent"
    return _NAMES.get(field, field), _unit(tool, field, row, context)


def _calendar_unit(raw: Any) -> str:
    if not isinstance(raw, str) or not raw.strip():
        return "unknown"
    return _CALENDAR_UNITS.get(raw, raw)


def _unit(tool: str, field: str, row: dict, context: dict) -> str | None:
    if tool in {"get_quote", "get_company_overview", "get_market_movers"}:
        if field in {"as_of_ts", "traded_at", "last_trade_at"}:
            return "epoch_ms"
        if (
            field == "as_of"
            and tool == "get_quote"
            and not isinstance(row.get(field), str)
        ):
            return "epoch_ms"
    if tool == "get_economic_indicator" and field == "value":
        return (context.get("series") or {}).get("unit", "unknown")
    if tool == "get_economic_calendar" and field in {
        "previous",
        "estimate",
        "actual",
        "change",
    }:
        return _calendar_unit(row.get("unit"))
    if tool == "get_technical_indicator" and field == snake_case(
        context.get("indicator", "")
    ):
        if field in {"rsi", "williams", "adx"} or context.get("asset_class") == "index":
            return "index"
        return "currency"
    if tool in _OWNERSHIP_USD and field == "value":
        return "currency"
    if (
        tool == "get_manager_holdings"
        and field in {"shares", "shares_prior"}
        and row.get("sh_prn") == "PRN"
    ):
        return "principal"
    if tool == "get_manager_holdings" and field == "change":
        return None
    if tool == "get_analyst_estimates":
        if field.startswith("num_analysts"):
            return "count"
        if field.endswith(("_avg", "_high", "_low")) and not field.startswith("eps_"):
            return "currency"
    asset = row.get("asset_class", context.get("asset_class"))
    index = tool == "get_market_overview" or asset == "index"
    if index and field in _INDEX_FIELDS:
        return "index"
    if field in {"volume", "avg_volume", "average_volume"}:
        if tool in _OPTION_TOOLS:
            return "contracts"
        if index:
            return "unknown"
        if asset in {"crypto", "fx", "forex", "commodity"}:
            return "provider"
        return "shares"
    if tool in _OPTION_TOOLS and field in {"bid_size", "ask_size", "size"}:
        return "contracts"
    if tool in _OPTION_TOOLS and field in {"delta", "gamma", "vega", "theta"}:
        return {
            "delta": "ratio",
            "gamma": "per_currency",
            "vega": "currency_per_volatility_point",
            "theta": "currency_per_day",
        }.get(field)
    if field.endswith("_per_share"):
        return "currency_per_share"
    return _UNITS.get(field)


def _convert(item: Any, unit: str) -> tuple[Any, str]:
    if unit == "epoch_ms":
        if isinstance(item, bool):
            raise ValueError("Invalid timestamp")
        if item is not None:
            item = datetime.fromtimestamp(item / 1000, timezone.utc).isoformat(
                timespec="milliseconds"
            )
        return item, "iso8601"
    if unit not in _SCALE:
        return item, "index" if unit.startswith("index,") else unit
    target, power = _SCALE[unit]
    if item is None:
        return None, target
    if unit == "percent" and isinstance(item, str):
        item = item.strip().removesuffix("%")
    scaled = Decimal(str(item)).scaleb(power)
    if not isfinite(scaled):
        raise ValueError("Nonfinite value")
    if power > 0 and scaled == scaled.to_integral_value():
        return int(scaled), target
    return float(scaled), target


def _iso_time(value: Any) -> Any:
    if isinstance(value, str) and re.match(r"^\d{4}-\d\d-\d\d \d\d:\d\d", value):
        return value.replace(" ", "T", 1)
    return value


def bar_output(tool: str, result: dict) -> dict:
    """Finish freshly constructed normalize_bars rows without copying each bar.

    All three price readers own their display rows. The upstream response and
    cached provider rows are separate. Only intraday labels need converting.
    """
    rows = result["data"]
    if rows and rows[0].keys() != {"date", "open", "high", "low", "close", "volume"}:
        return market_output(tool, result)
    result["units"] = {
        key: _unit(tool, key, {}, result)
        for key in ("open", "high", "low", "close", "volume")
    } if rows else {}
    if rows and result.get("interval") != "1day":
        for row in rows:
            row["date"] = row["date"].replace(" ", "T", 1)
    if "in_progress" in result:
        result["in_progress"] = _iso_time(result["in_progress"])
    return result


def normalize_records(tool: str, result: dict, field, *, keyed=frozenset()) -> dict:
    """Normalize once at the tool boundary. Paths omit array indexes."""
    if "data" not in result or "error" in result or "units" in result:
        return result
    units: dict[str, str] = {}
    warnings: set[str] = set()

    def walk(value, prefix="", parent="", *, keyed_here=True):
        if isinstance(value, list):
            return [walk(item, prefix, parent, keyed_here=False) for item in value]
        if not isinstance(value, dict):
            return value
        # Symbols and exchange codes are data. Omit them from unit paths.
        if keyed_here and prefix in keyed:
            return {key: walk(item, prefix, parent, keyed_here=False) for key, item in value.items()}
        return record(value, prefix, parent)

    def record(value, prefix, parent):
        out = {}
        conflicts = set()
        for key, item in value.items():
            # FMP's rounded percentage is redundant when the fraction is available.
            if (
                tool == "get_financial_ratios"
                and snake_case(key) == "dividend_yield_percentage"
            ):
                if (
                    value.get("dividendYield") is not None
                    or value.get("dividend_yield") is not None
                ):
                    continue
            name, unit = field(tool, key, parent, result, value)
            path = f"{prefix}.{name}" if prefix else name
            if isinstance(item, (list, dict)):
                item = walk(item, path, name)
            else:
                if not unit and type(item) in (int, float):
                    unit = "unknown"
                if name in {
                    "date",
                    "last_updated",
                    "sip_timestamp",
                    "fmv_last_updated",
                    "accepted_date",
                    "published_date",
                    "filing_date",
                }:
                    item = _iso_time(item)
                if unit:
                    try:
                        item, unit = _convert(item, unit)
                    except (
                        DecimalException,
                        OverflowError,
                        OSError,
                        ValueError,
                        TypeError,
                    ):
                        warnings.add(f"Invalid {unit} value at {path}. Returned null.")
                        item, unit = _convert(None, unit)
                    if units.setdefault(path, unit) != unit:
                        units[path] = "per_row"
            # Equal or missing aliases coalesce. A disagreement invalidates only
            # that cell, independently of provider key order.
            if name in out:
                if name in conflicts or item is None or out[name] == item:
                    continue
                if out[name] is not None:
                    warnings.add(
                        f"Conflicting provider values at {path}. Returned null."
                    )
                    conflicts.add(name)
                    item = None
            out[name] = item
        if tool == "get_economic_calendar" and "unit" in value:
            unit = _calendar_unit(value["unit"])
            out["unit"] = _convert(None, unit)[1]
        return out

    data = walk(result["data"])
    response = {**result, "data": data, "units": units}
    if warnings:
        response["unit_warnings"] = sorted(warnings)
    if "in_progress" in result:
        response["in_progress"] = _iso_time(result["in_progress"])
    return response


def market_output(tool: str, result: dict) -> dict:
    """Apply LangAlpha's field and envelope rules to the provider result."""
    response = normalize_records(tool, result, _field)
    if response is result:
        return result
    if tool == "get_technical_indicator" and result.get("indicator"):
        response["indicator"] = snake_case(result["indicator"])
    if tool == "get_financial_statements":
        data = response["data"]
        sections = data.values() if isinstance(data, dict) else [data]
        currencies = {
            c if isinstance(c := r.get("reported_currency"), str) else None
            for rows in sections
            if isinstance(rows, list)
            for r in rows
            if isinstance(r, dict)
        }
        if (
            len(currencies) == 1
            and (code := currencies.pop())
            and re.fullmatch("[A-Z]{3}", code)
        ):
            response["currency"] = code
    if tool in _OWNERSHIP_USD:
        response["currency"] = "USD"
    if tool == "get_economic_indicator" and result.get("series"):
        original = result["series"]["unit"]
        if original.endswith("US dollars"):
            response["currency"] = "USD"
        if original in _SCALE:
            response["series"] = {**result["series"], "unit": _SCALE[original][0]}
    return response
