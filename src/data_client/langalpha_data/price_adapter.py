"""Backward-compatible re-export — use ``data_source`` instead."""

from .data_source import LangAlphaDataSource as LangAlphaDataPriceProvider  # noqa: F401

__all__ = ["LangAlphaDataPriceProvider"]
