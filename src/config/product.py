"""The product a deployment is: what people read as its name, the agent's
first sentence about itself, and where its pages are.

Read from ``config.yaml``'s ``product`` block, beside ``packs``. Every key the
block leaves out takes LangAlpha's value, so a config written before the block
runs as LangAlpha. Stored, wire and path names (``langalpha``, ``la``, the
``LANGALPHA_*`` variables) are not the product's and never come from here.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from functools import cache
from typing import Any

from src.config.core import get_infrastructure_config

NAME = "LangAlpha"
IDENTITY = "You are LangAlpha Agent, created by Ginlix AI."
DOCS = "https://docs.langalpha.ai"
DOWNLOAD = "https://langalpha.ai/download"


class ProductError(ValueError):
    """config.yaml's product block is not one this server can run."""


@dataclass(frozen=True)
class ProductLinks:
    """The product's pages. None where it has no such page."""

    docs: str | None = DOCS
    download: str | None = DOWNLOAD


@dataclass(frozen=True)
class Product:
    name: str = NAME
    identity: str = IDENTITY
    links: ProductLinks = field(default_factory=ProductLinks)
    # The app's path to open on, or None for the one its packs choose.
    opening: str | None = None


_TEXT = ("name", "identity")
_LINKS = tuple(ProductLinks.__dataclass_fields__)


@cache
def get_product() -> Product:
    """This deployment's product, read once: a block edited while the process
    runs takes effect at restart, as the pack list does."""
    return product_listed(get_infrastructure_config().model_extra or {})


def product_listed(config: Mapping[str, Any]) -> Product:
    """The ``product`` block of a config mapping, LangAlpha's value for each
    key it leaves out.

    An unknown key is refused rather than ignored, so a misspelled one cannot
    leave LangAlpha's value standing unnoticed.
    """
    block = config.get("product")
    if block is None:
        return Product()
    if not isinstance(block, Mapping):
        raise ProductError(f"config.yaml's product is a mapping, not {block!r}")
    _known(block, (*_TEXT, "links", "opening"), "product")
    values: dict[str, Any] = {}
    for key in _TEXT:
        if key in block:
            value = block[key]
            if not isinstance(value, str) or not value.strip():
                raise ProductError(
                    f"config.yaml's product.{key} is a non-empty string, not {value!r}"
                )
            values[key] = value
    if "links" in block:
        values["links"] = _links(block["links"])
    if "opening" in block:
        opening = block["opening"]
        if opening is not None and (
            not isinstance(opening, str) or not opening.startswith("/")
        ):
            raise ProductError(
                f"config.yaml's product.opening is a path starting with /, not {opening!r}"
            )
        values["opening"] = opening
    return Product(**values)


def _links(block: Any) -> ProductLinks:
    if block is None:
        return ProductLinks()
    if not isinstance(block, Mapping):
        raise ProductError(f"config.yaml's product.links is a mapping, not {block!r}")
    _known(block, _LINKS, "product.links")
    for key, value in block.items():
        # None says the product has no such page; LangAlpha's stands only
        # where the key is left out.
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise ProductError(
                f"config.yaml's product.links.{key} is a URL or null, not {value!r}"
            )
    return ProductLinks(**block)


def _known(block: Mapping[Any, Any], keys: tuple[str, ...], where: str) -> None:
    unknown = [key for key in block if key not in keys]
    if unknown:
        raise ProductError(
            f"config.yaml's {where} has no key {unknown[0]!r}; it takes "
            + ", ".join(keys)
        )
