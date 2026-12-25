"""The product a deployment is: what people read as its name, the agent's
first sentence about itself, and where its pages are.

Read from ``config.yaml``'s ``product`` block, beside ``packs``. A block that
keeps LangAlpha's name takes LangAlpha's value for every key it leaves out, so
a config written before the block runs as LangAlpha. Stored, wire and path
names (``langalpha``, ``la``, the ``LANGALPHA_*`` variables) are not the
product's and never come from here.
"""

from __future__ import annotations

import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from functools import cache
from typing import Any

from src.config.core import get_infrastructure_config

NAME = "LangAlpha"
IDENTITY = "You are LangAlpha Agent, created by Ginlix AI."
DOCS = "https://docs.langalpha.ai"
DOWNLOAD = "https://langalpha.ai/download"


#: Tells every command on a computer the product's name, which the CLI and the
#: skills' scripts show and sign with.
PRODUCT_NAME_ENV = "LANGALPHA_PRODUCT_NAME"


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
#: Characters a name may not hold: it is filled into ``str.format``
#: templates and written into a shell script and a systemd unit.
_NAME_REFUSED = frozenset('{}"\\$`')
_NO_LINKS = ProductLinks(docs=None, download=None)


@cache
def get_product() -> Product:
    """This deployment's product, read once: a block edited while the process
    runs takes effect at restart, as the pack list does."""
    return product_listed(get_infrastructure_config().model_extra or {})


def product_listed(config: Mapping[str, Any]) -> Product:
    """The ``product`` block of a config mapping, LangAlpha's value for each
    key it leaves out.

    A block naming another product takes none of LangAlpha's words about
    itself: it gives its own ``identity``, and a page it does not list is one
    it does not have. An unknown key is refused rather than ignored, so a
    misspelled one cannot leave LangAlpha's value standing unnoticed.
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
    if "name" in values:
        _check_name(values["name"])
    another = values.get("name", NAME) != NAME
    if another and "identity" not in values:
        raise ProductError(
            "config.yaml's product.identity is required with a name other than "
            f"{NAME!r}, or the agent introduces itself as {NAME}"
        )
    if "links" in block:
        values["links"] = _links(block["links"], another)
    elif another:
        values["links"] = _NO_LINKS
    if "opening" in block:
        opening = block["opening"]
        if opening is not None and (
            not isinstance(opening, str)
            or not opening.startswith("/")
            or opening.startswith("//")
        ):
            raise ProductError(
                "config.yaml's product.opening is a path starting with one /, "
                f"not {opening!r}"
            )
        values["opening"] = opening
    return Product(**values)


def _check_name(name: str) -> None:
    for char in name:
        if char in _NAME_REFUSED or unicodedata.category(char) == "Cc":
            raise ProductError(f"config.yaml's product.name may not hold {char!r}")


def _links(block: Any, another: bool) -> ProductLinks:
    if block is None:
        return _NO_LINKS
    if not isinstance(block, Mapping):
        raise ProductError(f"config.yaml's product.links is a mapping, not {block!r}")
    _known(block, _LINKS, "product.links")
    for key, value in block.items():
        if value is not None and (
            not isinstance(value, str)
            or not value.startswith(("http://", "https://"))
        ):
            raise ProductError(
                f"config.yaml's product.links.{key} is an http or https URL or "
                f"null, not {value!r}"
            )
    # LangAlpha's page stands for a key left out only while the product is
    # LangAlpha.
    return replace(_NO_LINKS, **block) if another else ProductLinks(**block)


def _known(block: Mapping[Any, Any], keys: tuple[str, ...], where: str) -> None:
    unknown = [key for key in block if key not in keys]
    if unknown:
        raise ProductError(
            f"config.yaml's {where} has no key {unknown[0]!r}; it takes "
            + ", ".join(keys)
        )
