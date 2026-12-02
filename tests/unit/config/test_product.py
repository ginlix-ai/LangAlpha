"""config.yaml's ``product`` block: absent means LangAlpha, a partial block
keeps LangAlpha's value for every key it leaves out, and a malformed block is
refused at read rather than shown to people."""

import pytest

from src.config import product as product_module
from src.config.models import InfrastructureConfig
from src.config.product import (
    Product,
    ProductError,
    ProductLinks,
    get_product,
    product_listed,
)

LANGALPHA = Product(
    name="LangAlpha",
    identity="You are LangAlpha Agent, created by Ginlix AI.",
    links=ProductLinks(
        docs="https://docs.langalpha.ai",
        download="https://langalpha.ai/download",
    ),
    opening=None,
)


@pytest.mark.parametrize("config", [{}, {"product": None}, {"product": {}}])
def test_absent_means_langalpha(config):
    assert product_listed(config) == LANGALPHA


def test_a_partial_block_keeps_langalpha_for_the_rest():
    got = product_listed(
        {
            "product": {
                "name": "Sample",
                "links": {"download": None},
                "opening": "/example",
            }
        }
    )
    assert got.name == "Sample"
    assert got.identity == LANGALPHA.identity
    assert got.links.download is None  # null: the product has no such page
    assert got.links.docs == LANGALPHA.links.docs
    assert got.opening == "/example"


@pytest.mark.parametrize(
    "block",
    [
        ["Sample"],
        {"name": 1},
        {"name": ""},
        {"identity": None},
        {"identity": ["You are"]},
        {"links": ["https://example.com"]},
        {"links": {"docs": 3}},
        {"links": {"homepage": "https://example.com"}},
        {"opening": "example"},
        {"opening": 1},
        {"nmae": "Sample"},
        {"short_name": "sample"},
    ],
)
def test_a_malformed_block_is_refused(block):
    with pytest.raises(ProductError, match="config.yaml's product"):
        product_listed({"product": block})


def test_read_from_config_yaml_beside_packs(monkeypatch):
    config = InfrastructureConfig(packs=["finance"], product={"name": "Sample"})
    monkeypatch.setattr(product_module, "get_infrastructure_config", lambda: config)
    get_product.cache_clear()
    try:
        assert get_product().name == "Sample"
    finally:
        get_product.cache_clear()
