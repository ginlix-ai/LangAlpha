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
        {"product": {"links": {"download": None}, "opening": "/example"}}
    )
    assert (got.name, got.identity) == (LANGALPHA.name, LANGALPHA.identity)
    assert got.links.download is None  # null: the product has no such page
    assert got.links.docs == LANGALPHA.links.docs
    assert got.opening == "/example"


SAMPLE = {"name": "Sample", "identity": "You are Sample Agent."}


@pytest.mark.parametrize(
    ("links", "expected"),
    [
        ({}, ProductLinks(docs=None, download=None)),
        (
            {"links": {"docs": "https://docs.example.com"}},
            ProductLinks(docs="https://docs.example.com", download=None),
        ),
        ({"links": None}, ProductLinks(docs=None, download=None)),
    ],
    ids=["left_out", "one_listed", "null"],
)
def test_another_product_has_only_the_pages_it_lists(links, expected):
    got = product_listed({"product": {**SAMPLE, **links}})
    assert (got.name, got.identity) == ("Sample", "You are Sample Agent.")
    assert got.links == expected


def test_links_null_means_no_pages_for_langalpha_too():
    assert product_listed({"product": {"links": None}}).links == ProductLinks(
        docs=None, download=None
    )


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
        {"opening": "//evil.example.com"},
        {"opening": 1},
        {"links": {"docs": "javascript:alert(1)"}},
        {"links": {"download": "ftp://example.com"}},
        {"links": {"docs": "docs.example.com"}},
        {"name": "Sample"},
        {"name": "Sample", "links": None},
        {"nmae": "Sample"},
        {"short_name": "sample"},
    ],
)
def test_a_malformed_block_is_refused(block):
    with pytest.raises(ProductError, match="config.yaml's product"):
        product_listed({"product": block})


@pytest.mark.parametrize("char", ["{", "}", '"', "\\", "$", "`", "\n", "\x00", "\x7f"])
def test_a_name_that_breaks_where_it_is_filled_in_is_refused(char):
    with pytest.raises(ProductError, match="product.name may not hold"):
        product_listed({"product": {**SAMPLE, "name": f"Acme {char}Labs"}})


def test_read_from_config_yaml_beside_packs(monkeypatch):
    config = InfrastructureConfig(packs=["finance"], product=SAMPLE)
    monkeypatch.setattr(product_module, "get_infrastructure_config", lambda: config)
    get_product.cache_clear()
    try:
        assert get_product().name == "Sample"
    finally:
        get_product.cache_clear()
