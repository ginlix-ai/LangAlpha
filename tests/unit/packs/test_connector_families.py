"""Connector families: a pack names the hosts it governs, and a host whose
pack does not run is still recognised, so it can be refused."""

from __future__ import annotations

import os
import subprocess
import sys
from dataclasses import fields
from urllib.parse import urlsplit, urlunsplit

import pytest

import src.packs as packs
from src.packs import Pack, PackError, ServerPart
from src.server.services import connector_families
from src.server.services.connector_families import Preset
from src.server.services.brokerage_capabilities import vendor_for_url
from src.server.services.brokerages import BROKERAGES, brokerage_for_url
from tests.unit.packs.nopack import packs_running, without_finance  # noqa: F401


def _grid() -> list[str | None]:
    urls: list[str | None] = []
    for b in BROKERAGES:
        parts = urlsplit(b.url)
        host = parts.hostname or ""
        urls += [
            b.url,
            urlunsplit(parts._replace(netloc=host.upper())),
            urlunsplit(parts._replace(path="/elsewhere")),
            urlunsplit(parts._replace(netloc=f"sub.{host}")),
            urlunsplit(parts._replace(netloc=f"{host}:8443")),
        ]
    return urls + [
        "https://example.com/mcp",
        "https://robinhood.com/mcp",
        "mcp.moomoo.com",
        "not a url",
        "http://[::1",
        "",
        None,
    ]


GRID = _grid()


@pytest.fixture
def finance_only():
    with packs_running("finance"):
        yield


def _family(name: str, hosts: set[str], members: tuple[str, ...] = ()):
    class Family:
        def member_for_url(self, url):
            host = urlsplit(url or "").hostname
            return host if host in hosts else None

        def presets(self):
            return {m: Preset(name=m, label=m.title(), url=f"https://{m}.test", description="")
                    for m in members}

    family = Family()
    family.name = name
    return family


@pytest.fixture
def made_up(monkeypatch):
    """The given packs on disk, the first ``running`` of them listed."""

    def _load(*made: Pack, running: int) -> None:
        monkeypatch.setattr(packs, "available_packs", lambda: {p.name: p for p in made})
        monkeypatch.setattr(
            packs, "get_packs", lambda: tuple(p.name for p in made[:running])
        )
        packs.load_packs.cache_clear()
        connector_families.registry.cache_clear()

    yield _load
    monkeypatch.undo()
    packs.load_packs.cache_clear()
    connector_families.registry.cache_clear()


def _pack(name: str, *families) -> Pack:
    return Pack(name=name, server=ServerPart(connector_families=lambda: families))


def test_finance_declares_the_brokerage_family():
    server = packs.available_packs()["finance"].server
    assert [f.name for f in server.connector_families()] == ["brokerage"]


@pytest.mark.parametrize("url", GRID)
def test_a_brokerage_member_is_what_vendor_for_url_says(finance_only, url):
    (family,) = packs.available_packs()["finance"].server.connector_families()
    assert family.member_for_url(url) == vendor_for_url(url)
    assert connector_families.member_for_url(url) == vendor_for_url(url)
    assert connector_families.unserved(url) is None
    assert connector_families.recognised(url) is (vendor_for_url(url) is not None)


@pytest.mark.usefixtures("without_finance")
@pytest.mark.parametrize("url", GRID)
def test_without_finance_a_brokerage_host_is_unserved_not_a_member(url):
    is_brokerage = vendor_for_url(url) is not None
    assert connector_families.member_for_url(url) is None
    assert connector_families.unserved(url) == ("finance" if is_brokerage else None)
    assert connector_families.recognised(url) is is_brokerage


_FULLWIDTH = {c: chr(ord(c) + 0xFEE0) for c in "abcdefghijklmnopqrstuvwxyz"}

#: Ways of writing one host that every resolver looks up as that host.
_SPELLINGS = {
    "plain": lambda h: h,
    "upper": str.upper,
    "trailing dot": lambda h: h + ".",
    "two trailing dots": lambda h: h + "..",
    "ideographic full stops": lambda h: h.replace(".", "\u3002"),
    "fullwidth full stops": lambda h: h.replace(".", "\uff0e"),
    "fullwidth letters": lambda h: "".join(_FULLWIDTH.get(c, c) for c in h),
}


def _respelled() -> list[tuple[str, str]]:
    cases = []
    for b in BROKERAGES:
        parts = urlsplit(b.url)
        host = parts.hostname or ""
        for kind, spell in _SPELLINGS.items():
            netloc = spell(host)
            cases += [
                (b.name, urlunsplit(parts._replace(netloc=netloc))),
                (b.name, urlunsplit(parts._replace(netloc=f"{netloc}:8443"))),
                (b.name, urlunsplit(parts._replace(netloc=netloc, path="/elsewhere"))),
            ]
    return cases


@pytest.mark.parametrize(("name", "url"), _respelled())
def test_every_spelling_of_a_brokerage_host_is_that_brokerage(finance_only, name, url):
    assert brokerage_for_url(url).name == name
    assert vendor_for_url(url) == name
    assert connector_families.member_for_url(url) == name
    assert connector_families.recognised(url)


@pytest.mark.parametrize(
    "url",
    [
        "https://example.com./mcp",
        "https://example\u3002com/mcp",
        "https://api.ibkr.com.example.com/mcp",
        "https://ibkr.com/mcp",
        # No resolver can look these up, so they are no broker's.
        "https://api..ibkr.com/mcp",
        "https://" + "a" * 64 + ".ibkr.com/mcp",
    ],
)
def test_a_respelled_unrelated_host_is_still_no_brokerage(finance_only, url):
    assert vendor_for_url(url) is None
    assert not connector_families.recognised(url)


def test_two_packs_declaring_one_family_are_refused(made_up):
    made_up(
        _pack("one", _family("x", {"a.test"})),
        _pack("two", _family("x", {"b.test"})),
        running=2,
    )
    with pytest.raises(PackError, match="'one' and 'two' both declare the connector family 'x'"):
        connector_families.registry()


def test_a_clash_with_a_pack_that_does_not_run_is_refused_too(made_up):
    made_up(
        _pack("one", _family("x", {"a.test"})),
        _pack("two", _family("x", {"b.test"})),
        running=1,
    )
    with pytest.raises(PackError, match="connector family 'x'"):
        connector_families.registry()


def test_a_running_family_answers_and_an_absent_one_names_its_pack(made_up):
    made_up(
        _pack("here", _family("x", {"a.test"})),
        Pack(name="bare"),
        _pack("away", _family("y", {"b.test"})),
        running=2,
    )
    assert connector_families.member_for_url("https://a.test/mcp") == "a.test"
    assert connector_families.unserved("https://a.test/mcp") is None
    assert connector_families.member_for_url("https://b.test/mcp") is None
    assert connector_families.unserved("https://b.test/mcp") == "away"
    assert connector_families.recognised("https://c.test/mcp") is False


@pytest.mark.usefixtures("finance_only")
def test_the_brokerage_presets_are_the_shipped_brokerages_field_for_field():
    assert [p.name for p in connector_families.presets()] == [b.name for b in BROKERAGES]
    for b in BROKERAGES:
        preset = connector_families.preset(b.name)
        assert {f.name: getattr(preset, f.name) for f in fields(Preset)} == {
            f.name: getattr(b, f.name) for f in fields(Preset)
        }
        assert connector_families.preset_for_url(b.url) == preset
        assert connector_families.family_of(b.name).name == "brokerage"
    assert connector_families.reserved_names() == {b.name for b in BROKERAGES}
    assert connector_families.preset("github") is None
    assert connector_families.preset_for_url("https://example.com/mcp") is None


@pytest.mark.usefixtures("without_finance")
def test_a_pack_that_does_not_run_keeps_its_names_but_offers_no_preset():
    names = {b.name for b in BROKERAGES}
    assert connector_families.reserved_names() == names
    assert connector_families.presets() == ()
    for b in BROKERAGES:
        assert connector_families.preset(b.name) is None
        assert connector_families.preset_for_url(b.url) is None
        assert connector_families.family_of(b.name).name == "brokerage"


def test_two_families_naming_one_member_are_refused(made_up):
    made_up(
        _pack("one", _family("x", {"a.test"}, ("acme",))),
        _pack("two", _family("y", {"b.test"}, ("acme",))),
        running=1,
    )
    with pytest.raises(
        PackError, match="families 'x' and 'y' both name the member 'acme'"
    ):
        connector_families.registry()


def test_one_family_naming_two_members_is_fine(made_up):
    made_up(_pack("one", _family("x", {"a.test"}, ("acme", "beta"))), running=1)
    assert [p.name for p in connector_families.presets()] == ["acme", "beta"]
    assert connector_families.reserved_names() == {"acme", "beta"}


def test_reading_finance_families_imports_only_the_hosts():
    # A server without finance calls the factory, so it must not drag in what
    # governs the hosts.
    probe = (
        "import sys\n"
        "import src.packs.finance.pack as fp\n"
        "mine = sorted(m for m in sys.modules if m.startswith('src.packs.finance'))\n"
        "assert mine == ['src.packs.finance', 'src.packs.finance.agent', "
        "'src.packs.finance.pack'], mine\n"
        "before = set(sys.modules)\n"
        "fp.PACK.server.connector_families()\n"
        "new = sorted(m for m in set(sys.modules) - before if m.startswith('src'))\n"
        "assert new == ['src.server', 'src.server.services', "
        "'src.server.services.brokerages', 'src.utils', 'src.utils.hosts'], new\n"
        "(family,) = fp.PACK.server.connector_families()\n"
        "family.presets()\n"
        "bad = sorted(m for m in sys.modules if m.startswith(("
        "'src.server.services.brokerage_capabilities', "
        "'src.server.services.tool_binding', 'src.server.services.egress')))\n"
        "assert not bad, bad\n"
    )
    env = {k: v for k, v in os.environ.items() if k != "APP_ENV"}
    done = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, timeout=120, env=env
    )
    assert done.returncode == 0, done.stderr
