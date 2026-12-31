"""Finance 0001 adopts its tables where they stand and refuses a half-present set."""

import importlib.util
from pathlib import Path

import pytest

from src.server.contracts.pack_schema import BASE_CUT

_PATH = (
    Path(__file__).resolve().parents[4]
    / "src/packs/finance/migrations/versions/0001_adopt_tables.py"
)


def _load():
    spec = importlib.util.spec_from_file_location("finance_0001_under_test", _PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Bind:
    """Answers the revision's one read, which resolves each name through the
    search path, as the boot check and the revision's own CREATE TABLE do."""

    def __init__(self, present):
        self._present = present

    def execute(self, clause, params):
        sql = " ".join(str(clause).split())
        assert "to_regclass(name) IS NOT NULL" in sql, sql
        assert "current_schema" not in sql, sql
        return [(name,) for name in params["names"] if name in self._present]


class _Op:
    def __init__(self, present):
        self._bind = _Bind(present)
        self.statements = []

    def get_bind(self):
        return self._bind

    def execute(self, statement):
        self.statements.append(statement)


@pytest.fixture
def revision():
    return _load()


def _run(revision, monkeypatch, present):
    op = _Op(present)
    monkeypatch.setattr(revision, "op", op)
    revision.upgrade()
    return op.statements


def test_the_revision_heads_the_chain_and_adopts(revision):
    assert revision.revision == "0001"
    assert revision.down_revision is None
    assert revision.requires_base == BASE_CUT
    assert revision.adopts_existing is True


def test_all_present_runs_nothing(revision, monkeypatch):
    assert _run(revision, monkeypatch, set(revision.TABLES)) == []


def test_none_present_creates_every_table(revision, monkeypatch):
    statements = _run(revision, monkeypatch, set())
    created = [
        s.split("CREATE TABLE ", 1)[1].split()[0] for s in statements if "CREATE TABLE " in s
    ]
    assert sorted(created) == sorted(revision.TABLES)
    assert created.index("watchlists") < created.index("watchlist_items")


def test_some_present_refuses_naming_both_lists(revision, monkeypatch):
    present = set(revision.TABLES) - {"market_insights", "trading_permissions"}
    op = _Op(present)
    monkeypatch.setattr(revision, "op", op)
    with pytest.raises(RuntimeError) as raised:
        revision.upgrade()
    message = str(raised.value)
    assert "Missing: market_insights, trading_permissions." in message
    assert "Present: order_attempts, watchlists," in message
    assert op.statements == []


def test_finance_table_ownership(revision):
    from src.packs import pack_tables

    assert set(revision.TABLES) | {"finance_market_layouts", "trading_plans"} == set(pack_tables()["finance"])
    assert len(revision.TABLES) == 9
