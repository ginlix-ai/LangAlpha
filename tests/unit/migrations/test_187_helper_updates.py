"""187 adds columns to a table the gateway writes every minute, so it takes
the lock briefly or not at all. The columns are used in
``tests/integration/test_helper_updates_db.py``."""

import importlib.util
from pathlib import Path
from unittest.mock import MagicMock

_FILE = Path(__file__).resolve().parents[3] / "migrations/versions/187_helper_updates.py"


def test_it_follows_186_under_a_lock_timeout(monkeypatch):
    spec = importlib.util.spec_from_file_location("migration_187", _FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert (module.revision, module.down_revision) == ("187", "186")
    for step in (module.upgrade, module.downgrade):
        op = MagicMock()
        monkeypatch.setattr(module, "op", op)
        step()
        assert op.execute.call_args_list[0].args == ("SET LOCAL lock_timeout = '5s'",)
