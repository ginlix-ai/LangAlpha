"""Importing the app slows the garbage collector down for the imports alone."""

import gc
import importlib
import sys
import types

import pytest

import src.server.app as entry


@pytest.fixture
def thresholds():
    before = gc.get_threshold()
    gc.set_threshold(701, 11, 12)
    yield (701, 11, 12)
    gc.set_threshold(*before)


def test_the_collector_is_left_as_it_was_found(thresholds):
    app = entry.app
    during = []

    class Setup(types.ModuleType):
        def __getattr__(self, name):
            if name != "app":
                raise AttributeError(name)
            during.append(gc.get_threshold())
            return app

    with pytest.MonkeyPatch.context() as patch:
        patch.setitem(sys.modules, "src.server.app.setup", Setup("src.server.app.setup"))
        importlib.reload(entry)
    assert during and during[0][0] > thresholds[0]
    assert gc.get_threshold() == thresholds


def test_a_failed_import_leaves_it_so_too(thresholds):
    with pytest.MonkeyPatch.context() as patch:
        patch.setitem(sys.modules, "src.server.app.setup", None)
        with pytest.raises(ImportError):
            importlib.reload(entry)
    assert gc.get_threshold() == thresholds
