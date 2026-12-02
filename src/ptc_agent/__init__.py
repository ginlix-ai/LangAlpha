"""``ptc_agent`` is ``harness`` under its old name, which resolves for one release.

``ptc_agent.x.y`` is the module object ``harness.x.y``, never a copy: one
class, one singleton and one patch target under either name, and a class keeps
``__module__ == "harness.x.y"``.
"""

import importlib
import importlib.abc
import importlib.util
import sys
import warnings

import harness

_OLD, _NEW = __name__, harness.__name__


class _Alias(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def find_spec(self, name, path=None, target=None):
        if name.startswith(_OLD + "."):
            return importlib.util.spec_from_loader(name, self)
        return None

    def create_module(self, spec):
        module = importlib.import_module(_NEW + spec.name[len(_OLD):])
        spec.loader_state = module.__spec__
        return module

    def exec_module(self, module):
        # The import machinery sets ``__spec__`` on the module it is handed
        # even when it has one; the module keeps the spec of its own name.
        module.__spec__ = module.__spec__.loader_state


sys.meta_path.insert(0, _Alias())
sys.modules[_OLD] = harness
warnings.warn(f"{_OLD} is renamed {_NEW}; import {_NEW}", DeprecationWarning, stacklevel=2)
