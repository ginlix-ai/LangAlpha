"""``ptc_agent`` is ``harness`` under its old name, which resolves for one release.

``ptc_agent.x.y`` is the module object ``harness.x.y``, never a copy: one
class, one singleton and one patch target under either name, and a class keeps
``__module__ == "harness.x.y"``. It gives the package's name only: a module
or a name ``harness`` does not have is not found here either.
"""

import importlib
import importlib.abc
import importlib.util
import sys
import warnings

import harness

_OLD, _NEW = __name__, harness.__name__


def _real(name):
    """The spec of ``name`` under the new name, or None when there is no such
    module there, or no package above it."""
    try:
        return importlib.util.find_spec(_NEW + name[len(_OLD):])
    except ModuleNotFoundError:
        return None


class _Alias(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def find_spec(self, name, path=None, target=None):
        real = _real(name) if name.startswith(_OLD + ".") else None
        if real is None:
            return None
        return importlib.util.spec_from_loader(
            name,
            self,
            origin=real.origin,
            is_package=real.submodule_search_locations is not None,
        )

    # ``python -m`` reads these rather than importing: it runs the module's
    # code under ``__main__``.
    def is_package(self, name):
        real = _real(name)
        return real is not None and real.submodule_search_locations is not None

    def get_code(self, name):
        real = _real(name)
        return real.loader.get_code(real.name) if real is not None else None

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
