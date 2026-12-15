"""The institutional pack's tests, collected only where its root is a pack
root: ``LANGALPHA_TEST_PACK_ROOTS=packs`` (``tests/conftest.py``). Elsewhere
the pack is not on disk, so its modules do not import."""

import src.packs as packs

if "institutional" not in packs.available_packs():
    collect_ignore_glob = ["test_*.py"]
