"""The dashboard kit is copied into built pages and never updated, so a method,
scope or protocol version it names that the web bridge lacks fails only in a
user's page. The web suite cannot read ``plugins/``, so the pin lives here.

The host's tables are base's plus each pack's. Base keeps the protocol version
and its scopes in ``web/src/lib/appBridge/protocol.ts`` (``BASE_SCOPES``) and
its methods in ``methods.ts`` (``BASE_METHODS``); a pack adds scopes in
``web/src/packs/<name>/slots/bridgeProtocol.ts`` and methods in
``web/src/packs/<name>/slots/bridge.ts``. The kit is checked against every
pack in the tree, whichever a build selects."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
BRIDGE = ROOT / "web/src/lib/appBridge"
PACKS = ROOT / "web/src/packs"
KIT = ROOT / "plugins/langalpha_deliverables/skills/dashboard-page/references/kit.js"


def _block(text: str, start: str) -> str:
    """The text from ``start``, which ends in ``{`` or ``[``, to the first matching closer (no nesting of the same kind)."""
    i = text.index(start) + len(start)
    return text[i : text.index("}" if start.endswith("{") else "]", i)]


def _scopes(text: str, start: str) -> set[str]:
    return set(re.findall(r"\bscope: '(\w+)'", _block(text, start)))


def _methods(text: str, start: str) -> set[str]:
    """The quoted keys of a methods table, each written one per line from ``start`` on."""
    return set(re.findall(r"^\s+'([\w.]+)':", text[text.index(start) :], re.M))


def _host():
    protocol = (BRIDGE / "protocol.ts").read_text()
    version = int(re.search(r"PROTOCOL_VERSION = (\d+);", protocol).group(1))
    scopes = _scopes(protocol, "const BASE_SCOPES: readonly Omit<PackBridgeScope, 'place'>[] = [")
    names = _methods((BRIDGE / "methods.ts").read_text(), "const BASE_METHODS = {")
    # The connectors' call is answered by the bridge itself, outside the table.
    names.add(re.search(r"TOOL_METHOD = '([\w.]+)'", (BRIDGE / "pageTools.ts").read_text()).group(1))
    for slot in sorted(PACKS.glob("*/slots/bridgeProtocol.ts")):
        scopes |= _scopes(slot.read_text(), "scopes: [")
    for slot in sorted(PACKS.glob("*/slots/bridge.ts")):
        names |= _methods(slot.read_text(), "methods: {")
    return version, scopes, names


def _kit():
    kit = KIT.read_text()
    names = set(re.findall(r"'([\w.]+)':", _block(kit, "var CADENCE = {")))
    names |= set(re.findall(r"(?:method:|\.watch\('\w+',|la\.get\(|la\.watch\()\s*'(\w+\.\w+)'", kit))
    scopes = set(re.findall(r"'(\w+)'", re.sub(r"'la-[\w-]+':", "", _block(kit, "var TAG_SCOPES = {"))))
    scopes |= set(re.findall(r"^\s+(\w+):", _block(kit, "var SCOPE_NAME = {"), re.M))
    versions = {int(v) for v in re.findall(r"\bla: (\d+)", kit)}
    return versions, scopes, names


def test_kit_names_only_what_the_host_has():
    version, host_scopes, host_methods = _host()
    kit_versions, kit_scopes, kit_methods = _kit()
    assert host_methods and host_scopes and kit_methods and kit_scopes and kit_versions
    assert kit_methods <= host_methods, kit_methods - host_methods
    assert kit_scopes <= host_scopes, kit_scopes - host_scopes
    assert kit_versions == {version}
