"""The product's name in backend source, the twin of the web's
``brandLiterals.test.ts``.

A deployment names its product in ``config.yaml`` (``src/config/product.py``),
so a string that shows the name to a person, or sends it to a third party as
ours, reads ``get_product().name``. Every ``LangAlpha`` left under ``src/``,
``plugins/`` and ``cli/src/`` is listed below by file with its exact count,
compared both ways, so a new one fails and one taken out has to come off its
row.

In Python only string literals count: comments, docstrings and other bare
string statements are prose for developers and are not read. A whole-line
``#`` comment in a shell or Perl script is skipped for the same reason. Every
other file counts every occurrence.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCOPE = ("src", "plugins", "cli/src")

#: Spellings that never follow the product's name, each with why.
KEEPS: dict[str, tuple[int, str]] = {
    "src/config/product.py": (2, "the default name and first sentence themselves"),
    "src/data_client/ginlix_data/cn_source.py": (1, '"LangAlpha Data", a data service\'s own name'),
    "src/data_client/ginlix_data/mcp_client.py": (7, '"LangAlpha Data", a data service\'s own name'),
    "src/packs/finance/pack.py": (2, '"LangAlpha Data", a data service\'s own name'),
    "plugins/langalpha_market_data/options_mcp_server.py": (4, '"LangAlpha Data", a data service\'s own name'),
    "plugins/langalpha_market_data/price_data_mcp_server.py": (2, '"LangAlpha Data", a data service\'s own name'),
    "src/harness/core/sandbox/browser_runtime/desktop_host.py": (2, "DevTools methods the desktop app answers by these names"),
    "src/harness/core/sandbox/providers/local.py": (1, "the ~/LangAlpha folder, stored as a computer's root"),
    "src/llms/manifest/providers.json": (3, "a User-Agent the vendor may allow-list"),
    "src/tools/web/inhouse/extractors/base.py": (1, "the crawler's User-Agent, which sites see and may filter on"),
}

#: Literals not yet read from the product, each waiting on the owner: skill
#: text and plugin authors change LangAlpha's shipped skill bytes, the identity
#: sentence is the agent's own slice, and the CLI is another binary. This
#: table only shrinks; a new literal reads ``get_product().name`` instead.
WAITING: dict[str, int] = {
    # The agent's first sentence.
    "src/harness/agent/prompts/templates/system.md.j2": 1,
    # The dashboard-page skill's description, which mirrors its SKILL.md.
    "src/packs/finance/skills.py": 2,
    # Plugin authors and descriptions, shown on the Plugins page.
    "plugins/alternative_data/plugin.json": 1,
    "plugins/firecrawl/plugin.json": 1,
    "plugins/langalpha_deliverables/plugin.json": 1,
    "plugins/langalpha_market_data/plugin.json": 2,
    "plugins/langalpha_research/plugin.json": 1,
    "plugins/langalpha_service/plugin.json": 1,
    "plugins/yfinance/plugin.json": 1,
    # Skill text, and the scripts skills run.
    "plugins/alternative_data/skills/x-api/TROUBLESHOOTING.md": 1,
    "plugins/langalpha_deliverables/skills/dashboard-page/SKILL.md": 10,
    "plugins/langalpha_deliverables/skills/dashboard-page/references/dashboard-kit.md": 9,
    "plugins/langalpha_deliverables/skills/dashboard-page/references/kit.js": 12,
    "plugins/langalpha_deliverables/skills/docx/SKILL.md": 2,
    "plugins/langalpha_deliverables/skills/docx/scripts/comments.py": 2,
    "plugins/langalpha_deliverables/skills/docx/scripts/redline.py": 1,
    "plugins/langalpha_deliverables/skills/interactive-dashboard/SKILL.md": 5,
    "plugins/langalpha_deliverables/skills/pdf/SKILL.md": 1,
    "plugins/langalpha_deliverables/skills/xlsx/SKILL.md": 5,
    "plugins/langalpha_service/skills/langalpha-doc/SKILL.md": 1,
    "plugins/langalpha_service/skills/langalpha-doc/references/plugins.md": 1,
    # The la CLI.
    "cli/src/commands/command.ts": 1,
    "cli/src/commands/computers.ts": 1,
    "cli/src/commands/models.ts": 1,
    "cli/src/commands/threads.ts": 1,
    "cli/src/http.ts": 1,
    "cli/src/login.ts": 1,
    "cli/src/main.ts": 1,
    "cli/src/turn.ts": 1,
}

# The name as a word: ``LangAlphaHelper_`` and ``goToLangAlpha`` are identifiers.
NAME = re.compile(r"(?<![A-Za-z0-9_])LangAlpha(?![A-Za-z0-9_])")
SKIPPED_DIRS = frozenset({"node_modules", "__pycache__", "dist", ".venv"})
TEST_CODE = re.compile(r"(^|/)(__tests__|tests?)/|(^|/)test_[^/]*\.py$|\.test\.[jt]sx?$")
HASH_COMMENTED = frozenset({".sh", ".pl"})


def _python_literals(text: str) -> list[str]:
    tree = ast.parse(text)
    prose = {
        id(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)
    }
    return [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in prose
    ]


def _count(path: Path) -> int:
    try:
        text = path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        return 0
    if path.suffix == ".py":
        return sum(len(NAME.findall(s)) for s in _python_literals(text))
    if path.suffix in HASH_COMMENTED:
        text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
    return len(NAME.findall(text))


def _found() -> dict[str, int]:
    found: dict[str, int] = {}
    for top in SCOPE:
        for path in sorted((ROOT / top).rglob("*")):
            if not path.is_file() or SKIPPED_DIRS.intersection(path.parts):
                continue
            rel = path.relative_to(ROOT).as_posix()
            if TEST_CODE.search(rel):
                continue
            count = _count(path)
            if count:
                found[rel] = count
    return found


def test_a_file_is_kept_or_waiting_not_both():
    assert set(KEEPS) & set(WAITING) == set()


def test_the_name_is_only_the_literals_listed_at_the_counts_listed():
    found = _found()

    def listed(file: str) -> int:
        return KEEPS[file][0] if file in KEEPS else WAITING.get(file, 0)

    every = set(found) | set(KEEPS) | set(WAITING)
    added = sorted(
        f"{file}: {found.get(file, 0)} (listed {listed(file)})"
        for file in every
        if found.get(file, 0) > listed(file)
    )
    removed = sorted(
        f"{file}: {found.get(file, 0)} (listed {listed(file)})"
        for file in every
        if found.get(file, 0) < listed(file)
    )
    assert added == [], "new LangAlpha literals: read get_product().name from src.config.product"
    assert removed == [], "rows to lower or delete"
