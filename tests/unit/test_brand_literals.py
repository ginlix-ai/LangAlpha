"""The product's name in backend source, the twin of the web's
``brandLiterals.test.ts``.

A deployment names its product in ``config.yaml`` (``src/config/product.py``),
so a string that shows the name to a person, or sends it to a third party as
ours, reads ``get_product().name``. Every ``LangAlpha`` left under ``src/``,
``plugins/``, ``cli/src/`` and ``examples/packs/`` is listed below by file,
a kept one by its exact line and one waiting by its count, compared both
ways, so a new one fails and one taken out has to come off its row.

In Python only string literals count: comments, docstrings and other bare
string statements are prose for developers and are not read. A function's
docstring counts where someone else reads it: a decorated function's (a tool,
an MCP tool, a route's API description) and every function's in ``src/tools/``
and an MCP server module. A whole-line ``#`` comment in a shell or Perl script
is prose too. Every other file counts every occurrence.
Only files git tracks are read, so build output on disk is not.
"""

from __future__ import annotations

import ast
import re
import subprocess
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCOPE = ("src", "plugins", "cli/src", "examples/packs", "packs")

_DATA_SERVICE = '"LangAlpha Data", a data service\'s own name'
_NOT_CONFIGURED = "{} data needs LangAlpha Data, which is not configured on this deployment."

#: Spellings that never follow the product's name, each with why: every line
#: holding the name (of a string literal, in Python), stripped, once per time it
#: says the name.
KEEPS: dict[str, tuple[tuple[str, ...], str]] = {
    "src/config/product.py": (
        ("LangAlpha", "You are LangAlpha Agent, created by Ginlix AI."),
        "the default name and first sentence themselves",
    ),
    "src/data_client/langalpha_data/cn_source.py": (("LangAlpha Data served",), _DATA_SERVICE),
    "src/data_client/langalpha_data/mcp_client.py": (
        (
            "LangAlpha Data client not initialized",
            "LangAlpha Data client not configured",
            *[_NOT_CONFIGURED.format("Options")] * 3,
            _NOT_CONFIGURED.format("Short"),
            "LangAlpha Data error (",
            "LangAlpha Data fetch failed for %s",
        ),
        _DATA_SERVICE,
    ),
    "src/packs/finance/pack.py": (
        (
            "The shared upstream sockets to LangAlpha Data.",
            "LangAlpha Data WS proxy disabled (LANGALPHA_DATA_URL not set)",
            "LangAlpha Data WS proxy enabled",
        ),
        _DATA_SERVICE,
    ),
    "plugins/langalpha_market_data/options_mcp_server.py": (
        (
            "LangAlpha Data request failed",
            *[_NOT_CONFIGURED.format("Options")] * 3,
            "Contract error envelope from a LangAlpha Data client error dict.",
        ),
        _DATA_SERVICE,
    ),
    "plugins/langalpha_market_data/price_data_mcp_server.py": (
        (
            _NOT_CONFIGURED.format("Short"),
            "LangAlpha Data request failed",
            "Fetch stock OHLCV: LangAlpha Data (CN daily, then US) → FMP fallback (global).",
            "Bars from LangAlpha Data's US tier, else FMP, in the shape of ``_fetch_stock_bars``.",
            "LangAlpha Data refused the credential for %s: %s",
            "LangAlpha Data CN daily unavailable for %s: %s",
            "LangAlpha Data CN daily failed for %s",
        ),
        _DATA_SERVICE,
    ),
    "plugins/langalpha_market_data/fundamentals_mcp_server.py": (
        (
            "CN fundamentals (vendor: Tushare) served by LangAlpha Data, for CN symbols.",
            "and a configured LangAlpha Data, envelope a tushare hit with",
            "LangAlpha Data %s unavailable for %s: %s",
            "LangAlpha Data %s failed for %s",
        ),
        _DATA_SERVICE,
    ),
    "src/data_client/langalpha_data/data_source.py": (
        (
            "LangAlpha Data requires from/to — supply sensible defaults.",
            "Normalize a LangAlpha Data bar to the standard OHLCV shape.",
            "Normalize a LangAlpha Data snapshot to the unified snapshot shape.",
        ),
        _DATA_SERVICE,
    ),
    "src/data_client/langalpha_data/market_intel_source.py": (
        ("A LangAlpha Data movers row as a :class:`MoverRow`.",),
        _DATA_SERVICE,
    ),
    "src/data_client/langalpha_data/sec_filings.py": (
        (
            "Warns once per skew when LangAlpha Data holds what under another engine or edgartools version than this process,",
            "LangAlpha Data holds %s under %s, not %s: its engine differs from this process's, so these reads miss and are computed here",
        ),
        _DATA_SERVICE,
    ),
    "src/data_client/langalpha_data/v2_routes.py": (
        ("LangAlpha Data returned a non-JSON response (",),
        _DATA_SERVICE,
    ),
    "src/tools/market_data/company.py": (
        ("session (LangAlpha Data's US rows) is labeled, and only when that session",),
        _DATA_SERVICE,
    ),
    "src/tools/sec/edgar.py": (
        (
            "store(), and LangAlpha Data's parsed filings behind it when LangAlpha Data is configured. cik names the filer of the",
            "store(), and LangAlpha Data's parsed filings behind it when LangAlpha Data is configured. cik names the filer of the",
            "filings read through it, which LangAlpha Data's parsed reads take.",
            "The company with its fiscal labels and filing calendar, all asked of LangAlpha Data at once. Labels and a",
            "company facts (LangAlpha Data's, else EDGAR's).",
        ),
        _DATA_SERVICE,
    ),
    "src/tools/sec/indexed.py": (
        (
            "LangAlpha Data was found unreachable earlier in this call.",
            "One tool call: after a read finds LangAlpha Data unreachable, the reads after it inside the scope skip it.",
            "fn over LangAlpha Data, or None when it is not configured, is unreachable in this call, does not have it, answers",
            "The filer's fiscal labels, when LangAlpha Data computed them with this process's engine.",
            "The filer's fiscal labels, computed here from LangAlpha Data's company facts.",
            "sec_filing: could not read %s from LangAlpha Data",
        ),
        _DATA_SERVICE,
    ),
    "src/harness/core/sandbox/browser_runtime/desktop_host.py": (
        ("LangAlpha.setChoices", "LangAlpha.eraseSignins"),
        "DevTools methods the desktop app answers by these names",
    ),
    "src/harness/core/sandbox/providers/local.py": (
        ("``~/LangAlpha``, or the next numbered one a computer could take.", "LangAlpha"),
        "the ~/LangAlpha folder, stored as a computer's root",
    ),
    "src/llms/manifest/providers.json": (
        ('"User-Agent": "LangAlpha/1.0"',) * 3,
        "a User-Agent the vendor may allow-list",
    ),
    "src/tools/web/inhouse/extractors/base.py": (
        ("Mozilla/5.0 (compatible; LangAlpha/1.0)",),
        "the crawler's User-Agent, which sites see and may filter on",
    ),
}

#: Literals not yet read from the product, each waiting on the owner: skill
#: text and plugin authors change LangAlpha's shipped skill bytes, a route's
#: docstring is its published API description, and the CLI is another binary.
#: This table only shrinks; a new literal reads ``get_product().name`` instead.
WAITING: dict[str, int] = {
    # The dashboard-page skill's description, which mirrors its SKILL.md.
    "src/packs/finance/skills.py": 2,
    # Plugin authors and descriptions, shown on the Plugins page. The
    # lower-case langalpha.ai homepage and author URLs beside them wait on
    # the same decision.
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
    "plugins/langalpha_deliverables/skills/xlsx/SKILL.md": 5,
    "plugins/langalpha_service/skills/langalpha-doc/SKILL.md": 1,
    "plugins/langalpha_service/skills/langalpha-doc/references/plugins.md": 1,
    # Route docstrings, which are the API's published descriptions.
    "src/server/app/computers.py": 1,
    "src/server/app/computers_ssh.py": 1,
    # The la CLI.
    "cli/src/commands/command.ts": 1,
    "cli/src/commands/computers.ts": 1,
    "cli/src/commands/models.ts": 1,
    "cli/src/commands/threads.ts": 1,
    "cli/src/help.ts": 1,
    "cli/src/http.ts": 1,
    "cli/src/login.ts": 1,
    "cli/src/turn.ts": 1,
}

# The name as a word: ``LangAlphaHelper_`` and ``goToLangAlpha`` are identifiers.
NAME = re.compile(r"(?<![A-Za-z0-9_])LangAlpha(?![A-Za-z0-9_])")
TEST_CODE = re.compile(r"(^|/)(__tests__|tests?)/|(^|/)test_[^/]*\.py$|\.test\.[jt]sx?$")
HASH_COMMENTED = frozenset({".sh", ".pl"})
#: Python files whose every function docstring someone other than a
#: developer reads: a tool's description, an MCP tool's.
READ_DOCSTRINGS = re.compile(r"^src/tools/|^plugins/.*_mcp_server\.py$")


def _python_literals(text: str, rel: str) -> list[str]:
    tree = ast.parse(text)
    read = set()
    for node in ast.walk(tree):
        if (
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and (node.decorator_list or READ_DOCSTRINGS.search(rel))
            and node.body
            and isinstance(first := node.body[0], ast.Expr)
            and isinstance(first.value, ast.Constant)
        ):
            read.add(id(first.value))
    prose = {
        id(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant) and id(node.value) not in read
    }
    return [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in prose
    ]


def _carriers(path: Path, rel: str) -> list[str]:
    """Each line holding the name, of a string literal in Python and of the
    file elsewhere, stripped, once per time it says it."""
    try:
        text = path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        return []
    if path.suffix == ".py":
        lines = [line for literal in _python_literals(text, rel) for line in literal.splitlines()]
    else:
        lines = text.splitlines()
        if path.suffix in HASH_COMMENTED:
            lines = [line for line in lines if not line.lstrip().startswith("#")]
    return [line.strip() for line in lines for _ in NAME.findall(line)]


def _found() -> dict[str, list[str]]:
    tracked = subprocess.run(
        ["git", "ls-files", "-z", "--", *SCOPE],
        cwd=ROOT, capture_output=True, check=True, text=True,
    ).stdout.split("\0")
    found: dict[str, list[str]] = {}
    for rel in sorted(filter(None, tracked)):
        path = ROOT / rel
        if TEST_CODE.search(rel) or not path.is_file():
            continue
        if carriers := _carriers(path, rel):
            found[rel] = carriers
    return found


def test_a_file_is_kept_or_waiting_not_both():
    assert set(KEEPS) & set(WAITING) == set()


def test_the_name_is_only_the_literals_listed_at_the_counts_listed():
    found = _found()

    def listed(file: str) -> Counter[str]:
        return Counter(KEEPS[file][0]) if file in KEEPS else Counter()

    waiting = sorted(
        f"{file}: {len(found.get(file, []))} (listed {WAITING[file]})"
        for file in WAITING
        if len(found.get(file, [])) != WAITING[file]
    )
    added = sorted(
        f"{file}: {literal!r}"
        for file in set(found) - set(WAITING)
        for literal in Counter(found[file]) - listed(file)
    )
    removed = sorted(
        f"{file}: {literal!r}"
        for file in KEEPS
        for literal in listed(file) - Counter(found.get(file, []))
    )
    assert added == [], "new LangAlpha literals: read get_product().name from src.config.product"
    assert removed == [], "kept literals no longer there: take them off KEEPS"
    assert waiting == [], "a WAITING count moved: a new literal reads get_product().name, one taken out comes off"
