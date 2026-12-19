"""Linux release selection and the imports that verify each package group."""

from dataclasses import dataclass
from src.config.ssh_release import RuntimeOption

# By distribution name, so a pin moved in DEFAULT_DEPENDENCIES stays in its
# group. Only the scrape server, its skill and browser code read the first; only
# the office skills the second. pandas reads Excel, so those two stay in core.
GROUP_DISTRIBUTIONS: dict[str, frozenset[str]] = {
    "browsing": frozenset(
        {
            "scrapling",
            "html-to-markdown",
            "trafilatura",
            "youtube-transcript-api",
            "playwright",
        }
    ),
    "documents": frozenset(
        {
            "python-docx",
            "pypdf",
            "defusedxml",
            "pdfplumber",
            "reportlab",
            "python-pptx",
            "ironcalc",
            "firecrawl-anydoc",
            "markitdown",
        }
    ),
}


@dataclass(frozen=True)
class PackageGroup:
    distributions: frozenset[str]
    imports: tuple[str, ...]


OPTIONS: dict[RuntimeOption, PackageGroup] = {
    "analysis": PackageGroup(
        frozenset(
            "pandas numpy scipy scikit-learn statsmodels matplotlib seaborn plotly fastapi tqdm tabulate".split()
        ),
        ("pandas", "numpy", "scipy", "sklearn", "matplotlib", "plotly"),
    ),
    "documents": PackageGroup(
        GROUP_DISTRIBUTIONS["documents"] | {"openpyxl", "xlrd"},
        ("openpyxl", "docx", "pypdf", "pptx"),
    ),
    "browsing": PackageGroup(
        GROUP_DISTRIBUTIONS["browsing"] | {"beautifulsoup4", "lxml"},
        ("playwright.sync_api", "scrapling"),
    ),
    "images": PackageGroup(
        frozenset({"pillow", "opencv-python-headless", "scikit-image"}),
        ("PIL", "cv2", "skimage"),
    ),
    "markets": PackageGroup(
        frozenset({"yfinance", "exchange-calendars", "edgartools"}),
        ("yfinance", "exchange_calendars", "edgar"),
    ),
}


def runtime_imports(*, minimal: bool, options=(), thorough: bool = True) -> list[str]:
    imports = ["mcp", "httpx", "requests", "yaml", "aiohttp", "tzdata"]
    if not minimal and thorough:
        options = OPTIONS.keys()
    for key in sorted(options):
        imports.extend(OPTIONS[key].imports)
    if not minimal and not thorough:
        imports.extend(("pandas", "docx", "playwright.sync_api"))
    return imports


def runtime_probe(*, minimal: bool, options=(), thorough: bool = True) -> str:
    """The same checks gate reuse, publication and the owner's health report."""
    imports = ", ".join(
        runtime_imports(minimal=minimal, options=options, thorough=thorough)
    )
    return f"""python_ok() {{
  "$1/venv/bin/python" -IB -c 'import sys, ssl, venv; sys.exit(sys.version_info[:2] != (3, 12) or sys.prefix == sys.base_prefix)' >/dev/null 2>&1
}}
packages_ok() {{
  "$1/venv/bin/python" -IB -c '
import {imports}
import importlib.metadata, json, re, sys
from pathlib import Path
baseline = Path(sys.prefix).parent / ".baseline.json"
if baseline.is_file():
    def key(name):
        return re.sub(r"[-_.]+", "-", name.lower())
    installed = {{key(p.name) for p in importlib.metadata.distributions() if p.name}}
    if any(key(p["name"]) not in installed for p in json.loads(baseline.read_bytes())):
        sys.exit(1)
' >/dev/null 2>&1
}}
tools_ok() {{
  "$1/bin/uv" --version >/dev/null 2>&1 &&
    "$1/bin/uvx" --version >/dev/null 2>&1 &&
    "$1/bin/rg" --version >/dev/null 2>&1
}}
healthy() {{ python_ok "$1" && tools_ok "$1" && packages_ok "$1"; }}
"""
