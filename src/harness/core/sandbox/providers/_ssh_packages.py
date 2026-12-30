"""Linux release selection and the imports that verify each package group."""

import shlex
from dataclasses import dataclass

from src.config.ssh_release import RuntimeBundle, RuntimeOption
from ._ssh_python import PYTHON_SH

# The groups of the smallest split runtime. Its options add to them.
MINIMAL_GROUPS = frozenset({"minimal"})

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


# ``python_ok RUNTIME``: whether its own venv runs.
_PYTHON_OK_SH = """python_ok() {
  [ -s "$1/venv/bin/python" ] && "$1/venv/bin/python" -IB -c 'import sys, ssl, venv; sys.exit(sys.version_info[:2] != (3, 12) or sys.prefix == sys.base_prefix)' >/dev/null 2>&1
}
"""

# Damage no import shows: every file of the baseline's packages is read against
# the hash its wheel gave it. Python's own files come with none, so its sources
# are parsed and its extensions loaded. What the owner added is theirs.
_INTACT = {
    "python_intact": """
import importlib.util, sys, sysconfig
from pathlib import Path
lib = Path(sysconfig.get_path("stdlib"))
for source in lib.rglob("*.py"):
    parts = source.relative_to(lib).parts
    if not {"site-packages", "test", "tests", "lib2to3"} & set(parts):
        compile(source.read_bytes(), str(source), "exec", dont_inherit=True)
for ext in (lib / "lib-dynload").glob("*.so"):
    name = ext.name.partition(".")[0]
    if "test" not in name and name != "_tkinter":
        importlib.util.module_from_spec(importlib.util.spec_from_file_location(name, ext))
""",
    "packages_intact": """
import base64, hashlib, importlib.metadata, json, re, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
baseline = Path(sys.prefix).parent / ".baseline.json"
def key(name):
    return re.sub(r"[-_.]+", "-", name.lower())
ours = {key(p["name"]) for p in json.loads(baseline.read_bytes())} if baseline.is_file() else None
files = [f for d in importlib.metadata.distributions() if ours is None or key(d.name) in ours
         for f in d.files or () if f.hash and f.suffix != ".pyc"]
def same(f):
    data = f.locate().read_bytes()
    return base64.urlsafe_b64encode(hashlib.new(f.hash.mode, data).digest()).rstrip(b"=").decode() == f.hash.value
with ThreadPoolExecutor() as pool:
    sys.exit(not all(pool.map(same, files)))
""",
}
INTACT_SH = "".join(
    f"""{name}() {{ "$1/venv/bin/python" -IBW ignore -c {shlex.quote(check)} >/dev/null 2>&1; }}
"""
    for name, check in _INTACT.items()
)


def _works_sh(imports: list[str]) -> str:
    return f"""{_PYTHON_OK_SH}packages_ok() {{
  "$1/venv/bin/python" -IB -c '
import {", ".join(imports)}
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
works() {{ python_ok "$1" && tools_ok "$1" && packages_ok "$1"; }}
"""


def runtime_probe(*, minimal: bool, options=(), thorough: bool = True) -> str:
    """The same checks gate reuse, publication and the owner's health report."""
    return _works_sh(
        runtime_imports(minimal=minimal, options=options, thorough=thorough)
    ) + 'healthy() { works "$1"; }\n'


# Without a split release a start asks only for the shared Python. A venv its
# owner broke would be built again without their packages, so it is no reason
# to install today.
PYTHON_ONLY_PROBE = PYTHON_SH + 'healthy() { python_runs "$(shared_python "$1")"; }\n'


def start_probe(plan: RuntimeBundle | None) -> str:
    """Defines ``healthy RUNTIME``, what a start asks of the one it has."""
    if plan is None:
        return PYTHON_ONLY_PROBE
    groups = plan.groups or frozenset()
    return runtime_probe(minimal=bool(groups), options=groups - MINIMAL_GROUPS, thorough=False)


def new_probe(plan: RuntimeBundle | None, groups: frozenset[str] | None) -> str:
    """Defines ``works RUNTIME``, what a new one must pass to be switched to."""
    if plan is not None:
        return ""  # ``start_probe`` asks the same.
    imports = runtime_imports(minimal=False, thorough=False)
    if groups is not None:
        needs = {"docx": "documents", "playwright.sync_api": "browsing"}
        imports = [name for name in imports if needs.get(name, "core") in groups | {"core"}]
    return _works_sh(imports)
