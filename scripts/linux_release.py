"""Build on the target Linux architecture. See helper/linux.md."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path


def recipe(arch: str) -> dict:
    root = Path(__file__).resolve().parents[1]
    sys.path[:0] = [str(root), str(root / "src")]
    from harness.core.sandbox.providers import _ssh_bootstrap as b

    units = json.loads(
        (root / "src/harness/core/sandbox/toolset_runtime/units.json").read_text()
    )
    platform_key = "linux-x64" if arch == "x86_64" else "linux-arm64"
    browser = {
        u["name"]: u["platforms"][platform_key]
        for u in units["units"]
        if u["name"] in {"agent-browser", "pyav"} and platform_key in u["platforms"]
    }
    target = f"{arch}-unknown-linux-musl"
    return {
        "arch": arch,
        "browser": browser,
        "recipe": b.recipe_hash(),
        "minimal_recipe": b.recipe_hash(b.MINIMAL_GROUPS),
        "python": b.PYTHON_VERSION,
        "packages": list(b._PACKAGES),
        "minimal": list(b.MINIMAL_PACKAGES),
        "options": {
            key: list(b.package_requirements(b.MINIMAL_GROUPS | {key})) for key in b.LINUX_OPTIONS
        },
        "uv": [
            f"https://github.com/astral-sh/uv/releases/download/{b.UV_VERSION}/uv-{target}.tar.gz",
            b._UV_SHA256[target],
        ],
        "rg": [
            f"https://github.com/BurntSushi/ripgrep/releases/download/{b.RIPGREP_VERSION}/ripgrep-{b.RIPGREP_VERSION}-{target}.tar.gz",
            b._RIPGREP_SHA256[target],
        ],
    }


def sha(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def archive(out: Path, files: dict[str, Path]) -> str:
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        path = Path(tmp) / "release.tar.gz"
        with tarfile.open(path, "w:gz", compresslevel=1) as tar:
            for name, source in files.items():
                tar.add(source, arcname=name)
        digest = sha(path)
        path.replace(out / f"{digest}.tar.gz")
        return digest


def wheel_imports(wheel: Path) -> set[str]:
    """Read installed modules without importing target binaries."""
    names = set()
    with zipfile.ZipFile(wheel) as archive:
        for entry in archive.namelist():
            parts = entry.split("/")
            if (
                len(parts) > 2
                and parts[0].endswith(".data")
                and parts[1] in {"purelib", "platlib"}
            ):
                parts = parts[2:]
            if not parts[-1].endswith((".py", ".so", ".pyc")):
                continue
            name = parts[0] if len(parts) > 1 else parts[0].split(".")[0]
            if name.isidentifier() and name not in {
                "test",
                "tests",
                "examples",
                "__pycache__",
            }:
                names.add(name)
    return names


def resolve_options(work: Path, options: dict, pip: list) -> dict:
    """Store wheel names only. Their hashes and sizes already ship in the release."""
    resolved = {}
    for key, packages in options.items():
        directory = work / key
        subprocess.run(
            [
                *pip,
                "wheel",
                "--no-index",
                "--find-links",
                work / "wheels",
                "--wheel-dir",
                directory,
                *packages,
            ],
            check=True,
        )
        resolved[key] = sorted(
            w.name
            for w in directory.glob("*.whl")
            if not (work / "minimal" / w.name).exists()
        )
    return resolved


def package_runtime(out: Path, work: Path, python_dir: Path, spec: dict) -> dict:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src/config"))
    from ssh_wheels import wheel_identity

    # Two wheel packs keep a normal install to a handful of requests. Individual
    # wheels let a login with a partial local set fetch only the missing bytes.
    manifest = {
        "recipe": spec["recipe"],
        "minimal_recipe": spec["minimal_recipe"],
        "tools": archive(out, {"uv.tgz": work / "uv.tgz", "rg.tgz": work / "rg.tgz"}),
        "python": archive(out, {"python/" + python_dir.name: python_dir}),
        "wheels": {},
        "identities": {},
    }
    packs = {"minimal": {}, "extra": {}}
    imports = {part: set() for part in packs}
    for wheel in sorted((work / "wheels").glob("*.whl")):
        part = "minimal" if (work / "minimal" / wheel.name).is_file() else "extra"
        imports[part].update(wheel_imports(wheel))
        packs[part]["wheels/" + wheel.name] = wheel
        digest = sha(wheel)
        manifest["wheels"].setdefault(part, {})[wheel.name] = digest
        if identity := wheel_identity(wheel):
            manifest["identities"][digest] = identity
        shutil.copyfile(wheel, out / f"{digest}.whl")
    manifest["full_only_imports"] = sorted(imports["extra"] - imports["minimal"])
    for part, paths in packs.items():
        if not paths:
            raise ValueError(f"Empty {part} wheel pack")
        manifest[part] = archive(out, paths)
    manifest["sizes"] = {
        path.stem.split(".")[0]: path.stat().st_size
        for path in out.iterdir()
        if path.name.endswith((".whl", ".tar.gz"))
    }
    return manifest


def package_browser(out: Path, spec: dict) -> dict[str, str]:
    """Keep the optional browser off the Python installation path."""
    result = {}
    for name, release in spec["browser"].items():
        digest = release["sha256"]
        suffix = ".whl" if name == "pyav" else ".bin"
        with tempfile.TemporaryDirectory(dir=out) as tmp:
            path = Path(tmp) / "download"
            subprocess.run(
                ["curl", "-fsSL", "--retry", "3", "-o", str(path), release["url"]],
                check=True,
            )
            if sha(path) != digest:
                raise ValueError(f"Wrong digest for {name}")
            path.replace(out / (digest + suffix))
        result[name] = digest
    return result


def build(spec: dict, helper: Path, sftp: Path, out: Path, work: Path) -> None:
    arch = platform.machine()
    if platform.system() != "Linux" or spec["arch"] != arch:
        raise SystemExit("Use a native Linux builder matching the target")
    out.mkdir(parents=True, exist_ok=True)
    run = subprocess.check_call
    for name in ["uv", "rg"]:
        url, digest = spec[name]
        path = work / f"{name}.tgz"
        run(["curl", "-fsSL", "--retry", "3", url, "-o", path])
        if sha(path) != digest:
            raise SystemExit(f"{name} checksum mismatch")
    run(["tar", "xf", work / "uv.tgz", "--strip-components=1", "-C", work])
    run(
        [work / "uv", "python", "install", "--no-bin", spec["python"]],
        env={**os.environ, "UV_PYTHON_INSTALL_DIR": str(work / "python")},
    )
    (python_dir,) = [
        p for p in (work / "python").glob("cpython-*") if not p.is_symlink()
    ]
    wheels = work / "wheels"
    run(
        [
            work / "uv",
            "tool",
            "run",
            "--python",
            python_dir / "bin/python3",
            "pip",
            "wheel",
            "--wheel-dir",
            wheels,
            "pip",
            "setuptools",
            "wheel",
            *spec["packages"],
        ]
    )
    # Resolve against the exact wheels already selected for Full, offline.
    minimal = work / "minimal"
    run(
        [
            work / "uv",
            "tool",
            "run",
            "--offline",
            "--python",
            python_dir / "bin/python3",
            "pip",
            "wheel",
            "--no-index",
            "--find-links",
            wheels,
            "--wheel-dir",
            minimal,
            "pip",
            "setuptools",
            "wheel",
            *spec["minimal"],
        ]
    )
    manifest = package_runtime(out, work, python_dir, spec)
    manifest["options"] = resolve_options(
        work,
        spec["options"],
        [
            work / "uv",
            "tool",
            "run",
            "--offline",
            "--python",
            python_dir / "bin/python3",
            "pip",
        ],
    )
    if set().union(*manifest["options"].values()) != manifest["wheels"]["extra"].keys():
        raise ValueError("The optional package groups do not cover Full")
    binary = archive(
        out,
        {
            "langalpha-helper": helper,
            "langalpha-sftp-server": sftp / "sftp-server",
            "OpenSSH-COPYRIGHT": sftp / "copyright",
        },
    )
    manifest["helper"] = binary
    said = subprocess.check_output([helper.resolve(), "--version"], text=True)
    manifest["helper_version"] = said.split()[-1]
    manifest["browser"] = package_browser(out, spec)
    (out / f"linux-{arch}.json").write_text(json.dumps(manifest, indent=2) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--export", choices=["x86_64", "aarch64"])
    parser.add_argument("--spec", type=Path, default=Path("recipe.json"))
    parser.add_argument(
        "--helper", type=Path, default=Path("helper/target/release/langalpha-helper")
    )
    parser.add_argument("--sftp", type=Path, default=Path("dist/sftp"))
    parser.add_argument("--out", type=Path, default=Path("dist/linux"))
    args = parser.parse_args()
    if args.export:
        args.spec.write_text(json.dumps(recipe(args.export)))
    else:
        with tempfile.TemporaryDirectory() as temp:
            build(
                json.loads(args.spec.read_text()),
                args.helper,
                args.sftp,
                args.out,
                Path(temp),
            )


if __name__ == "__main__":
    main()
