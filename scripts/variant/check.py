#!/usr/bin/env python3
"""Two git checks a product variant runs on itself against the base it is built on.

``base-touch`` lists the base files a variant changed; ``commits`` lists the
commits that mix base files with the variant's own. Both compare against the
merge base of the base ref and HEAD, so a base that moved on since the variant
branched does not read as the variant's changes. Standard library only, so a
variant repository that pins the base can run it without installing anything.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import subprocess
import sys
from pathlib import Path
from typing import Iterable, Sequence

DEFAULT_PACK_ROOTS = ("src/packs", "web/src/packs")
# Folders directly under a web pack root that belong to the base, not to a pack.
BASE_FOLDERS_IN_PACK_ROOT = ("slots", "__tests__")
PACK_TESTS_ROOT = "tests/unit/packs"


class GitError(RuntimeError):
    pass


def _norm(path: str) -> str:
    return path.strip().strip("/")


def _matches(path: str, globs: Iterable[str]) -> str | None:
    """The first glob that matches ``path``, or None."""
    for glob in globs:
        if fnmatch.fnmatch(path, glob):
            return glob
    return None


def classify(
    path: str,
    base_pack_dirs: set[str],
    own_globs: Sequence[str] = (),
    pack_roots: Sequence[str] = DEFAULT_PACK_ROOTS,
) -> str:
    """``"own"`` or ``"base"`` for one repo-relative path.

    ``base_pack_dirs`` holds the folders that exist at the base directly under
    each pack root and under ``tests/unit/packs``, as ``<root>/<name>``. A pack
    or a pack's tests are owned when the folder is not among them. A root
    nested in another is matched first, so its packs are its own.
    """
    if _matches(path, own_globs) is not None:
        return "own"
    for root in sorted((_norm(r) for r in pack_roots), key=len, reverse=True):
        prefix = root + "/"
        if not path.startswith(prefix):
            continue
        name, sep, _rest = path[len(prefix) :].partition("/")
        if not sep or not name:
            return "base"
        if name in BASE_FOLDERS_IN_PACK_ROOT and root == "web/src/packs":
            return "base"
        return "base" if f"{root}/{name}" in base_pack_dirs else "own"
    tests_prefix = PACK_TESTS_ROOT + "/"
    if path.startswith(tests_prefix):
        name, sep, _rest = path[len(tests_prefix) :].partition("/")
        if sep and name and name != "__pycache__" and f"{PACK_TESTS_ROOT}/{name}" not in base_pack_dirs:
            return "own"
    return "base"


def _git(args: Sequence[str], repo: str) -> str:
    proc = subprocess.run(
        ["git", "-C", repo, *args], capture_output=True, text=True, check=False
    )
    if proc.returncode != 0:
        raise GitError(f"git {' '.join(args)}: {proc.stderr.strip()}")
    return proc.stdout


def base_pack_dirs(base: str, pack_roots: Sequence[str], repo: str) -> set[str]:
    """The folders directly under each pack root and under the pack tests'
    root at ``base``."""
    found: set[str] = set()
    for root in (*pack_roots, PACK_TESTS_ROOT):
        root = _norm(root)
        try:
            out = _git(["ls-tree", "-d", "--name-only", "-z", base, f"{root}/"], repo)
        except GitError:
            continue
        found.update(p for p in out.split("\0") if p)
    return found


def _parse_name_status(out: str) -> list[str]:
    """Every path in a ``--name-status -z`` listing; both sides of a rename."""
    tokens = [t for t in out.split("\0") if t]
    paths: list[str] = []
    i = 0
    while i < len(tokens):
        status = tokens[i]
        width = 2 if status[0] in "RC" else 1
        paths.extend(tokens[i + 1 : i + 1 + width])
        i += 1 + width
    return paths


def merge_base(base: str, repo: str) -> str:
    """The commit HEAD branched from ``base`` at.

    A shallow clone may lack it, or hold a commit of the range with its
    parents cut off, which would read as adding every file it has; both are
    refused rather than reported as the variant's changes.
    """
    try:
        _git(["rev-parse", "--verify", "--quiet", f"{base}^{{commit}}"], repo)
    except GitError:
        raise GitError(f"git knows no commit {base!r}") from None
    shallow = _git(["rev-parse", "--is-shallow-repository"], repo).strip() == "true"
    deepen = "fetch more history (git fetch --unshallow, or --deepen=<n>) and run it again"
    try:
        found = _git(["merge-base", base, "HEAD"], repo).strip()
    except GitError:
        if shallow:
            raise GitError(
                f"this clone is shallow and holds no commit that both {base} and HEAD descend from; {deepen}"
            ) from None
        raise GitError(f"{base} and HEAD share no history") from None
    if shallow:
        # The commits git holds without their parents, one per line.
        listed = Path(repo) / _git(["rev-parse", "--git-path", "shallow"], repo).strip()
        boundaries = set(listed.read_text().split()) if listed.is_file() else set()
        if boundaries & set(_git(["rev-list", f"{found}..HEAD"], repo).split()):
            raise GitError(
                f"this clone is shallow and cuts off history between {found[:10]} and HEAD; {deepen}"
            )
    return found


def changed_paths(base: str, repo: str) -> list[str]:
    out = _git(["diff", "--name-status", "-M", "-z", base, "HEAD"], repo)
    return sorted(set(_parse_name_status(out)))


def commit_paths(sha: str, repo: str) -> list[str]:
    out = _git(
        [
            "diff-tree",
            "--root",
            "--no-commit-id",
            "-r",
            "-M",
            "--name-status",
            "-z",
            sha,
        ],
        repo,
    )
    return sorted(set(_parse_name_status(out)))


def _split_base(
    paths: Iterable[str], allow: Sequence[str]
) -> tuple[list[str], dict[str, list[str]]]:
    """Base paths that are not allowed, and the allowed ones keyed by glob."""
    blocked: list[str] = []
    allowed: dict[str, list[str]] = {}
    for p in paths:
        glob = _matches(p, allow)
        if glob is None:
            blocked.append(p)
        else:
            allowed.setdefault(glob, []).append(p)
    return blocked, allowed


def base_touch(args: argparse.Namespace) -> tuple[dict, int]:
    fork = merge_base(args.base, args.repo)
    dirs = base_pack_dirs(fork, args.pack_root, args.repo)
    base_paths = [
        p
        for p in changed_paths(fork, args.repo)
        if classify(p, dirs, args.own, args.pack_root) == "base"
    ]
    blocked, allowed = _split_base(base_paths, args.allow)
    result = {
        "command": "base-touch",
        "base": args.base,
        "merge_base": fork,
        "touched": blocked,
        "allowed": allowed,
        "ok": not blocked,
    }
    return result, 0 if not blocked else 1


def commits(args: argparse.Namespace) -> tuple[dict, int]:
    fork = merge_base(args.base, args.repo)
    dirs = base_pack_dirs(fork, args.pack_root, args.repo)
    shas = _git(
        ["rev-list", "--no-merges", "--reverse", f"{fork}..HEAD"], args.repo
    ).split()
    mixed, allowed_mixed = [], []
    for sha in shas:
        paths = commit_paths(sha, args.repo)
        own = [p for p in paths if classify(p, dirs, args.own, args.pack_root) == "own"]
        base = [p for p in paths if p not in set(own)]
        if not own or not base:
            continue
        subject = _git(["log", "-1", "--format=%s", sha], args.repo).strip()
        blocked, allowed = _split_base(base, args.allow)
        entry = {"commit": sha, "subject": subject, "own": own}
        if blocked:
            mixed.append({**entry, "base": blocked, "allowed": allowed})
        else:
            allowed_mixed.append({**entry, "allowed": allowed})
    result = {
        "command": "commits",
        "base": args.base,
        "merge_base": fork,
        "checked": len(shas),
        "mixed": mixed,
        "allowed_only": allowed_mixed,
        "ok": not mixed,
    }
    return result, 0 if not mixed else 1


def render_base_touch(r: dict) -> str:
    lines: list[str] = []
    if r["touched"]:
        lines.append("Base paths changed:")
        lines += [f"  {p}" for p in r["touched"]]
    for glob, paths in r["allowed"].items():
        lines.append(f"Allowed by --allow {glob}:")
        lines += [f"  {p}" for p in paths]
    n_allowed = sum(len(v) for v in r["allowed"].values())
    lines.append(
        f"base-touch: {len(r['touched'])} base path(s) changed, "
        f"{n_allowed} allowed, against {r['base']} at its merge base {r['merge_base'][:10]}: "
        f"{'ok' if r['ok'] else 'FAIL'}"
    )
    return "\n".join(lines)


def render_commits(r: dict) -> str:
    lines: list[str] = []
    for c in r["mixed"]:
        lines.append(f"{c['commit'][:10]} {c['subject']}")
        lines.append("  base:")
        lines += [f"    {p}" for p in c["base"]]
        lines.append("  own:")
        lines += [f"    {p}" for p in c["own"]]
    for c in r["allowed_only"]:
        lines.append(f"{c['commit'][:10]} {c['subject']} (base paths all allowed)")
        for glob, paths in c["allowed"].items():
            lines.append(f"  allowed by --allow {glob}:")
            lines += [f"    {p}" for p in paths]
        lines.append("  own:")
        lines += [f"    {p}" for p in c["own"]]
    lines.append(
        f"commits: {len(r['mixed'])} mixed, {len(r['allowed_only'])} mixed only "
        f"through allowed paths, of {r['checked']} commit(s) since {r['base']} "
        f"at its merge base {r['merge_base'][:10]}: {'ok' if r['ok'] else 'FAIL'}"
    )
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.strip().splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name, helptext in (
        ("base-touch", "list base paths that differ between the base and HEAD"),
        ("commits", "list commits that touch both base and own paths"),
    ):
        p = sub.add_parser(name, help=helptext)
        p.add_argument("--base", required=True, help="git ref of the base")
        p.add_argument(
            "--pack-root",
            action="append",
            default=[],
            metavar="DIR",
            help="another folder holding <name>/ packs (repeatable)",
        )
        p.add_argument(
            "--own",
            action="append",
            default=[],
            metavar="GLOB",
            help="a path the variant owns outside its pack folders, such as its composition dump "
            "or a plugin bundle under plugins/ (repeatable)",
        )
        p.add_argument(
            "--allow",
            action="append",
            default=[],
            metavar="GLOB",
            help="a base path allowed to differ, such as config.yaml (repeatable)",
        )
        p.add_argument("--json", action="store_true", help="print one JSON object")
        p.add_argument("--repo", default=".", help="repository to check (default: .)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    args.pack_root = [*DEFAULT_PACK_ROOTS, *(_norm(r) for r in args.pack_root)]
    run, render = (
        (base_touch, render_base_touch)
        if args.command == "base-touch"
        else (commits, render_commits)
    )
    try:
        result, code = run(args)
    except GitError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2) if args.json else render(result))
    return code


if __name__ == "__main__":
    sys.exit(main())
