#!/usr/bin/env python3
"""Refuse a Cargo dependency whose path points outside this repository.

A dependency taken by path from a sibling checkout (`../subconscious`, `../commons`)
builds from whatever that checkout holds today. When the sibling publishes a new
version, this repository's Cargo.lock still records the old one, and every
`--locked` gate fails until someone refreshes it. A clone with no sibling checkout
can't build at all. The fleet rule is that published crates come from crates.io, and
anything unpublished is taken as a git dependency pinned to a full commit.

The question is put to Cargo, not to the manifests: `cargo metadata` resolves every
dependency, including `[patch]` entries, and a package it reports with no source is
one it took from a path. Each such package's manifest must sit inside this
repository. Reading Cargo.toml directly would have to repeat Cargo's own rules for
workspace inheritance, target tables and patches, and drift from them.

Before checking this repository, the probe checks a small planted workspace that
path-depends on a crate outside it, and it must refuse that. A check that can't
refuse a known violation proves nothing about a clean answer.

Exit 0 every path dependency resolves inside the repository.
Exit 1 a path dependency resolves outside it.
Exit 2 the check could not run, or could not refuse the planted violation; never success.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def path_packages(workspace: Path) -> tuple[int, list[tuple[str, Path]]]:
    """Count Cargo's path packages, and list those outside `workspace` as (name, manifest).

    Workspace members are path packages too, so a run that read the metadata at all
    counts at least one. The count is what tells an empty answer from a blind one.
    """
    result = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--locked"],
        cwd=workspace,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"cargo metadata failed in {workspace}:\n{result.stderr.strip()}")
    metadata = json.loads(result.stdout)
    root = workspace.resolve()
    checked = 0
    outside = []
    for package in metadata["packages"]:
        if package.get("source") is not None:
            continue
        checked += 1
        manifest = Path(package["manifest_path"]).resolve()
        if root not in manifest.parents:
            outside.append((package["name"], manifest))
    return checked, outside


def planted_violation_is_refused() -> bool:
    """Build a workspace that path-depends on a crate beside it, outside its root."""
    with tempfile.TemporaryDirectory(prefix="no-external-path-deps-") as scratch:
        base = Path(scratch)
        sibling = base / "sibling"
        repo = base / "repo"
        for crate, manifest in (
            (sibling, '[package]\nname = "sibling"\nversion = "0.1.0"\nedition = "2021"\n'),
            (
                repo,
                '[package]\nname = "planted"\nversion = "0.1.0"\nedition = "2021"\n\n'
                '[dependencies]\nsibling = { path = "../sibling" }\n',
            ),
        ):
            (crate / "src").mkdir(parents=True)
            (crate / "src" / "lib.rs").write_text("")
            (crate / "Cargo.toml").write_text(manifest)
        # `--locked` needs a lockfile; generate it without the network, since the
        # planted crates have no registry dependencies.
        subprocess.run(
            ["cargo", "generate-lockfile", "--offline"],
            cwd=repo,
            capture_output=True,
            check=True,
        )
        _, outside = path_packages(repo)
        return [name for name, _ in outside] == ["sibling"]


def main() -> int:
    try:
        if not planted_violation_is_refused():
            print("could not refuse a planted path dependency outside the repository", file=sys.stderr)
            return 2
        checked, outside = path_packages(ROOT)
    except (RuntimeError, subprocess.CalledProcessError, OSError, json.JSONDecodeError) as error:
        print(f"could not check path dependencies: {error}", file=sys.stderr)
        return 2
    if checked == 0:
        print("cargo metadata reported no path packages, not even the workspace members", file=sys.stderr)
        return 2
    if outside:
        for name, manifest in outside:
            print(f"refused: {name} resolves from {manifest}, outside {ROOT}")
        print("Take published crates from crates.io and unpublished ones as a git dependency pinned to a full commit.")
        return 1
    print(f"planted control refused; all {checked} path packages resolve inside the repository")
    return 0


if __name__ == "__main__":
    sys.exit(main())
