#!/usr/bin/env python3
"""Refuse a pinned dependency revision that a fresh clone would not receive.

A git revision pin resolves for as long as the object exists upstream. If that
history is rewritten the commit stops being reachable from any branch, and a
clone stops carrying it, but the failure does not arrive here: every machine
that already fetched the object keeps building from its cache. Local work stays
green, CI stays green, and the repository becomes unbuildable only for someone
cloning it for the first time. That population has no instrument pointed at it
and no way to report except by opening an issue, which is how the last one was
found, nineteen days after it broke.

So this asks the question no warm machine can answer: clone each upstream fresh
and check whether the pinned commit is reachable from its default branch. A
partial clone is enough, since reachability needs commits and trees but not
blobs.

It also compares the workflow's sibling checkout against the corresponding
Cargo.toml pin. Those are two copies of one fact, the workflow says in prose to
keep them together, and they drifted anyway the moment the first was corrected.
A comment cannot enforce agreement between two files; this can.

The subc crates come from crates.io rather than git, so no git pin ties the daemon
the integration tests build to the protocol this binary links. That commit lives
in `[workspace.metadata.subc-test-daemon]` instead. It tracks the production daemon
line, which runs this module's older-protocol crates against a newer daemon, and it
is held to two things: the workflow's subconscious checkout must name the same
commit, and the daemon source at that commit must be at least as new as every subc
crate that Cargo.lock resolves from the registry. For each such crate the daemon
tree must declare it, at a version no lower than the locked one. The second is
what catches a crate bump that left the daemon behind: the files would all still
agree with each other while the daemon under test spoke an older protocol than
the one this binary links.

Exit 0 all pins reachable, the two copies agree, and the daemon is new enough.
Exit 1 a pin is orphaned, the workflow drifted from Cargo.toml, or the test
       daemon is older than (or lacks) a linked subc crate.
Exit 2 the check could not run, which is never reported as success.
"""

from __future__ import annotations

import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CARGO = ROOT / "Cargo.toml"
WORKFLOW = ROOT / ".github" / "workflows" / "ci.yml"
LOCK = ROOT / "Cargo.lock"

PIN = re.compile(r'github\.com/cortexkit/([a-z-]+)\.git",\s*rev\s*=\s*"([0-9a-f]{7,40})"')
CHECKOUT_REF = re.compile(
    r"repository:\s*cortexkit/([a-z-]+)\s*\n\s*ref:\s*([0-9a-f]{40})", re.MULTILINE
)
TEST_DAEMON_TABLE = "[workspace.metadata.subc-test-daemon]"
TABLE_REPO = re.compile(r'^repository\s*=\s*"cortexkit/([a-z-]+)"\s*$', re.MULTILINE)
TABLE_REV = re.compile(r'^rev\s*=\s*"([0-9a-f]{40})"\s*$', re.MULTILINE)
LOCK_PACKAGE = re.compile(
    r'^\[\[package\]\]\nname = "([^"]+)"\nversion = "([^"]+)"\nsource = "registry\+',
    re.MULTILINE,
)
PACKAGE_VERSION = re.compile(r'^version\s*=\s*"([^"]+)"', re.MULTILINE)
NUMERIC_VERSION = re.compile(r"^\d+(\.\d+)*$")


def pinned_revisions(text: str) -> dict[str, set[str]]:
    """Every cortexkit revision pin in the manifest, grouped by repository."""
    found: dict[str, set[str]] = {}
    for repo, rev in PIN.findall(text):
        found.setdefault(repo, set()).add(rev)
    return found


def workflow_refs(text: str) -> dict[str, str]:
    """Sibling checkouts the workflow pins, which must track the manifest."""
    return {repo: rev for repo, rev in CHECKOUT_REF.findall(text)}


def test_daemon_pin(text: str) -> tuple[str, str] | None:
    """The (repository, commit) of the daemon the integration tests build, if declared.

    A table that is present but does not parse raises, so a typo cannot pass as a
    manifest that simply declares no daemon.
    """
    # Anchored to a line start: the table's name also appears inside comments.
    header = re.search(r"^" + re.escape(TEST_DAEMON_TABLE) + r"\s*$", text, re.MULTILINE)
    if header is None:
        return None
    body = text[header.end():]
    next_table = re.search(r"^\[", body, re.MULTILINE)
    if next_table:
        body = body[: next_table.start()]
    repo, rev = TABLE_REPO.search(body), TABLE_REV.search(body)
    if not repo or not rev:
        raise ValueError(f"{TEST_DAEMON_TABLE} needs repository and a 40-hex rev")
    return repo.group(1), rev.group(1)


def registry_subc_versions(lock_text: str) -> dict[str, str]:
    """Every subc crate Cargo.lock resolves from crates.io, with its version."""
    return {
        name: version
        for name, version in LOCK_PACKAGE.findall(lock_text)
        if name.startswith("subc-")
    }


def version_tuple(version: str) -> tuple[int, ...]:
    """A plain `X.Y.Z` version as integers, so `0.10.0` orders above `0.9.0`.

    Anything else (a pre-release or build suffix) raises: ordering those needs
    rules this check does not implement, and guessing could pass an older daemon.
    """
    if not NUMERIC_VERSION.match(version):
        raise ValueError(f"{version!r} is not a plain numeric version")
    return tuple(int(part) for part in version.split("."))


def daemon_version_failures(
    locked: dict[str, str], declared: dict[str, str | None], rev: str
) -> list[str]:
    """Every linked subc crate the test daemon at `rev` is not at least as new as.

    `declared` maps each crate name to the version the daemon tree declares, or None
    when the daemon tree has no such crate. A missing crate fails rather than being
    skipped: nothing would then show the daemon speaks that part of the protocol.
    """
    failures: list[str] = []
    for name, linked in sorted(locked.items()):
        at_daemon = declared.get(name)
        if at_daemon is None:
            failures.append(
                f"Cargo.lock links {name} {linked} but the test daemon at {rev[:8]} "
                f"has no crates/{name}, so nothing shows it speaks that crate's protocol"
            )
            continue
        try:
            older = version_tuple(at_daemon) < version_tuple(linked)
        except ValueError as error:
            failures.append(f"cannot order {name} {linked} against the test daemon's "
                            f"{at_daemon}: {error}")
            continue
        if older:
            failures.append(
                f"Cargo.lock links {name} {linked} but the test daemon at {rev[:8]} is "
                f"built from {name} {at_daemon}, so the tests would talk to an older "
                f"protocol than this binary speaks"
            )
    return failures


def daemon_crate_versions(
    clone: Path, rev: str, crates: list[str]
) -> dict[str, str | None] | None:
    """The version each named crate declares in the daemon source at `rev`.

    A crate the daemon tree has no `crates/<name>/Cargo.toml` for maps to None. The
    whole result is None when a manifest that is in the tree could not be read or
    declares no literal version, which is a failure to measure rather than a
    mismatch.
    """
    found: dict[str, str | None] = {}
    for name in crates:
        # The partial clone holds every tree, so whether the manifest exists is
        # answered locally and cannot be confused with a failed blob fetch below.
        listed = subprocess.run(
            ["git", "-C", str(clone), "ls-tree", "--name-only", rev,
             f"crates/{name}/Cargo.toml"],
            capture_output=True, text=True, timeout=600,
        )
        if listed.returncode != 0:
            print(f"    cannot list crates/{name} at {rev[:8]}: git exited "
                  f"{listed.returncode}")
            return None
        if not listed.stdout.strip():
            found[name] = None
            continue
        shown = subprocess.run(
            ["git", "-C", str(clone), "show", f"{rev}:crates/{name}/Cargo.toml"],
            capture_output=True, text=True, timeout=600,
        )
        if shown.returncode != 0:
            # The clone is partial, so this read fetches the blob over the network, and a
            # transient fetch failure looks the same as a missing file unless git's own
            # error is shown.
            reason = shown.stderr.strip().splitlines()[-1:] or ["no error output"]
            print(
                f"    cannot read crates/{name}/Cargo.toml at {rev[:8]}: "
                f"git exited {shown.returncode}: {reason[0]}"
            )
            return None
        version = PACKAGE_VERSION.search(shown.stdout)
        if not version:
            print(f"    crates/{name}/Cargo.toml at {rev[:8]} declares no literal version")
            return None
        found[name] = version.group(1)
    return found


def reachable_in_fresh_clone(repo: str, rev: str, workdir: Path) -> bool | None:
    """Whether a first-time clone of `repo` would carry `rev`.

    None means the question could not be asked at all, which the caller must
    keep distinct from an answer of no: an unreachable network and an orphaned
    commit both leave us without the object, and only one of them is a defect.
    """
    target = workdir / repo
    clone = subprocess.run(
        [
            "git", "clone", "--quiet", "--filter=blob:none", "--no-checkout",
            f"https://github.com/cortexkit/{repo}.git", str(target),
        ],
        capture_output=True,
        text=True,
        timeout=600,
    )
    if clone.returncode != 0:
        print(f"    cannot measure {repo}: {clone.stderr.strip().splitlines()[-1:]}")
        return None

    # Confirm the clone is usable before drawing any conclusion from it. An empty or
    # broken checkout would answer "object missing" for every revision, which reads
    # exactly like an orphaned pin and would be reported as one.
    head = subprocess.run(
        ["git", "-C", str(target), "rev-parse", "HEAD"],
        capture_output=True, text=True,
    )
    if head.returncode != 0:
        print(f"    cannot measure {repo}: clone has no HEAD")
        return None

    # Presence in the clone IS the property, because a clone carries exactly the
    # objects reachable from the upstream's refs: whatever a first-time consumer
    # receives is what is here. It names no branch, so an upstream that renames its
    # default is measured correctly rather than reported as broken.

    present = subprocess.run(
        ["git", "-C", str(target), "cat-file", "-e", f"{rev}^{{commit}}"],
        capture_output=True,
    )
    return present.returncode == 0


def main() -> int:
    if not CARGO.is_file():
        print(f"no manifest at {CARGO}")
        return 2

    cargo_text = CARGO.read_text()
    # Git pins sit in member manifests too (a dependency only one crate takes, such as a
    # target-specific one), and a cold clone needs every one of them.
    manifests = [cargo_text] + [
        path.read_text() for path in sorted((ROOT / "crates").glob("*/Cargo.toml"))
    ]
    pins = pinned_revisions("\n".join(manifests))
    if not pins:
        print("no cortexkit revision pins found at all, so this check cannot see "
              "anything -- the manifest format or the pattern has changed")
        return 2

    try:
        daemon = test_daemon_pin(cargo_text)
    except ValueError as error:
        print(error)
        return 2
    registry_subc = registry_subc_versions(LOCK.read_text()) if LOCK.is_file() else {}
    if registry_subc and daemon is None:
        print(f"Cargo.lock resolves {sorted(registry_subc)} from crates.io but Cargo.toml "
              f"has no {TEST_DAEMON_TABLE}, so nothing says which daemon the tests "
              f"should speak to")
        return 2
    if daemon is not None:
        # The daemon commit is a pin like any other: a fresh clone must carry it.
        pins.setdefault(daemon[0], set()).add(daemon[1])

    failures: list[str] = []
    unmeasurable: list[str] = []

    print(f"checking {sum(len(v) for v in pins.values())} pinned revision(s) "
          f"across {len(pins)} upstream(s)")
    workdir = Path(tempfile.mkdtemp(prefix="pin-reach-"))
    try:
        for repo in sorted(pins):
            for rev in sorted(pins[repo]):
                verdict = reachable_in_fresh_clone(repo, rev, workdir)
                if verdict is None:
                    unmeasurable.append(f"{repo}@{rev[:8]}")
                elif verdict:
                    print(f"  {repo:<14} {rev[:8]}  in a fresh clone")
                    if daemon == (repo, rev) and registry_subc:
                        at_rev = daemon_crate_versions(
                            workdir / repo, rev, sorted(registry_subc)
                        )
                        if at_rev is None:
                            unmeasurable.append(f"{repo}@{rev[:8]} crate versions")
                        else:
                            short = daemon_version_failures(registry_subc, at_rev, rev)
                            failures.extend(short)
                            if not short:
                                for name, locked in sorted(registry_subc.items()):
                                    print(f"  {name:<14} {locked}  test daemon has "
                                          f"{at_rev[name]}")
                else:
                    print(f"  {repo:<14} {rev[:8]}  ABSENT from a fresh clone")
                    failures.append(
                        f"{repo}@{rev[:8]} is not in a fresh clone, so anyone "
                        f"cloning this repository cannot build it"
                    )
                shutil.rmtree(workdir / repo, ignore_errors=True)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    # The workflow builds a sibling checkout of the same upstream and must use the
    # revision the manifest resolves, or the two halves of one build disagree.
    if WORKFLOW.is_file():
        for repo, wf_rev in workflow_refs(WORKFLOW.read_text()).items():
            manifest_revs = pins.get(repo, set())
            if daemon is not None and repo == daemon[0]:
                # The sibling checkout IS the test daemon, so it must be that exact
                # commit, not merely one of several revisions of the same repository.
                manifest_revs = {daemon[1]}
            if not manifest_revs:
                continue
            if not any(wf_rev.startswith(r) or r.startswith(wf_rev) for r in manifest_revs):
                failures.append(
                    f"the workflow checks out {repo} at {wf_rev[:8]} while the "
                    f"manifest pins {sorted(manifest_revs)[0][:8]}"
                )
            else:
                print(f"  {repo:<14} {wf_rev[:8]}  workflow agrees with the manifest")

    if unmeasurable:
        print(f"\nCOULD NOT MEASURE: {', '.join(unmeasurable)}")
        return 2
    if failures:
        print()
        for line in failures:
            print(f"FAIL: {line}")
        return 1
    print("\nevery pin survives a fresh clone, the workflow agrees, and the test "
          "daemon is at least as new as every linked subc crate")
    return 0


if __name__ == "__main__":
    sys.exit(main())
