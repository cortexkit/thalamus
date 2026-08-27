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

Exit 0 all pins reachable and the two copies agree.
Exit 1 a pin is orphaned, or the workflow drifted from Cargo.toml.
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

PIN = re.compile(r'github\.com/cortexkit/([a-z-]+)\.git",\s*rev\s*=\s*"([0-9a-f]{7,40})"')
CHECKOUT_REF = re.compile(
    r"repository:\s*cortexkit/([a-z-]+)\s*\n\s*ref:\s*([0-9a-f]{40})", re.MULTILINE
)


def pinned_revisions(text: str) -> dict[str, set[str]]:
    """Every cortexkit revision pin in the manifest, grouped by repository."""
    found: dict[str, set[str]] = {}
    for repo, rev in PIN.findall(text):
        found.setdefault(repo, set()).add(rev)
    return found


def workflow_refs(text: str) -> dict[str, str]:
    """Sibling checkouts the workflow pins, which must track the manifest."""
    return {repo: rev for repo, rev in CHECKOUT_REF.findall(text)}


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

    pins = pinned_revisions(CARGO.read_text())
    if not pins:
        print("no cortexkit revision pins found at all, so this check cannot see "
              "anything -- the manifest format or the pattern has changed")
        return 2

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
    print("\nevery pin survives a fresh clone, and the workflow agrees")
    return 0


if __name__ == "__main__":
    sys.exit(main())
