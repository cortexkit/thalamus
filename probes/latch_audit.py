#!/usr/bin/env python3
"""List every one-shot slot in shipped code and say which ones hold a verdict.

A slot that is written once and read forever turns a temporary failure into a
permanent one. That is only a hazard when the slot holds a VERDICT about whether
something works; two shapes look identical in the type system and are not hazards:

  · a repeatedly-assigned diagnostic means "most recent", so the next occurrence
    replaces it and a transient condition clears itself
  · a publication slot holds a HANDLE rather than a verdict, written once because the
    thing it publishes is created once, so there is no failure in it to latch

The remainder are verdict latches, and each needs a reason it may never clear: a
condition that genuinely cannot resolve within the process, or a classification that
is derived exactly once by construction.

Written because the same audit done by hand produced the right answer and an artefact
that could not be rechecked. A list of fourteen goes stale the moment someone adds a
fifteenth, and nothing announces it; this re-derives the list on demand.
"""

import argparse
import glob
import os
import re
import sys

SLOT = re.compile(
    r"^\s*(?:pub(?:\(crate\))?\s+)?(\w+)\s*:\s*"
    r"(Mutex<Option<|RwLock<Option<|OnceCell<|OnceLock<|AtomicBool)"
)

# Slots whose verdict latching is intended, with the reason it may never clear.
# A slot listed here still appears in the output; the reason is printed beside it so a
# reader checks the justification rather than trusting the absence of a warning.
KNOWN_VERDICT_LATCHES = {
    "value_leg": "set at install, revoked by a deferred structural epoch answer; "
    "a failed install or structural mismatch cannot repair itself in-process",
    "value_leg_detail": "carries the value_leg reason, including deferred epoch revocation",
    "guidance_smoke": "failed deploy smoke is re-derived by one owned task until success; "
    "the passing verdict publishes the shared guidance provider",
    "attach_epoch_check": "unreachable is re-derived by one owned task until the first "
    "answered verdict; that verdict describes this attach, not continuous peer health",
}


def exclusion_rule_holds(path):
    """Whether cutting at the first test marker can lose shipped code in this file.

    The cut is only sound while nothing but test modules follows the first marker. A
    file that declared ordinary code after it would be scanned short, and the audit
    would report a clean result about a region it never read.

    Checked rather than assumed because the cut point was wrong once already: the
    earlier rule cut at the LAST marker, six of seven multi-marker files agreed with
    it, and the single file that disagreed held eighteen test functions the scanner
    was reading as shipped code.
    """
    text = open(path).read()
    marker = "#[cfg(test)]"
    if marker not in text:
        return True, []
    tail = text[text.index(marker):]
    modules = re.findall(r"^\s*(?:pub )?mod (\w+)\s*\{", tail, re.M)
    # The marker annotates a test module, so that module's own name is expected here;
    # anything else means real code lives past the cut.
    stray = [name for name in modules if "test" not in name]
    return not stray, stray


def shipped_source(path):
    """Source with every test module removed.

    Cuts at the FIRST `#[cfg(test)]`, because a file may hold several test modules and
    everything from the first one onward is test code. Cutting at the last would scan
    the modules in between: one file here declares `mod tests` and then
    `mod concurrency_tests`, with eighteen test functions between the two markers.

    Measured before choosing: seven files carry more than one marker, and in six of
    them the choice makes no difference at all -- so the one file that discriminates is
    the only evidence, and a rule picked without it would have looked equally correct.
    """
    text = open(path).read()
    marker = "#[cfg(test)]"
    if marker in text:
        return text[: text.index(marker)]
    return text


def assignments(body, name):
    """How many places assign Some(...) into this slot."""
    return len(re.findall(rf"{name}\s*\.lock\(\)[^;]*?=\s*Some", body, re.S)) + len(
        re.findall(rf"\*slot\s*=\s*Some", body)
    ) * 0


def classify(path, body, name):
    """Which of the three shapes this slot is."""
    if name in KNOWN_VERDICT_LATCHES:
        return "verdict", KNOWN_VERDICT_LATCHES[name]
    if name.startswith("last_"):
        return "diagnostic", "most-recent semantics: the next occurrence replaces it"
    if name.endswith("_stats") or name in {"storage", "store_guard", "command_store"}:
        return "publication", "holds a handle created once, not a verdict about health"
    return "UNCLASSIFIED", "no rule matches: decide whether it holds a verdict"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default="crates", help="source root to scan")
    args = parser.parse_args()

    files = sorted(glob.glob(os.path.join(args.root, "*/src/**/*.rs"), recursive=True))
    if not files:
        print(f"  no sources under {args.root}")
        return 2

    unsound = []
    for path in files:
        holds, stray = exclusion_rule_holds(path)
        if not holds:
            unsound.append((path, stray))
    if unsound:
        print("  THE TEST-CODE CUT IS UNSOUND IN THESE FILES:")
        for path, stray in unsound:
            print(f"    {path}: non-test module(s) after the first marker: {stray}")
        print("  Everything past the cut went unread, so the classification below")
        print("  describes only part of the source.")
        return 1

    buckets = {"verdict": [], "diagnostic": [], "publication": [], "UNCLASSIFIED": []}
    for path in files:
        body = shipped_source(path)
        for lineno, line in enumerate(body.splitlines(), 1):
            match = SLOT.match(line)
            if not match:
                continue
            name = match.group(1)
            kind, why = classify(path, body, name)
            buckets[kind].append((path, lineno, name, why))

    total = sum(len(v) for v in buckets.values())
    print(f"  {total} one-shot slot(s) in shipped code\n")

    for kind in ("verdict", "UNCLASSIFIED", "diagnostic", "publication"):
        rows = buckets[kind]
        if not rows:
            continue
        print(f"  {kind.upper()} ({len(rows)}):")
        for path, lineno, name, why in rows:
            print(f"    {name:<28} {path}:{lineno}")
            print(f"      {why}")
        print()

    if buckets["UNCLASSIFIED"]:
        print("  A slot matching no rule is the one to look at: decide whether it holds")
        print("  a verdict, and if it does, whether that verdict can ever clear.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
