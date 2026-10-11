#!/usr/bin/env python3
"""Forbid private Magic Context fixture helpers in production; only its public adapter owns initialization."""
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
PUBLIC = "@cortexkit/opencode-magic-context/host-runner"
LITERALS = re.compile(r"(?:\bfrom\s+|\bimport\s+|\bimport\s*\(|\brequire\s*\(|\binclude(?:_str|_bytes)?!\s*\()\s*['\"]([^'\"]+)['\"]")
DYNAMIC = re.compile(r"\bimport\s*\((?!\s*['\"])")


def violations(root=ROOT):
    files = list((root / "opencode-plugin/thalamus").rglob("*.mjs"))
    for crate in ("thalamus-harness", "thalamus-harness-module", "thalamus-harness-opencode"):
        files.extend((root / "crates" / crate / "src").rglob("*.rs"))
    errors = []
    for path in files:
        relative = path.relative_to(root)
        if "test" in relative.parts or "tests" in relative.parts or path.name == "check.mjs" or path.name.endswith("_tests.rs"):
            continue
        text = path.read_text()
        for spec in LITERALS.findall(text):
            if "magic-context" in spec and spec not in (PUBLIC, "./magic-context.mjs"):
                errors.append(str(relative) + ": private MC import " + spec)
        if relative.as_posix() == "opencode-plugin/thalamus/magic-context.mjs":
            text = text.replace("import(pathToFileURL(binding.host_runner).href)", "PUBLIC_MC_IMPORT")
        if path.suffix == ".mjs" and DYNAMIC.search(text):
            errors.append(str(relative) + ": unreviewed dynamic import")
    return errors, len(files)


def main():
    errors, count = violations()
    for error in errors:
        print(error, file=sys.stderr)
    print("MC public-import boundary: %s files examined" % count)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
