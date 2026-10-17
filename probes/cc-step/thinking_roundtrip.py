#!/usr/bin/env python3
"""Run the gateway's real codec on private capture pairs; print only safe evidence.

Usage: python3 probes/cc-step/thinking_roundtrip.py CAPTURE_DIRECTORY
Requires the workspace's pinned Broca dependencies in Cargo's offline cache.
The temporary crate does not alter the workspace manifest, lockfile, or store.
"""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    captures = args.captures.resolve()
    if not list(captures.glob("*-req-body")):
        parser.error("no ingress captures found")
    print("Evidence runner: " + subprocess.check_output(
        ["python3", "--version"], text=True).strip(), flush=True)
    print(subprocess.check_output(["cargo", "--version"], text=True).strip(), flush=True)
    print(subprocess.check_output(["rustc", "--version"], text=True).strip(), flush=True)
    with tempfile.TemporaryDirectory(prefix="cc-thinking-") as scratch:
        scratch = Path(scratch)
        (scratch / "src").mkdir()
        source = (root / "probes/cc-step/thinking_roundtrip.rs").read_text()
        ck_map = root / "crates/thalamus-module/src/ck_map.rs"
        source = source.replace("__CK_MAP_PATH__", str(ck_map))
        (scratch / "src/main.rs").write_text(source)
        (scratch / "Cargo.toml").write_text('''[package]
name = "cc-thinking-proof"
version = "0.0.0"
edition = "2021"
[dependencies]
# Public Broca master, pinned to the same immutable commit as the workspace Cargo.toml.
broca-ck = { git = "https://github.com/cortexkit/broca.git", rev = "75959eec1d6bb3c07f22c91cb09a1244f919fda2" }
broca-provider = { git = "https://github.com/cortexkit/broca.git", rev = "75959eec1d6bb3c07f22c91cb09a1244f919fda2" }
serde = { version = "1", features = ["derive"] }
serde_json = { version = "1", features = ["raw_value"] }
sha2 = "0.10"
''')
        env = dict(os.environ)
        env["CARGO_TARGET_DIR"] = str(root / "target/cc-thinking-proof")
        subprocess.run(["cargo", "run", "--offline", "--manifest-path",
                        str(scratch / "Cargo.toml"), "--", str(captures)],
                       env=env, check=True)


if __name__ == "__main__":
    main()
