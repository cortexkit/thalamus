#!/usr/bin/env python3
"""Legacy command location for the real Magic Context relay integration test.

Run the registered Rust test to prepare development-named executables with
ckdev_binary before testing memory delivery, failure, cancellation and deadlines.
"""
from pathlib import Path
import runpy

if __name__ == "__main__":
    runpy.run_path(str(Path(__file__).resolve().parents[3] / "probes/opencode/magic-context-live.py"), run_name="__main__")
