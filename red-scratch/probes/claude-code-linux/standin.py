#!/usr/bin/env python3
"""The spike's stand-in Anthropic Messages server, scripted for the module's real Claude
Code tests (`runner::tests_claude_code_real`).

It is `probes/claude-code-spike/standin.py` with the plans those tests name added. Plan
tools reach Claude Code through the MCP server `thalamus`, so a scripted call names the
tool as Claude Code knows it, `mcp__thalamus__<name>` (until the module's gateway renames
tools on the wire, the stand-in sees what Claude Code sends). Held steps wait for a file
in the output folder, which a test writes to let the model answer.

    standin.py --out DIR      # prints the port it listens on, as the first stdout line

Every request it receives is appended to DIR/requests.jsonl. Only the Python standard
library is used, and nothing leaves the loopback interface.
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "claude-code-spike"))
import standin  # noqa: E402

ECHO = "mcp__thalamus__echo"

standin.PLANS.update({
    # One plan tool call, then the answer.
    "cc-echo": [
        {"text": "Calling echo.", "tools": [{"name": ECHO, "input": {"text": "hi"}}]},
        {"text": "Echo said hi."},
    ],
    # A first step held until `release-steer` exists, so a test can steer the turn; the
    # next step is the answer after the steer.
    "cc-steer": [
        {"text": "Working.", "hold": 120, "hold_file": "{out}/release-steer",
         "tools": [{"name": ECHO, "input": {"text": "slow"}}]},
        {"text": "Finished after the steer."},
    ],
    # A first step held until `release-hold` exists, so a test can stop the turn.
    "cc-hold": [
        {"text": "Long.", "hold": 120, "hold_file": "{out}/release-hold",
         "tools": [{"name": ECHO, "input": {"text": "never"}}]},
        {"text": "Not reached."},
    ],
})


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    server, port = standin.start(args.out)
    print(port, flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        server.shutdown()


if __name__ == "__main__":
    main()
