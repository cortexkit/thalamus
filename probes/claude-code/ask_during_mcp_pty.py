#!/usr/bin/env python3
"""Drive only synthetic probe prompts through an actual Claude Code PTY.

The Node runner owns the fake provider and private settings. Raw screen output
stays in its ignored case directory; only timings and fixture markers belong in
the findings report. No operator configuration or login is used.
"""
import argparse
import errno
import fcntl
import json
import os
from pathlib import Path
import pty
import re
import select
import signal
import struct
import subprocess
import termios
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case")
    parser.add_argument("--placement", choices=["outside", "inside"], default="outside")
    parser.add_argument("--delay", type=float, default=3)
    parser.add_argument("--timeout", type=float, default=140)
    args = parser.parse_args()
    if re.fullmatch(r"[a-z0-9-]+", args.case) is None:
        parser.error("supply a unique lowercase case name")
    here = Path(__file__).resolve().parent
    root = here / ".ask-during-mcp-runtime" / args.case
    if root.exists():
        parser.error("case already exists: " + str(root))
    master, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 36, 120, 0, 0))
    child = subprocess.Popen(
        ["node", str(here / "ask_during_mcp_probe.mjs"), args.case,
         "--tui", "--placement=" + args.placement],
        stdin=slave, stdout=slave, stderr=slave, start_new_session=True,
    )
    os.close(slave)
    started = time.monotonic()
    screen = bytearray()
    actions = []
    prompt_at = ask_at = answered_at = done_at = None
    trust_sent = False

    def send(value, reason):
        os.write(master, value)
        actions.append({"elapsed_s": round(time.monotonic() - started, 3), "action": reason})

    try:
        while child.poll() is None and time.monotonic() - started < args.timeout:
            readable, _, _ = select.select([master], [], [], 0.1)
            if readable:
                try:
                    chunk = os.read(master, 65536)
                except OSError as error:
                    if error.errno == errno.EIO:
                        break
                    raise
                if not chunk:
                    break
                screen.extend(chunk)
                if b"\x1b[6n" in chunk:
                    send(b"\x1b[1;1R", "terminal cursor query")
            text = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", screen.decode("utf-8", "replace"))
            if not trust_sent and "Yes, I trust this folder" in text:
                send(b"y\r", "accept private fixture directory")
                trust_sent = True
            if "Do you want to use this API key?" in text and not any(a['action'] == 'accept dummy API key' for a in actions):
                send(b"y\r", "accept dummy API key")
            if prompt_at is None and ("Try " in text or "for shortcuts" in text or "manual mode on" in text):
                send(b"MARK_MCP=echo\r", "submit synthetic tool prompt")
                prompt_at = time.monotonic()
            if ask_at is None and "Release the blocked fixture?" in text:
                ask_at = time.monotonic()
                actions.append({"elapsed_s": round(ask_at - started, 3), "action": "ask visible"})
            if ask_at is not None and answered_at is None and time.monotonic() >= ask_at + args.delay:
                send(b"1\r", "choose Release fixture")
                answered_at = time.monotonic()
            events_file = root / "events.jsonl"
            events = [json.loads(line) for line in events_file.read_text().splitlines()] if events_file.exists() else []
            released = any(e.get('kind') == 'provider-result' and not e.get('is_error')
                           and 'MCP_RELEASED:Release fixture' in json.dumps(e.get('content')) for e in events)
            if released:
                if done_at is None:
                    done_at = time.monotonic()
                elif time.monotonic() - done_at > 1:
                    send(b"\x03", "exit completed private TUI")
                    break
    finally:
        # Only this probe's own pty child, through the handle that reserves its pid while it
        # runs. The process group is not signalled: the stdio MCP child inside it was started
        # by the CLI, not by this probe, and was never recorded when it started.
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        os.close(master)
        root.mkdir(parents=True, exist_ok=True)
        (root / "screen.txt").write_bytes(screen)
        result = {"case": args.case, "delay_s": args.delay, "actions": actions,
                  "elapsed_s": round(time.monotonic() - started, 3),
                  "ask_visible": ask_at is not None, "completed": done_at is not None,
                  "answer_delay_s": None if answered_at is None or ask_at is None else round(answered_at - ask_at, 3)}
        (root / "pty.json").write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result, indent=2))
    return 0 if done_at is not None and ask_at is not None and answered_at is not None else 1


if __name__ == "__main__":
    raise SystemExit(main())
