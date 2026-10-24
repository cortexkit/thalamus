#!/usr/bin/env python3
"""Small cooperative process tree for the watchdog test; starts no real servers."""

import ctypes
import os
from pathlib import Path
import signal
import subprocess
import sys
import time


def main():
    role, location = sys.argv[1:]
    root = Path(location)
    if role == "watchdog":
        import linux_resource_watchdog as guard
        actual_sample = guard.sample

        def isolated_sample(*args, **kwargs):
            measurement = actual_sample(*args, **kwargs)
            # Cold Linux test workers have less than 16 GiB in total. Isolate
            # only this competing input so the real /proc tree can reach its
            # server-count cap; fake-proc unit tests cover low host memory.
            measurement["physical_available_bytes"] = measurement["available_bytes"]
            measurement["available_bytes"] = 32 * 1024**3
            return measurement

        guard.sample = isolated_sample
        return guard.supervise([sys.executable, __file__, "kit", str(root)],
                               root / "guard.log", "starting")
    name = role
    if role == "server":
        name = root.name
        root = root.parent
        ctypes.CDLL(None).prctl(15, b"opencode", 0, 0, 0)
    (root / f"{name}.pid").write_text(str(os.getpid()))
    children = []

    def stop(_signum, _frame):
        (root / f"{name}.signal").write_text("SIGTERM")
        raise InterruptedError

    signal.signal(signal.SIGTERM, stop)
    try:
        if role == "kit":
            children.append(subprocess.Popen([sys.executable, __file__, "worker", str(root)],
                                             stdin=subprocess.PIPE))
            print("KIT_CASE_START stand-in-growth", flush=True)
        elif role == "worker":
            for n in range(25):
                children.append(subprocess.Popen(
                    [sys.executable, __file__, "server", str(root / f"server-{n}")]))
            # Simulate a crashed harness: servers inherit the worker's stdin pipe
            # and must be adopted by the watchdog rather than reparented to init.
            (root / "worker.exit").write_text("orphaned")
            return
        sys.stdin.buffer.read() if role != "kit" else signal.pause()
        (root / f"{name}.exit").write_text("eof")
    except InterruptedError:
        pass
    finally:
        # Closing the worker's stdin pipe lets its orphaned servers observe EOF
        # and exit; the watchdog reaps them. Signals to servers fail the test.
        for child in children:
            if child.stdin:
                child.stdin.close()
        for child in children:
            if role == "kit":
                child.wait(timeout=5)
        if role == "kit":
            deadline = time.monotonic() + 3
            while not all((root / f"server-{n}.exit").exists() for n in range(25)):
                if time.monotonic() > deadline:
                    raise RuntimeError("stand-in servers did not observe owner pipe EOF")
                time.sleep(.01)
            time.sleep(.1)


if __name__ == "__main__":
    sys.exit(main())
