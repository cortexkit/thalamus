#!/usr/bin/env python3
"""Hermetic stack readiness check querying the live subc catalog.

Verifies that all expected modules are actively registered in the running
subconscious catalog via the channel-0 `catalog.list` control RPC.

Schema reference (subc-control/src/lib.rs):
  ClientControlResponse::CatalogList {
      generation: u64,
      modules: Vec<CatalogEntry>,
      subc_ops: Vec<String>,
  }
  CatalogEntry { module_id: String, roles: Vec<ProviderRole>, control_ops: Vec<String> }

Unlike event-based log counters, this queries the live daemon state directly
and enforces exact module identity matching against expected IDs from subc.jsonc,
preventing duplicate registrations of a single module from satisfying the gate.
"""

from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, Callable


DEFAULT_CONNECTION_FILE = "/run/ck/subc-connection.json"
DEFAULT_INSTALLED_CONFIG = "/state/config/cortexkit/subc.jsonc"
DEFAULT_RUN_LOG = "/state/run.log"
DEFAULT_DAEMON_LOG = "/state/data/cortexkit/run/logs/subc.log"
DEFAULT_TIMEOUT_SECS = 120.0
DEFAULT_POLL_INTERVAL_SECS = 1.0


def strip_jsonc_comments(text: str) -> str:
    """Strip single-line (//) and multi-line (/* */) comments from JSONC text."""
    result: list[str] = []
    i, n = 0, len(text)
    in_string, string_char, escaped = False, "", False

    while i < n:
        char = text[i]
        if in_string:
            result.append(char)
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == string_char:
                in_string = False
            i += 1
            continue

        if char in ('"', "'"):
            in_string, string_char, escaped = True, char, False
            result.append(char)
            i += 1
            continue

        if char == "/" and i + 1 < n:
            if text[i + 1] == "/":
                i += 2
                while i < n and text[i] != "\n":
                    i += 1
                continue
            if text[i + 1] == "*":
                i += 2
                while i + 1 < n and not (text[i] == "*" and text[i + 1] == "/"):
                    i += 1
                i += 2
                continue

        result.append(char)
        i += 1

    return "".join(result)


def resolve_default_config() -> str:
    """Resolve active configuration path matching run.sh installed destination."""
    return DEFAULT_INSTALLED_CONFIG


def load_expected_modules(config_path: str | Path) -> set[str]:
    """Extract expected module IDs from subc.jsonc. Fails closed if missing, malformed, or empty."""
    path = Path(config_path)
    if not path.is_file():
        raise FileNotFoundError(f"config file not found: {path}")

    raw_content = path.read_text(encoding="utf-8")
    data = json.loads(strip_jsonc_comments(raw_content))
    if not isinstance(data, dict):
        raise ValueError(f"invalid config format at {path}: root is not an object")

    modules = data.get("modules")
    if not isinstance(modules, dict):
        raise ValueError(f"invalid config format at {path}: 'modules' is not an object")

    # Exact string identity; no whitespace stripping or normalization
    expected = {k for k in modules.keys() if isinstance(k, str) and k}
    if not expected:
        raise ValueError(
            f"expected module set from {path} is empty: zero-test not permitted"
        )
    return expected


def validate_catalog(
    catalog_obj: Any, expected_modules: set[str]
) -> tuple[bool, str | None, set[str]]:
    """Validate catalog response against expected modules.

    Enforces that:
    1. expected_modules is non-empty (fail closed, no zero-test).
    2. catalog_obj has op == 'catalog.list'; error responses never pass.
    3. Every expected module ID is present in the registered module set.
    4. Repeated registration of one module does NOT meet the gate.
    """
    if not expected_modules:
        raise ValueError("expected_modules cannot be empty; zero-test forbidden")

    if isinstance(catalog_obj, str):
        try:
            catalog_obj = json.loads(catalog_obj)
        except Exception as err:
            return False, f"malformed catalog JSON: {err}", set()

    if not isinstance(catalog_obj, dict):
        return False, "malformed catalog: root is not an object", set()

    op = catalog_obj.get("op")
    if op != "catalog.list":
        return False, f"catalog response op must be 'catalog.list', got '{op}'", set()

    raw_modules = catalog_obj.get("modules")
    if not isinstance(raw_modules, list):
        return False, "malformed catalog: 'modules' is not a list", set()

    registered: set[str] = set()
    for idx, entry in enumerate(raw_modules):
        if not isinstance(entry, dict):
            return False, f"malformed catalog entry at index {idx}: not an object", registered
        mod_id = entry.get("module_id")
        if not isinstance(mod_id, str) or not mod_id:
            return False, f"malformed catalog entry at index {idx}: missing 'module_id'", registered
        # Exact identity; no strip or normalize
        registered.add(mod_id)

    missing = expected_modules - registered
    if missing:
        return False, f"missing expected module(s): {sorted(missing)}", registered

    return True, None, registered


def read_bounded_log_tail(path: str | Path, max_lines: int = 30, max_bytes: int = 65536) -> str:
    """Read a bounded tail from a log file using fixed binary seek and read."""
    target = Path(path)
    if not target.is_file():
        return f"<file not found: {target}>"
    try:
        with open(target, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - max_bytes), os.SEEK_SET)
            raw_bytes = fh.read(max_bytes)
        text = raw_bytes.decode("utf-8", errors="replace")
        lines = text.splitlines()
        tail = lines[-max_lines:] if len(lines) > max_lines else lines
        return "\n".join(tail).strip() or "<empty file>"
    except Exception as err:
        return f"<error reading {target}: {err}>"


def collect_diagnostics(run_log: str | Path, daemon_log: str | Path, max_lines: int = 30) -> str:
    """Format single-pass bounded diagnostics from run.log and daemon subc.log."""
    sections = [
        f"--- diagnostics tail from {run_log} ---",
        read_bounded_log_tail(run_log, max_lines=max_lines),
        f"--- diagnostics tail from {daemon_log} ---",
        read_bounded_log_tail(daemon_log, max_lines=max_lines),
    ]
    return "\n".join(sections)


def query_live_catalog(
    connection_file: str | Path, subc_query_bin: str = "subc-query", timeout_secs: float = 10.0
) -> tuple[bool, Any, str]:
    """Query live daemon catalog via subc-query CLI using channel-0 control RPC."""
    conn_path = Path(connection_file)
    if not conn_path.exists():
        return False, None, f"connection file not found: {conn_path}"

    try:
        proc = subprocess.run(
            [subc_query_bin, str(conn_path), "catalog"],
            capture_output=True,
            text=True,
            timeout=timeout_secs,
        )
    except FileNotFoundError:
        return False, None, f"executable '{subc_query_bin}' not found"
    except subprocess.TimeoutExpired:
        return False, None, f"subc-query timed out after {timeout_secs:.1f}s"
    except Exception as err:
        return False, None, f"failed to execute {subc_query_bin}: {err}"

    if proc.returncode != 0:
        err_out = proc.stderr.strip() or proc.stdout.strip()
        return False, None, f"subc-query exited with code {proc.returncode}: {err_out}"

    try:
        data = json.loads(proc.stdout)
    except Exception as err:
        return False, None, f"malformed JSON from subc-query ({err}): {proc.stdout.strip()[:200]}"

    return True, data, ""


def wait_for_stack_ready(
    connection_file: str | Path,
    expected_modules: set[str] | None = None,
    config_path: str | Path | None = None,
    subc_query_bin: str = "/usr/local/bin/subc-query",
    timeout_secs: float = DEFAULT_TIMEOUT_SECS,
    poll_interval: float = DEFAULT_POLL_INTERVAL_SECS,
    clock: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> tuple[bool, str | None, set[str]]:
    """Bounded poll for live catalog readiness; one finite deadline covers config wait, query, and sleep."""
    for val, name in [(timeout_secs, "timeout"), (poll_interval, "poll_interval")]:
        if math.isnan(val) or math.isinf(val) or val <= 0:
            raise ValueError(f"invalid {name}: must be a finite positive number, got {val}")

    if expected_modules is not None:
        if not expected_modules:
            raise ValueError("expected_modules cannot be empty; zero-test forbidden")
        resolved_expected: set[str] | None = set(expected_modules)
    else:
        if config_path is None:
            raise ValueError("config_path must be provided when expected_modules is None")
        resolved_expected = None

    deadline = clock() + timeout_secs
    last_error: str | None = None
    last_registered: set[str] = set()

    while True:
        now = clock()
        remaining = deadline - now
        if remaining <= 0:
            break

        # If expected_modules not loaded yet, wait for config file to be created during boot
        if resolved_expected is None and config_path is not None:
            cfg = Path(config_path)
            if not cfg.is_file():
                last_error = f"waiting for config file to appear: {cfg}"
                rem_after = deadline - clock()
                if rem_after <= 0:
                    break
                sleep_fn(min(poll_interval, rem_after))
                continue
            # Config file exists: parse it. Malformed existing config refuses immediately.
            try:
                resolved_expected = load_expected_modules(cfg)
            except Exception as err:
                return False, f"malformed existing config at {cfg}: {err}", set()

        query_budget = min(remaining, 10.0)
        success, catalog_data, err_msg = query_live_catalog(
            connection_file, subc_query_bin, timeout_secs=query_budget
        )
        if success:
            assert resolved_expected is not None
            ready, val_err, registered = validate_catalog(catalog_data, resolved_expected)
            last_registered = registered
            if ready:
                return True, None, registered
            last_error = val_err
        else:
            last_error = err_msg

        rem_after = deadline - clock()
        if rem_after <= 0:
            break
        sleep_fn(min(poll_interval, rem_after))

    return False, f"readiness timeout after {timeout_secs:.1f}s: {last_error}", last_registered


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Verify hermetic CortexKit stack readiness via live subc catalog."
    )
    parser.add_argument("--connection-file", default=DEFAULT_CONNECTION_FILE)
    parser.add_argument("--config", default=None)
    parser.add_argument(
        "--expected-modules",
        nargs="*",
        default=None,
        help="explicit expected module IDs (refuses if empty, no fallback)",
    )
    parser.add_argument("--subc-query-bin", default="/usr/local/bin/subc-query")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SECS)
    parser.add_argument("--poll-interval", type=float, default=DEFAULT_POLL_INTERVAL_SECS)
    parser.add_argument("--run-log", default=DEFAULT_RUN_LOG)
    parser.add_argument("--daemon-log", default=DEFAULT_DAEMON_LOG)
    args = parser.parse_args()

    # Validate timeout / poll_interval
    for val, name in [(args.timeout, "--timeout"), (args.poll_interval, "--poll-interval")]:
        if math.isnan(val) or math.isinf(val) or val <= 0:
            sys.stderr.write(f"REFUSED: {name} must be a finite positive number, got {val}\n")
            return 2

    # Determine expected modules vs config: CLI flag must refuse if empty, not fall through
    if args.expected_modules is not None:
        if not args.expected_modules:
            sys.stderr.write("REFUSED: explicit --expected-modules is empty; zero-test forbidden\n")
            return 2
        expected: set[str] | None = set(args.expected_modules)
        config_to_use: str | None = None
    else:
        expected = None
        config_to_use = args.config or resolve_default_config()

    ready, err, registered = wait_for_stack_ready(
        connection_file=args.connection_file,
        expected_modules=expected,
        config_path=config_to_use,
        subc_query_bin=args.subc_query_bin,
        timeout_secs=args.timeout,
        poll_interval=args.poll_interval,
    )

    if ready:
        print(f"stack up: {len(registered)} modules registered in live catalog: {sorted(registered)}")
        return 0

    # Print failure diagnosis once with bounded log tails
    sys.stderr.write(f"REFUSED: stack readiness check failed\n    reason: {err}\n")
    sys.stderr.write(collect_diagnostics(args.run_log, args.daemon_log) + "\n")
    return 2


if __name__ == "__main__":
    sys.exit(main())
