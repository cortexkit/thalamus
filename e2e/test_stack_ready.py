#!/usr/bin/env python3
"""Comprehensive test suite for live subc catalog stack readiness verification.

Covers:
- Finite canned catalog negative controls (duplicates, missing, renamed, malformed, empty, error responses).
- Positive controls (exact match, superset, json string).
- Fail-closed empty-set and zero-test guards.
- Positive finite deadline validation (rejects NaN/Inf/negative timeout and poll_interval).
- Bounded diagnostic log tailing using binary seek and fixed read (safe against multi-MB lines without newlines).
- Real subc-query execution against in-process mock daemon (bounded thread with socket timeouts and error propagation).
- Real pinned subconscious daemon execution in isolated temp environment (exact detached root verified against Cargo.toml pin, zero skip).
- Regression tests for delayed config creation, missing-forever timeout, and malformed existing config using controlled clock.

Source schema citation:
  subc-control/src/lib.rs:
    ClientControlResponse::CatalogList {
        generation: u64,
        modules: Vec<CatalogEntry>,
        subc_ops: Vec<String>,
    }
    CatalogEntry { module_id: String, roles: Vec<ProviderRole>, control_ops: Vec<String> }
"""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import re
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from e2e.stack_ready import (
    collect_diagnostics,
    load_expected_modules,
    query_live_catalog,
    read_bounded_log_tail,
    resolve_default_config,
    strip_jsonc_comments,
    validate_catalog,
    wait_for_stack_ready,
)


EXPECTED_FOUR = {"thalamus", "magic-context", "broca", "subc-mcp"}

# Shared build cache for subc-query executable across tests
_SUBC_QUERY_BIN: Path | None = None


def get_subc_query_bin() -> Path:
    """Build or resolve the subc-query executable with --locked once via class/shared setup."""
    global _SUBC_QUERY_BIN
    if _SUBC_QUERY_BIN is not None and _SUBC_QUERY_BIN.is_file():
        return _SUBC_QUERY_BIN

    workspace_root = Path(__file__).parent.parent
    build_cmd = [
        "cargo",
        "build",
        "--locked",
        "-p",
        "thalamus-module",
        "--example",
        "subc-query",
        "--message-format=json",
    ]
    proc = subprocess.run(
        build_cmd,
        cwd=workspace_root,
        capture_output=True,
        text=True,
        timeout=120,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"cargo build --locked failed: {proc.stderr}")

    bin_path = None
    for line in proc.stdout.splitlines():
        try:
            msg = json.loads(line)
            if (
                msg.get("reason") == "compiler-artifact"
                and msg.get("target", {}).get("name") == "subc-query"
            ):
                bin_path = Path(msg["executable"])
                break
        except Exception:
            pass

    if bin_path is None or not bin_path.is_file():
        raise RuntimeError(f"subc-query binary not found at {bin_path}")

    _SUBC_QUERY_BIN = bin_path
    return _SUBC_QUERY_BIN


def get_pinned_subconscious_root() -> Path:
    """Resolve and verify exact pinned subconscious root from Cargo.toml without hardcoding paths.

    Fails named if missing or wrong pin; never falls back to active sibling and never skips.
    """
    workspace_root = Path(__file__).parent.parent
    cargo_toml = (workspace_root / "Cargo.toml").read_text(encoding="utf-8")
    m = re.search(r'subconscious\.git".*rev\s*=\s*"([a-f0-9]+)"', cargo_toml)
    if not m:
        raise AssertionError("could not parse pinned subconscious revision from Cargo.toml")
    pinned_rev = m.group(1)

    # 1. Respect explicit THALAMUS_SUBCONSCIOUS_ROOT environment variable if set
    env_root = os.environ.get("THALAMUS_SUBCONSCIOUS_ROOT")
    if env_root:
        candidate = Path(env_root).resolve()
    else:
        # 2. Resolve fixture relative to parent repo root discovered via git common-dir
        common_git = subprocess.check_output(
            ["git", "rev-parse", "--git-common-dir"], cwd=workspace_root, text=True
        ).strip()
        parent_repo = Path(common_git).resolve().parent
        candidate = (
            parent_repo
            / ".cortexkit"
            / "alfonso"
            / "verification"
            / f"subconscious-{pinned_rev}"
        )

    if not candidate.is_dir():
        raise AssertionError(
            f"pinned subconscious checkout missing at {candidate} (pinned rev {pinned_rev})"
        )

    # Verify that candidate HEAD matches pinned revision
    actual_rev = subprocess.check_output(
        ["git", "-C", str(candidate), "rev-parse", "HEAD"], text=True
    ).strip()
    expected_rev = subprocess.check_output(
        ["git", "-C", str(candidate), "rev-parse", f"{pinned_rev}^{{commit}}"], text=True
    ).strip()
    if actual_rev != expected_rev:
        raise AssertionError(
            f"pinned subconscious checkout at {candidate} is at {actual_rev}, expected pinned rev {pinned_rev}"
        )

    dirty = subprocess.check_output(
        ["git", "-C", str(candidate), "status", "--porcelain", "--untracked-files=no"], text=True
    )
    if dirty:
        raise AssertionError(f"pinned daemon checkout has modified tracked files: {candidate}")
    return candidate


class TestJsoncParsing(unittest.TestCase):
    def test_strip_jsonc_comments(self):
        sample = """
        // Header comment
        {
          /* Multi-line
             comment */
          "name": "cortexkit", // trailing comment
          "url": "http://127.0.0.1:8899/v1", /* inline comment */
          "escaped": "hello \\" // not a comment \\" world"
        }
        """
        stripped = strip_jsonc_comments(sample)
        data = json.loads(stripped)
        self.assertEqual(data["name"], "cortexkit")
        self.assertEqual(data["url"], "http://127.0.0.1:8899/v1")
        self.assertIn("// not a comment", data["escaped"])

    def test_load_expected_modules_from_real_subc_jsonc(self):
        config_path = Path(__file__).parent / "subc.jsonc"
        self.assertTrue(config_path.is_file(), f"subc.jsonc missing at {config_path}")
        modules = load_expected_modules(config_path)
        self.assertEqual(modules, EXPECTED_FOUR)

    def test_load_expected_modules_missing_file_fails_closed(self):
        with self.assertRaises(FileNotFoundError):
            load_expected_modules("/nonexistent/subc.jsonc")

    def test_load_expected_modules_empty_fails_closed(self):
        with tempfile.NamedTemporaryFile("w", suffix=".jsonc") as f:
            f.write('{"modules": {}}')
            f.flush()
            with self.assertRaises(ValueError) as ctx:
                load_expected_modules(f.name)
            self.assertIn("zero-test not permitted", str(ctx.exception))


class TestValidateCatalogPositiveControls(unittest.TestCase):
    def test_exact_expected_modules(self):
        catalog = {
            "op": "catalog.list",
            "generation": 42,
            "modules": [
                {"module_id": "thalamus", "roles": [], "control_ops": []},
                {"module_id": "magic-context", "roles": [], "control_ops": []},
                {"module_id": "broca", "roles": [], "control_ops": []},
                {"module_id": "subc-mcp", "roles": [], "control_ops": []},
            ],
            "subc_ops": ["catalog.list"],
        }
        ready, err, registered = validate_catalog(catalog, EXPECTED_FOUR)
        self.assertTrue(ready)
        self.assertIsNone(err)
        self.assertEqual(registered, EXPECTED_FOUR)

    def test_catalog_superset(self):
        catalog = {
            "op": "catalog.list",
            "generation": 10,
            "modules": [
                {"module_id": "thalamus"},
                {"module_id": "magic-context"},
                {"module_id": "broca"},
                {"module_id": "subc-mcp"},
                {"module_id": "historian"},
            ],
        }
        ready, err, registered = validate_catalog(catalog, EXPECTED_FOUR)
        self.assertTrue(ready)
        self.assertIsNone(err)
        self.assertEqual(registered, EXPECTED_FOUR | {"historian"})

    def test_catalog_as_json_string(self):
        catalog_str = json.dumps({
            "op": "catalog.list",
            "modules": [
                {"module_id": "thalamus"},
                {"module_id": "magic-context"},
                {"module_id": "broca"},
                {"module_id": "subc-mcp"},
            ],
        })
        ready, err, registered = validate_catalog(catalog_str, EXPECTED_FOUR)
        self.assertTrue(ready)
        self.assertIsNone(err)


class TestValidateCatalogNegativeControls(unittest.TestCase):
    def test_repeated_registration_of_one_module_cannot_meet_gate(self):
        """Crucial invariant: 4 entries for 1 module must fail the 4-module gate."""
        catalog = {
            "op": "catalog.list",
            "generation": 1,
            "modules": [
                {"module_id": "thalamus"},
                {"module_id": "thalamus"},
                {"module_id": "thalamus"},
                {"module_id": "thalamus"},
            ],
        }
        ready, err, registered = validate_catalog(catalog, EXPECTED_FOUR)
        self.assertFalse(ready)
        self.assertEqual(registered, {"thalamus"})
        self.assertIn("missing expected module(s)", err or "")
        self.assertIn("magic-context", err or "")

    def test_missing_single_module(self):
        catalog = {
            "op": "catalog.list",
            "modules": [
                {"module_id": "thalamus"},
                {"module_id": "magic-context"},
                {"module_id": "broca"},
            ],
        }
        ready, err, registered = validate_catalog(catalog, EXPECTED_FOUR)
        self.assertFalse(ready)
        self.assertIn("subc-mcp", err or "")

    def test_renamed_module_fails_closed(self):
        catalog = {
            "op": "catalog.list",
            "modules": [
                {"module_id": "thalamus-renamed"},
                {"module_id": "magic-context"},
                {"module_id": "broca"},
                {"module_id": "subc-mcp"},
            ],
        }
        ready, err, registered = validate_catalog(catalog, EXPECTED_FOUR)
        self.assertFalse(ready)
        self.assertIn("thalamus", err or "")

    def test_error_response_never_passes(self):
        error_catalog = {
            "op": "error",
            "code": "internal_error",
            "message": "catalog unavailable",
        }
        ready, err, registered = validate_catalog(error_catalog, EXPECTED_FOUR)
        self.assertFalse(ready)
        self.assertIn("catalog response op must be 'catalog.list'", err or "")

    def test_missing_or_wrong_op_fails(self):
        no_op_catalog = {
            "modules": [
                {"module_id": "thalamus"},
                {"module_id": "magic-context"},
                {"module_id": "broca"},
                {"module_id": "subc-mcp"},
            ]
        }
        ready, err, registered = validate_catalog(no_op_catalog, EXPECTED_FOUR)
        self.assertFalse(ready)
        self.assertIn("catalog response op must be 'catalog.list'", err or "")

    def test_empty_catalog(self):
        catalog = {"op": "catalog.list", "modules": []}
        ready, err, registered = validate_catalog(catalog, EXPECTED_FOUR)
        self.assertFalse(ready)
        self.assertIn("missing expected module(s)", err or "")

    def test_empty_expected_set_refused(self):
        catalog = {"op": "catalog.list", "modules": [{"module_id": "thalamus"}]}
        with self.assertRaises(ValueError) as ctx:
            validate_catalog(catalog, set())
        self.assertIn("empty", str(ctx.exception))

    def test_malformed_catalog_shapes(self):
        for bad_obj in [
            "{invalid json",
            ["not", "a", "dict"],
            {"op": "catalog.list", "modules": "not a list"},
            {"op": "catalog.list", "modules": ["not a dict"]},
            {"op": "catalog.list", "modules": [{"wrong_key": 1}]},
            {"op": "catalog.list", "modules": [{"module_id": ""}]},
        ]:
            ready, err, _ = validate_catalog(bad_obj, EXPECTED_FOUR)
            self.assertFalse(ready, f"expected failure for bad catalog: {bad_obj}")
            self.assertIsNotNone(err)


class TestDeadlineAndBoundedTail(unittest.TestCase):
    def test_rejects_nan_inf_negative_timeout(self):
        for bad_timeout in [float("nan"), float("inf"), float("-inf"), -1.0, 0.0]:
            with self.assertRaises(ValueError):
                wait_for_stack_ready(
                    "/dummy", EXPECTED_FOUR, timeout_secs=bad_timeout, poll_interval=1.0
                )
        for bad_poll in [float("nan"), float("inf"), float("-inf"), -1.0, 0.0]:
            with self.assertRaises(ValueError):
                wait_for_stack_ready(
                    "/dummy", EXPECTED_FOUR, timeout_secs=5.0, poll_interval=bad_poll
                )

    def test_bounded_log_tail_reads_trailing_lines_without_whole_file(self):
        with tempfile.NamedTemporaryFile("w+", delete=False) as f:
            for i in range(200):
                f.write(f"log line {i}\n")
            f.flush()
            log_path = Path(f.name)

        try:
            tail = read_bounded_log_tail(log_path, max_lines=5, max_bytes=1024)
            lines = tail.splitlines()
            self.assertEqual(len(lines), 5)
            self.assertEqual(lines[-1], "log line 199")
            self.assertEqual(lines[0], "log line 195")
        finally:
            log_path.unlink()

    def test_bounded_log_tail_long_no_newline_bounded_bytes(self):
        """A huge single line without newlines must never exceed max_bytes."""
        with tempfile.NamedTemporaryFile("w+b", delete=False) as f:
            # Write 500KB of 'A' without any newline
            f.write(b"A" * 500_000)
            f.flush()
            log_path = Path(f.name)

        try:
            tail = read_bounded_log_tail(log_path, max_lines=10, max_bytes=2048)
            self.assertLessEqual(len(tail.encode("utf-8")), 2048)
            self.assertGreater(len(tail), 0)
        finally:
            log_path.unlink()

    def test_bounded_log_tail_handles_missing_and_empty(self):
        tail_missing = read_bounded_log_tail("/nonexistent/file.log")
        self.assertIn("file not found", tail_missing)

        with tempfile.NamedTemporaryFile("w+", delete=False) as f:
            log_path = Path(f.name)
        try:
            tail_empty = read_bounded_log_tail(log_path)
            self.assertEqual(tail_empty, "<empty file>")
        finally:
            log_path.unlink()


class TestControlledClockStartupRace(unittest.TestCase):
    """Regression tests for startup race: config delayed creation, missing forever, malformed."""

    def test_cli_empty_expected_modules_refuses(self):
        """CLI invocation with explicit empty --expected-modules must refuse, not fall through."""
        res = subprocess.run(
            [sys.executable, str(Path(__file__).parent / "stack_ready.py"), "--expected-modules"],
            capture_output=True,
            text=True,
        )
        self.assertEqual(res.returncode, 2)
        self.assertIn("explicit --expected-modules is empty", res.stderr)
        self.assertIn("zero-test forbidden", res.stderr)

    def test_delayed_config_creation_with_controlled_clock(self):
        current_time = 1000.0

        def fake_clock() -> float:
            return current_time

        def fake_sleep(duration: float) -> None:
            nonlocal current_time
            current_time += duration

        with tempfile.TemporaryDirectory() as tmpdir:
            conn_path = Path(tmpdir) / "conn.json"
            conn_path.write_text("{}", encoding="utf-8")
            cfg_path = Path(tmpdir) / "subc.jsonc"

            # Hook query_live_catalog to return valid catalog once called
            def fake_query(conn, bin_path, timeout_secs):
                return True, {
                    "op": "catalog.list",
                    "modules": [{"module_id": "thalamus"}],
                }, ""

            # Simulate config creation appearing after 2 iterations
            call_count = 0
            original_is_file = Path.is_file

            def mock_is_file(path_self):
                nonlocal call_count
                if path_self == cfg_path:
                    call_count += 1
                    if call_count >= 3:
                        if not path_self.exists():
                            path_self.write_text('{"modules": {"thalamus": {}}}', encoding="utf-8")
                        return True
                    return False
                return original_is_file(path_self)

            import unittest.mock as mock
            with mock.patch("e2e.stack_ready.query_live_catalog", side_effect=fake_query):
                with mock.patch.object(Path, "is_file", autospec=True, side_effect=mock_is_file):
                    ready, err, reg = wait_for_stack_ready(
                        connection_file=conn_path,
                        config_path=cfg_path,
                        timeout_secs=30.0,
                        poll_interval=1.0,
                        clock=fake_clock,
                        sleep_fn=fake_sleep,
                    )
                    self.assertTrue(ready, f"expected ready but got error: {err}")
                    self.assertEqual(reg, {"thalamus"})

    def test_config_missing_forever_times_out(self):
        current_time = 1000.0

        def fake_clock() -> float:
            return current_time

        def fake_sleep(duration: float) -> None:
            nonlocal current_time
            current_time += duration

        with tempfile.TemporaryDirectory() as tmpdir:
            conn_path = Path(tmpdir) / "conn.json"
            conn_path.write_text("{}", encoding="utf-8")
            missing_cfg = Path(tmpdir) / "missing_subc.jsonc"

            ready, err, reg = wait_for_stack_ready(
                connection_file=conn_path,
                config_path=missing_cfg,
                timeout_secs=5.0,
                poll_interval=1.0,
                clock=fake_clock,
                sleep_fn=fake_sleep,
            )
            self.assertFalse(ready)
            self.assertIn("readiness timeout", err or "")
            self.assertIn("waiting for config file to appear", err or "")

    def test_malformed_existing_config_refuses_immediately(self):
        current_time = 1000.0

        def fake_clock() -> float:
            return current_time

        def fake_sleep(duration: float) -> None:
            nonlocal current_time
            current_time += duration

        with tempfile.TemporaryDirectory() as tmpdir:
            conn_path = Path(tmpdir) / "conn.json"
            conn_path.write_text("{}", encoding="utf-8")
            malformed_cfg = Path(tmpdir) / "subc.jsonc"
            malformed_cfg.write_text("{not valid json", encoding="utf-8")

            ready, err, reg = wait_for_stack_ready(
                connection_file=conn_path,
                config_path=malformed_cfg,
                timeout_secs=30.0,
                poll_interval=1.0,
                clock=fake_clock,
                sleep_fn=fake_sleep,
            )
            self.assertFalse(ready)
            self.assertIn("malformed existing config", err or "")
            # Verify it did not consume deadline retrying
            self.assertEqual(current_time, 1000.0)


def _recv_exact(conn: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = conn.recv(n - len(buf))
        if not chunk:
            raise EOFError("connection closed prematurely")
        buf.extend(chunk)
    return bytes(buf)


class MockSubcServer:
    """Ephemeral mock daemon implementing HMAC-SHA256 handshake and channel-0 control frames.

    Sets socket timeouts on listener and client sockets so worker threads never hang.
    """

    def __init__(self, catalog_modules: list[dict[str, Any]] | None = None):
        self.daemon_id = os.urandom(16)
        self.key = os.urandom(32)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.settimeout(5.0)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(1)
        self.port = self.sock.getsockname()[1]
        self.catalog_modules = (
            catalog_modules
            if catalog_modules is not None
            else [
                {"module_id": "thalamus", "roles": [], "control_ops": []},
                {"module_id": "magic-context", "roles": [], "control_ops": []},
                {"module_id": "broca", "roles": [], "control_ops": []},
                {"module_id": "subc-mcp", "roles": [], "control_ops": []},
            ]
        )
        self.thread: threading.Thread | None = None
        self.error: Exception | None = None

    def start(self):
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def stop(self):
        try:
            self.sock.close()
        except Exception:
            pass
        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=5.0)
            if self.thread.is_alive():
                raise RuntimeError("mock server thread failed to stop within 5s")
        if self.error:
            raise self.error

    def _run(self):
        conn = None
        try:
            conn, _ = self.sock.accept()
            conn.settimeout(5.0)
            # 1. Read ClientHello
            raw_len = _recv_exact(conn, 4)
            msg_len = struct.unpack("<I", raw_len)[0]
            hello = json.loads(_recv_exact(conn, msg_len))
            client_nonce = bytes(hello["client_nonce"])

            # 2. Send ServerProof
            server_nonce = os.urandom(32)
            mac = hmac.new(self.key, digestmod=hashlib.sha256)
            mac.update(b"subc-server-v1")
            mac.update(client_nonce)
            mac.update(server_nonce)
            mac.update(self.daemon_id)
            server_proof = mac.digest()

            proof_obj = {
                "daemon_id": list(self.daemon_id),
                "server_nonce": list(server_nonce),
                "daemon_ver": "0.17.41",
                "server_proof": list(server_proof),
            }
            proof_bytes = json.dumps(proof_obj).encode()
            conn.sendall(struct.pack("<I", len(proof_bytes)) + proof_bytes)

            # 3. Read ClientAuth
            raw_len = _recv_exact(conn, 4)
            msg_len = struct.unpack("<I", raw_len)[0]
            _auth = json.loads(_recv_exact(conn, msg_len))

            # 4. Read Frame (channel 0 control request)
            header = _recv_exact(conn, 21)
            body_len, ver, ty, flags, ch, ep, corr = struct.unpack("<IBBBHIQ", header)
            body = _recv_exact(conn, body_len)
            req = json.loads(body)
            if req.get("op") != "catalog.list":
                raise ValueError(f"expected catalog.list op, got {req.get('op')}")

            # 5. Send Frame (Response ty=1 on channel 0)
            resp_obj = {
                "op": "catalog.list",
                "generation": 1,
                "modules": self.catalog_modules,
                "subc_ops": ["catalog.list"],
            }
            resp_bytes = json.dumps(resp_obj).encode()
            resp_header = struct.pack(
                "<IBBBHIQ", len(resp_bytes), ver, 1, flags, ch, ep, corr
            )
            conn.sendall(resp_header + resp_bytes)
            try:
                conn.recv(1)
            except Exception:
                pass
        except Exception as err:
            self.error = err
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

    def write_connection_file(self, path: Path):
        conn_info = {
            "schema": 1,
            "daemon_id": list(self.daemon_id),
            "key": list(self.key),
            "endpoints": [{"host": "127.0.0.1", "port": self.port}],
            "pid": os.getpid(),
            "daemon_ver": "0.17.41",
        }
        path.write_text(json.dumps(conn_info), encoding="utf-8")
        path.chmod(0o600)


class TestSubcQueryWireIntegration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bin_path = get_subc_query_bin()

    def test_wire_query_live_catalog_positive(self):
        server = MockSubcServer()
        server.start()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                conn_path = Path(tmpdir) / "subc-connection.json"
                server.write_connection_file(conn_path)

                success, data, err = query_live_catalog(
                    conn_path, subc_query_bin=str(self.bin_path)
                )
                self.assertTrue(success, f"query_live_catalog failed: {err}")
                self.assertEqual(data.get("op"), "catalog.list")
                ready, val_err, registered = validate_catalog(data, EXPECTED_FOUR)
                self.assertTrue(ready, f"catalog validation failed: {val_err}")
                self.assertEqual(registered, EXPECTED_FOUR)
        finally:
            server.stop()

    def test_wire_query_live_catalog_repeated_module_negative(self):
        duplicated_catalog = [
            {"module_id": "thalamus", "roles": [], "control_ops": []},
            {"module_id": "thalamus", "roles": [], "control_ops": []},
            {"module_id": "thalamus", "roles": [], "control_ops": []},
            {"module_id": "thalamus", "roles": [], "control_ops": []},
        ]
        server = MockSubcServer(catalog_modules=duplicated_catalog)
        server.start()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                conn_path = Path(tmpdir) / "subc-connection.json"
                server.write_connection_file(conn_path)

                success, data, err = query_live_catalog(
                    conn_path, subc_query_bin=str(self.bin_path)
                )
                self.assertTrue(success, f"query_live_catalog failed: {err}")
                ready, val_err, registered = validate_catalog(data, EXPECTED_FOUR)
                self.assertFalse(ready)
                self.assertEqual(registered, {"thalamus"})
                self.assertIn("magic-context", val_err or "")
        finally:
            server.stop()

    def test_wait_for_stack_ready_bounded_success(self):
        server = MockSubcServer()
        server.start()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                conn_path = Path(tmpdir) / "subc-connection.json"
                server.write_connection_file(conn_path)

                ready, err, registered = wait_for_stack_ready(
                    connection_file=conn_path,
                    expected_modules=EXPECTED_FOUR,
                    subc_query_bin=str(self.bin_path),
                    timeout_secs=5.0,
                    poll_interval=0.1,
                )
                self.assertTrue(ready, f"wait_for_stack_ready failed: {err}")
                self.assertEqual(registered, EXPECTED_FOUR)
        finally:
            server.stop()


class TestRealPinnedDaemonCatalogGate(unittest.TestCase):
    """Verify live catalog read-only against the actual pinned subconscious daemon.

    Runs ck-subc in an isolated temporary directory with dynamic port assignment,
    proving the actual pinned daemon produces the expected catalog.list wire response.
    Exact pinned revision is resolved and verified against Cargo.toml without skipping.
    """

    @classmethod
    def setUpClass(cls):
        cls.subc_root = get_pinned_subconscious_root()
        cls.subc_query_bin = get_subc_query_bin()

        # Build even if a file already exists; only Cargo's reported artifact is evidence
        # that this invocation produced the executable for the checked source revision.
        res = subprocess.run(
            ["cargo", "build", "--locked", "--manifest-path",
             str(cls.subc_root / "Cargo.toml"), "--bin", "ck-subc", "--message-format=json"],
            capture_output=True, text=True, timeout=180,
        )
        if res.returncode != 0:
            raise RuntimeError(f"failed to build pinned ck-subc: {res.stderr}")
        artifacts = [json.loads(line) for line in res.stdout.splitlines() if line.startswith("{")]
        binaries = [Path(a["executable"]) for a in artifacts
                    if a.get("reason") == "compiler-artifact"
                    and a.get("target", {}).get("name") == "ck-subc"
                    and a.get("executable")]
        if len(binaries) != 1 or not binaries[0].is_file():
            raise AssertionError("Cargo did not report exactly one ck-subc executable")
        cls.subc_bin = binaries[0]

    def test_live_pinned_daemon_catalog_wire_response(self):
        # Select a free ephemeral port
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        free_port = s.getsockname()[1]
        s.close()

        with tempfile.TemporaryDirectory() as tmpdir:
            tmppath = Path(tmpdir)
            cfg_dir = tmppath / "config" / "cortexkit"
            cfg_dir.mkdir(parents=True)
            data_dir = tmppath / "data"
            data_dir.mkdir(parents=True)
            run_dir = tmppath / "run"
            run_dir.mkdir(parents=True)

            # Minimal read-only config with 0 supervised modules
            cfg_file = cfg_dir / "subc.jsonc"
            cfg_file.write_text(
                json.dumps({
                    "version": 1,
                    "port": free_port,
                    "storage": {"backend": "sqlite", "data_home": str(data_dir)},
                    "modules": {},
                }),
                encoding="utf-8",
            )

            env = dict(os.environ)
            env["XDG_CONFIG_HOME"] = str(tmppath / "config")
            env["XDG_DATA_HOME"] = str(data_dir)
            env["XDG_RUNTIME_DIR"] = str(run_dir)

            proc = subprocess.Popen(
                [str(self.subc_bin)],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            try:
                conn_file = run_dir / "subc-connection.json"
                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline and not conn_file.is_file():
                    time.sleep(0.1)
                self.assertTrue(
                    conn_file.is_file(), "daemon did not write subc-connection.json"
                )

                # Live query via subc-query executable
                res = subprocess.run(
                    [str(self.subc_query_bin), str(conn_file), "catalog"],
                    capture_output=True,
                    text=True,
                    timeout=10.0,
                )
                self.assertEqual(res.returncode, 0, f"subc-query failed: {res.stderr}")
                catalog_data = json.loads(res.stdout)

                # Verify actual catalog schema matches citation
                # Note: empty module list verifies daemon wire frame; entry schema is cited from subc-control
                self.assertEqual(catalog_data["op"], "catalog.list")
                self.assertIsInstance(catalog_data["generation"], int)
                self.assertIsInstance(catalog_data["modules"], list)
                self.assertIsInstance(catalog_data["subc_ops"], list)
                self.assertIn("catalog.list", catalog_data["subc_ops"])
            finally:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5.0)
                if proc.stdout:
                    proc.stdout.close()
                if proc.stderr:
                    proc.stderr.close()


if __name__ == "__main__":
    unittest.main()
