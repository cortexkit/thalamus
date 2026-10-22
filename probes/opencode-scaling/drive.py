#!/usr/bin/env python3
"""Run the OpenCode scaling benchmark on this Mac. Opt-in, one run at a time.

    THALAMUS_OPENCODE_BIN=/path/to/opencode-1.18.35 \\
        python3 probes/opencode-scaling/drive.py all --out <evidence dir>

`all` runs, for every N (default 1,000 and 150,000):

- `stock`: real OpenCode on a copy of the cached seeded folder, no plugin, driven by
  this script. This is OpenCode's own cost: 1.18.35 reads the session's whole history
  on every step (`MessageV2.stream`, packages/opencode/src/session/message-v2.ts:482-503).
- `runner`: the module's ignored test
  `runner::scaling_tests::real_opencode1_scaling_step_cost`, once per N, which drives the
  same turns through the real runner and our plugin (wrapped by `timed-plugin.mjs`) and
  records the module's per-step counters. `--release` builds it in release mode.

then `report` turns the raw evidence into `report.json` and `report.md`.

Each N/mode pair writes one raw folder `<out>/<mode>-n<N>/`:

    manifest.json   the seeded folder's manifest (seed.py)
    model.json      every model request: arrival/finish times, size, RSS samples
    meta.json       mode, N, W, K, turns, each prompt's send/finish time and result, and
                    `outcome`/`cause`: how the run ended (completed, or why it stopped)
    hooks.jsonl     runner only: time inside the transform hook per call
    module.json     runner only: the module's counters per shim step request
    nextest.json    runner only: the test's exit code and duration

Every turn is bounded by `--turn-timeout` and each N's run by `--budget`; a turn that
does not finish ends that N's measurement with its cause recorded, and the next N runs.

Everything runs in private folders under `--root` (default `<repo>/target/opencode-scaling`)
with an allowlisted environment; the model is on loopback, port 9999 is refused, and the
operator's OpenCode home and database are never read.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
sys.path.insert(0, str(HERE))
import report  # noqa: E402
import seed  # noqa: E402

DEFAULT_NS = (1_000, 150_000)
DEFAULT_W = 200
DEFAULT_K = 8
DEFAULT_TURNS = 4
# Seconds. The runner's run goes through nextest, which stops a test at 900 s
# (.config/nextest.toml); a 720 s budget leaves room for the host's start and cleanup.
DEFAULT_TURN_TIMEOUT = 150
DEFAULT_BUDGET = 720
WARMUPS = 2


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return seed.refuse_port(sock.getsockname()[1])


def start_model(steps: int) -> tuple[subprocess.Popen, int]:
    process = subprocess.Popen([sys.executable, str(HERE / "fake_model.py"), "--steps", str(steps)],
                               stdout=subprocess.PIPE, text=True, start_new_session=True)
    port = seed.refuse_port(int(process.stdout.readline().strip()))
    return process, port


def http(url: str, method: str = "GET", body=None, auth: str | None = None, timeout: float = 30):
    if urllib.parse.urlsplit(url).port == 9999:
        raise RuntimeError("refusing the operator's port 9999")
    headers = {"Content-Type": "application/json"}
    if auth:
        headers["Authorization"] = auth
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        raw = response.read()
        return response.status, (json.loads(raw) if raw else None)


def stop(process: subprocess.Popen | None) -> None:
    """Stop a child started in its own process group, and everything it started."""
    if process is None or process.poll() is not None:
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
        process.wait(timeout=15)
    except (ProcessLookupError, subprocess.TimeoutExpired):
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait(timeout=15)


def profile_of(args, n: int) -> seed.Profile:
    return seed.Profile(n, args.w, args.seed)


def run_stock(args, binary: Path, n: int) -> Path:
    """One stock run: real OpenCode, no plugin, on a fresh copy of the seeded folder.

    Bounded like the runner's run: every prompt has `--turn-timeout`, the run `--budget`,
    a prompt that fails or times out ends the measurement, and `meta.json` is saved after
    every prompt with `outcome` and `cause` saying how the run ended."""
    out = args.out / f"stock-n{n}"
    out.mkdir(parents=True, exist_ok=True)
    for stale in ("meta.json", "model.json", "manifest.json"):
        (out / stale).unlink(missing_ok=True)
    meta = {"mode": "stock", "n": n, "w": args.w, "k": args.k, "turns": args.turns,
            "seed": args.seed, "turn_timeout_s": args.turn_timeout, "budget_s": args.budget,
            "outcome": "running", "warmups": [], "prompts": []}

    def save() -> None:
        (out / "meta.json").write_text(json.dumps(meta, indent=2))

    def end(outcome: str, cause: str = "") -> None:
        meta.update(outcome=outcome, cause=cause)
        save()

    save()
    manifest = seed.build(binary, args.root, profile_of(args, n))
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2))
    sandbox = seed.materialize(args.root, manifest)
    model, model_port = start_model(args.k)
    server = None
    log = None
    deadline = time.monotonic() + args.budget
    try:
        (sandbox / "opencode.json").write_text(json.dumps(seed.opencode_config(model_port), indent=2))
        port = free_port()
        password = secrets.token_urlsafe(24)
        env = seed.private_env(sandbox)
        env["OPENCODE_SERVER_PASSWORD"] = password
        log = open(out / "opencode.log", "w")
        server = subprocess.Popen(
            [str(binary), "serve", "--hostname", "127.0.0.1", "--port", str(port), "--print-logs"],
            cwd=sandbox / "project", env=env, stdout=log, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, start_new_session=True)
        meta["opencode_pid"] = server.pid
        base = f"http://127.0.0.1:{port}"
        auth = "Basic " + base64.b64encode(f"opencode:{password}".encode()).decode()
        ready_by = time.monotonic() + 120
        while True:
            try:
                if http(base + "/global/health", auth=auth, timeout=5)[0] == 200:
                    break
            except (urllib.error.URLError, ConnectionError, OSError):
                pass
            if server.poll() is not None or time.monotonic() > ready_by:
                end("host_unready", f"OpenCode did not become ready; see {out / 'opencode.log'}")
                return out
            time.sleep(0.25)
        http(f"http://127.0.0.1:{model_port}/control", "POST", {"pids": {"opencode": server.pid}})
        session = manifest["session_id"]
        query = "?" + urllib.parse.urlencode({"directory": str(sandbox / "project")})

        def prompt(text: str) -> dict:
            limit = max(1.0, min(args.turn_timeout, deadline - time.monotonic()))
            body = {"parts": [{"type": "text", "text": text}], "agent": "build",
                    "model": {"providerID": seed.PROVIDER_ID, "modelID": seed.MODEL_ID}}
            sent = time.time_ns()
            try:
                status, reply = http(f"{base}/session/{session}/message{query}", "POST", body,
                                     auth=auth, timeout=limit)
                info = (reply or {}).get("info", {})
                result = {"status": status, "finish": info.get("finish"), "error": info.get("error")}
                ok = status == 200 and not info.get("error")
                result["state"] = "completed" if ok else "failed"
                result["cause"] = "" if ok else f"HTTP {status}, error {info.get('error')}"
            except (urllib.error.URLError, OSError) as error:
                timed_out = "timed out" in str(error)
                result = {"status": None, "error": str(error),
                          "state": "timed_out" if timed_out else "failed",
                          "cause": f"no answer within {limit:.0f} s" if timed_out else str(error)}
            return {"text": text, "sent_ns": sent, "ended_ns": time.time_ns(), "limit_s": limit,
                    **result}

        # Warm-up turns are not measured: they load OpenCode's code paths and caches once.
        for index in range(WARMUPS):
            warm = prompt(f"SCALING_WARMUP {index}")
            meta["warmups"].append(warm)
            save()
            if warm["state"] != "completed":
                end("warmup_failed", f"warm-up {index} ended {warm['state']}: {warm['cause']}; "
                                     "the measured turns were skipped")
                return out
        for turn in range(args.turns):
            label = f"stock-n{n}-t{turn}"
            result = {"label": label, **prompt(f"SCALING_TURN {label}")}
            meta["prompts"].append(result)
            save()
            if result["state"] != "completed":
                end("turn_failed", f"measured turn {turn} ended {result['state']}: {result['cause']}")
                return out
        end("completed")
    finally:
        try:
            _, model_log = http(f"http://127.0.0.1:{model_port}/log", timeout=30)
            (out / "model.json").write_text(json.dumps(model_log, indent=2))
        except (urllib.error.URLError, OSError):
            pass
        if meta["outcome"] == "running":
            end("aborted", "the driver stopped with an error before the run ended")
        stop(server)
        stop(model)
        if log is not None:
            log.close()
    return out


TEST = "runner::scaling_tests::real_opencode1_scaling_step_cost"


def runner_command(release: bool) -> list[str]:
    """The nextest command for one runner run. `--release` builds the test as shipped
    (no debug assertions); the run records which build it was in `meta.json`."""
    command = ["cargo", "nextest", "run"]
    if release:
        command.append("--release")
    return command + ["--locked", "-p", "thalamus-harness-module", "--lib",
                      "--run-ignored", "only", "--no-capture", "-E", f"test(={TEST})"]


def runner_env(args, binary: Path, n: int) -> dict:
    env = dict(os.environ)
    env.update({
        "THALAMUS_OPENCODE_BIN": str(binary),
        "THALAMUS_SCALING_OUT": str(args.out.resolve()),
        "THALAMUS_SCALING_ROOT": str(args.root.resolve()),
        "THALAMUS_SCALING_N": str(n),
        "THALAMUS_SCALING_W": str(args.w),
        "THALAMUS_SCALING_K": str(args.k),
        "THALAMUS_SCALING_TURNS": str(args.turns),
        "THALAMUS_SCALING_SEED": str(args.seed),
        "THALAMUS_SCALING_TURN_TIMEOUT": str(int(args.turn_timeout)),
        "THALAMUS_SCALING_BUDGET": str(int(args.budget)),
    })
    return env


# Every scaling test run keeps its private host under a scratch folder with this in its
# name (crates/thalamus-harness-module/tests/support/scratch.rs names it), and starts the
# host through owner-watch.sh with that folder on the command line.
SCRATCH_MARK = "harness-real-opencode1-scaling-"


def process_table() -> list[tuple[int, int, str]]:
    """(pid, process group, command line) of every process this user can see."""
    out = subprocess.run(["ps", "-e", "-o", "pid=,pgid=,args="], capture_output=True, text=True,
                         check=True).stdout
    table = []
    for line in out.splitlines():
        fields = line.split(None, 2)
        if len(fields) >= 2 and fields[0].isdigit() and fields[1].isdigit():
            table.append((int(fields[0]), int(fields[1]), fields[2] if len(fields) == 3 else ""))
    return table


def survivors(scratch_root: Path | None) -> list[dict]:
    """Processes of the rig's private OpenCode servers that are still running.

    A server is found two ways: by the process group its host record names
    (`<scratch>/hosts/*.json`, which the module writes before OpenCode serves), and by the
    group of any owner-watch.sh launcher whose command line names the scratch folder. With
    no scratch folder, any launcher from any scaling run counts."""
    groups = set()
    if scratch_root is not None:
        for record in (scratch_root / "hosts").glob("*.json"):
            try:
                groups.add(int(json.loads(record.read_text())["process"]["group"]))
            except (OSError, ValueError, KeyError, TypeError):
                pass
    mark = str(scratch_root) if scratch_root is not None else SCRATCH_MARK
    table = process_table()
    for _, pgid, command in table:
        if "owner-watch.sh" in command and mark in command:
            groups.add(pgid)
    groups.discard(os.getpgrp())
    return [{"pid": pid, "pgid": pgid, "command": command[:300]}
            for pid, pgid, command in table if pgid in groups]


def reap(scratch_root: Path | None, wait_s: float = 15) -> list[dict]:
    """Wait for the rig's servers to stop on their own, then kill any still running.

    owner-watch.sh stops its server within about three seconds of its owner's death, so
    anything left after `wait_s` outlived the run; it is killed and returned."""
    deadline = time.monotonic() + wait_s
    while True:
        left = survivors(scratch_root)
        if not left or time.monotonic() > deadline:
            break
        time.sleep(0.5)
    for pgid in sorted({p["pgid"] for p in left}):
        try:
            os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
    return left


def run_runner(args, binary: Path, ns: list[int]) -> None:
    """The runner runs through the module's ignored test, which owns the in-process runner.

    One nextest run per N, so each N has nextest's whole 900 s limit and a stalled N cannot
    stop the next one. The seeded folders are built here first, outside that limit, so the
    test only copies them. A failed or killed run is recorded in `<out>/runner-n<N>/
    nextest.json` and the next N still runs."""
    for n in ns:
        seed.build(binary, args.root, profile_of(args, n))
    # A server left by an earlier killed run would share this machine with the new ones.
    earlier = reap(None, wait_s=0)
    if earlier:
        print(f"killed {len(earlier)} processes left by an earlier scaling run", flush=True)
    for n in ns:
        print(f"runner run, N={n}", flush=True)
        folder = args.out / f"runner-n{n}"
        folder.mkdir(parents=True, exist_ok=True)
        started = time.monotonic()
        result = subprocess.run(runner_command(args.release), cwd=REPO, env=runner_env(args, binary, n))
        # The test may have been killed before its own cleanup ran; its servers must not be
        # left running, and any that were are recorded as a failure of the run.
        meta = report.read_json(folder / "meta.json") or {}
        scratch = Path(meta["scratch_root"]) if meta.get("scratch_root") else None
        left = reap(scratch)
        if scratch is not None and not left and scratch.is_dir():
            shutil.rmtree(scratch, ignore_errors=True)
        (folder / "nextest.json").write_text(json.dumps({
            "exit_code": result.returncode, "seconds": round(time.monotonic() - started, 1),
            "release": args.release, "scratch_root": str(scratch) if scratch else None,
            "survivors": left}, indent=2))
        if left:
            print(f"runner run N={n}: {len(left)} processes of its OpenCode server outlived it "
                  "and were killed", flush=True)
        if result.returncode != 0:
            print(f"runner run N={n} failed (exit {result.returncode}); continuing", flush=True)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=("stock", "runner", "all", "report"))
    parser.add_argument("--out", type=Path, required=True, help="evidence folder")
    parser.add_argument("--root", type=Path, default=seed.default_root())
    parser.add_argument("--n", type=int, action="append", help="session length; repeatable")
    parser.add_argument("--w", type=int, default=DEFAULT_W)
    parser.add_argument("--k", type=int, default=DEFAULT_K, help="model steps per measured turn")
    parser.add_argument("--turns", type=int, default=DEFAULT_TURNS, help="measured turns per run")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--turn-timeout", type=float, default=DEFAULT_TURN_TIMEOUT,
                        help="seconds any one turn may take")
    parser.add_argument("--budget", type=float, default=DEFAULT_BUDGET,
                        help="seconds one N's run may take; the runner's must fit nextest's 900 s")
    parser.add_argument("--release", action="store_true",
                        help="build the module test in release mode, as shipped")
    args = parser.parse_args(argv)
    ns = args.n or list(DEFAULT_NS)
    args.out.mkdir(parents=True, exist_ok=True)
    if args.command != "report":
        binary = os.environ.get("THALAMUS_OPENCODE_BIN")
        if not binary:
            parser.error("set THALAMUS_OPENCODE_BIN to the OpenCode 1.18.35 binary")
        binary = Path(binary)
        if args.command in ("stock", "all"):
            for n in ns:
                print(f"stock run, N={n}", flush=True)
                try:
                    run_stock(args, binary, n)
                except Exception as error:  # one N's failure must not stop the next N
                    print(f"stock run N={n} failed: {error}; continuing", flush=True)
        if args.command in ("runner", "all"):
            run_runner(args, binary, ns)
    if args.command in ("report", "all"):
        result = report.write(args.out)
        print(f"wrote {result['json']} and {result['markdown']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
