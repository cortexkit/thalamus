#!/usr/bin/env python3
"""Run the OpenCode scaling gate on the Linux build server. Opt-in, one run at a time.

    THALAMUS_OPENCODE_BIN=/path/to/opencode-1.18.35 \\
        python3 probes/opencode-scaling/drive.py all --release --out <evidence dir>

`all` runs, for every N (default 1,000 and 150,000; W defaults to 1,000):

- `stock`: real OpenCode on a copy of a cached session its own `opencode import` wrote,
  no plugin, driven by this script. Above W the session ends in an imported compaction
  marker before the same W messages: OpenCode's own cost behind a marker, a reference.
- `runner`: the module's ignored test
  `runner::scaling_tests::real_opencode1_scaling_step_cost`, once per N, which seeds its
  own host through `opencode import`, cuts above W through the runner's normal cut path,
  drives the same turns through the real runner and our plugin (wrapped by
  `timed-plugin.mjs`) and records the module's per-step counters. `--release` builds it
  in release mode.

then `report` turns the raw evidence into `report.json` and `report.md`.

Each N/mode pair writes one raw folder `<out>/<mode>-n<N>/`:

    manifest.json   the seeded session's manifest (seed.py)
    model.json      every model request: arrival/finish times, size, RSS samples
    meta.json       mode, N, W, K, turns, each prompt's send/finish time and result, and
                    `outcome`/`cause`: how the run ended (completed, or why it stopped)
    hooks.jsonl     runner only: time inside the transform hook per call
    module.json     runner only: the module's counters per request
    run.json        runner only: the test's exit code, duration and leftover processes

Every turn is bounded by `--turn-timeout` and each N's run by `--budget`; a turn that
does not finish ends that N's measurement with its cause recorded, and the next N runs.

Everything runs in private folders under `--root` (default `<repo>/target/opencode-scaling`)
or the test's own scratch folder, with an allowlisted environment; the model is on
loopback, port 9999 is refused, and the operator's OpenCode home and database are never
read.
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
# The window the runner keeps after its cut, and the whole of the smallest session.
DEFAULT_W = 1_000
DEFAULT_K = 8
DEFAULT_TURNS = 12
# Seconds. The runner's run goes through libtest, which has no time limit of its own, so
# the driver stops it `RUNNER_GRACE` after its budget; the 150,000-message import alone
# takes several minutes.
DEFAULT_TURN_TIMEOUT = 300
DEFAULT_BUDGET = 2_400
RUNNER_GRACE = 600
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
    """Stop one child this driver started, through the handle that reserves its pid.

    The process group is not signalled: its other members were started by the child, and
    none of them was recorded when it started. A child that outlives a SIGKILL is reported
    instead of being signalled again after its pid has been released by the reap.
    """
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=15)
        return
    except subprocess.TimeoutExpired:
        pass
    process.kill()
    try:
        process.wait(timeout=15)
    except subprocess.TimeoutExpired:
        print(f"child {process.pid} survived SIGKILL; reporting it, not signalling its group",
              file=sys.stderr)


def profile_of(args, n: int) -> seed.Profile:
    """A stock run's session. Above the window, it ends in a compaction marker that
    OpenCode's import wrote, leaving the same W messages the runner's cut leaves: the
    stock reference for what OpenCode itself costs behind a marker."""
    return seed.Profile(n, args.w, args.seed, large_every=args.large_every, marker=n > args.w)


def build_turns(n: int, k: int) -> int:
    """History turns that give a session at least `n` messages when each turn is a user
    message and `k` assistant steps; the runner test's `build_turns` is the same rule."""
    return -(-n // (k + 1))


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
            "seed": args.seed, "history": args.history, "turn_timeout_s": args.turn_timeout,
            "budget_s": args.budget, "outcome": "running", "warmups": [], "prompts": []}

    def save() -> None:
        (out / "meta.json").write_text(json.dumps(meta, indent=2))

    def end(outcome: str, cause: str = "") -> None:
        meta.update(outcome=outcome, cause=cause)
        save()

    save()
    if args.history == "turns":
        # A fresh private sandbox; the history is built below from real turns.
        manifest = {"history": "turns", "n": n, "build_turns": build_turns(n, args.k)}
        sandbox = args.root.resolve() / "sandbox"
        seed.fresh_sandbox(sandbox)
    else:
        manifest = seed.build(binary, args.root, profile_of(args, n))
        sandbox = seed.materialize(args.root, manifest)
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2))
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
        query = "?" + urllib.parse.urlencode({"directory": str(sandbox / "project")})
        if args.history == "turns":
            _, created = http(f"{base}/session{query}", "POST", {}, auth=auth)
            session = created["id"]
        else:
            session = manifest["session_id"]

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

        if args.history == "turns":
            # The same history turns the runner test sends: a user message and K steps each.
            built = time.monotonic()
            count = build_turns(n, args.k)
            for index in range(count):
                result = prompt(f"SCALING_TURN build-{index}")
                if result["state"] != "completed":
                    end("history_failed", f"history turn {index} ended {result['state']}: {result['cause']}")
                    return out
            meta["built"] = {"turns": count, "seconds": round(time.monotonic() - built, 1)}
            save()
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
    """The libtest command for one runner run. `--release` builds the test as shipped
    (no debug assertions); the run records which build it was in `meta.json`."""
    command = ["cargo", "test"]
    if release:
        command.append("--release")
    return command + ["--locked", "-p", "thalamus-harness-module", "--lib", "--",
                      "--ignored", "--exact", TEST, "--nocapture"]


def runner_env(args, binary: Path, n: int) -> dict:
    env = dict(os.environ)
    env.update({
        "THALAMUS_OPENCODE_BIN": str(binary),
        "THALAMUS_SCALING_OUT": str(args.out.resolve()),
        "THALAMUS_SCALING_N": str(n),
        "THALAMUS_SCALING_W": str(args.w),
        "THALAMUS_SCALING_K": str(args.k),
        "THALAMUS_SCALING_TURNS": str(args.turns),
        "THALAMUS_SCALING_SEED": str(args.seed),
        "THALAMUS_SCALING_LARGE_EVERY": str(args.large_every),
        "THALAMUS_SCALING_HISTORY": args.history,
        "THALAMUS_SCALING_POLL_MS": str(args.poll_ms),
        "THALAMUS_SCALING_TURN_TIMEOUT": str(int(args.turn_timeout)),
        "THALAMUS_SCALING_BUDGET": str(int(args.budget)),
    })
    return env


def readable_identities(scratch_root: Path | None) -> dict[int, dict]:
    """Processes in this run's host records whose creation identity can still be read.

    A host record names a pid, a process group and a start time the module wrote when it
    launched the host. Only a record whose live process still matches its own recorded
    start time and leads the recorded group counts as proof; a record that cannot be read
    is dropped. Without a scratch folder nothing is read at all: a scan of the table would
    find other runs' hosts, and none of those was created by this driver.
    """
    if scratch_root is None:
        return {}
    proven = {}
    for record in (scratch_root / "hosts").glob("*.json"):
        try:
            data = json.loads(record.read_text())
            pid = int(data["process"]["pid"])
            group = int(data["process"]["group"])
            start = data["process"]["start_time"]
        except (OSError, ValueError, KeyError, TypeError):
            continue
        if pid <= 1 or group != pid:
            continue
        identity = process_identity(pid)
        if identity and identity["start_time"] == start and identity["pgid"] == pid:
            proven[pid] = {"pid": pid, "pgid": group, "start_time": start,
                           "command": str(data["process"].get("command") or "")[:300]}
    return proven


def process_identity(pid: int) -> dict | None:
    """Start time and process group of `pid`, or None when it cannot be read.

    `ps` reports both in one row, so the start time and the group belong to the same
    observation rather than to two samples taken at different moments.
    """
    result = subprocess.run(["ps", "-p", str(pid), "-o", "lstart=,pgid="], capture_output=True, text=True)
    if result.returncode != 0:
        return None
    line = result.stdout.strip()
    if not line:
        return None
    start, _, group = line.rpartition(" ")
    if not start or not group.isdigit():
        return None
    return {"start_time": " ".join(start.split()), "pgid": int(group)}


def survivors(scratch_root: Path | None) -> list[dict]:
    """Processes this run launched that are still running, proven by a readable host record.

    Every returned process matches a start time the module recorded when it launched that
    host, so the driver knows it created it. Nothing is found by a name in a command line:
    an argument is a string any program may carry, and other scaling runs' processes are
    not this run's to stop.
    """
    return [dict(row, reason="recorded at launch, identity re-read now")
            for row in readable_identities(scratch_root).values()]


def reap(scratch_root: Path | None, wait_s: float = 15) -> list[dict]:
    """Wait for this run's hosts to stop on their own, then signal the ones still proven.

    owner-watch.sh stops its server within about three seconds of its owner's death, so
    anything left after `wait_s` outlived the run. Each survivor is signalled by its own
    pid after its recorded start time was re-read, and never by process group. Whatever
    cannot be proven is returned unsignalled so the run can report it.
    """
    deadline = time.monotonic() + wait_s
    while True:
        left = survivors(scratch_root)
        if not left or time.monotonic() > deadline:
            break
        time.sleep(0.5)
    stopped = []
    for row in left:
        identity = process_identity(row["pid"])
        if not identity or identity["start_time"] != row["start_time"]:
            row["reason"] = "start time changed before the signal; left alone"
            stopped.append(row)
            continue
        try:
            os.kill(row["pid"], signal.SIGKILL)
        except ProcessLookupError:
            pass
        stopped.append(row)
    unproven = survivors(scratch_root) if scratch_root is not None else []
    if unproven:
        print(f"{len(unproven)} scaling processes could not be proven this run's; reporting them",
              file=sys.stderr)
    return stopped + [dict(row, reason="identity could not be proven; not signalled") for row in unproven]


def run_runner(args, binary: Path, ns: list[int]) -> None:
    """The runner runs through the module's ignored test, which owns the in-process runner.

    One test run per N, so a stalled N cannot stop the next one. The test seeds its own
    host, so nothing is built here. libtest has no time limit, so a run still going
    `RUNNER_GRACE` seconds past its budget is stopped: cargo and the test binary run in a
    process group this driver created for them, and that group is killed. A failed or
    killed run is recorded in `<out>/runner-n<N>/run.json` and the next N still runs."""
    # A server left by an earlier killed run is not this run's to stop: the driver records
    # what it launched, and nothing here searches the process table for other runs.
    for n in ns:
        print(f"runner run, N={n}", flush=True)
        folder = args.out / f"runner-n{n}"
        folder.mkdir(parents=True, exist_ok=True)
        started = time.monotonic()
        child = subprocess.Popen(runner_command(args.release), cwd=REPO,
                                 env=runner_env(args, binary, n), start_new_session=True)
        timed_out = False
        try:
            returncode = child.wait(timeout=args.budget + RUNNER_GRACE)
        except subprocess.TimeoutExpired:
            timed_out = True
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            returncode = child.wait()
        # The test may have been killed before its own cleanup ran; its servers must not be
        # left running, and any that were are recorded as a failure of the run.
        meta = report.read_json(folder / "meta.json") or {}
        scratch = Path(meta["scratch_root"]) if meta.get("scratch_root") else None
        left = reap(scratch)
        if scratch is not None and not survivors(scratch) and scratch.is_dir():
            shutil.rmtree(scratch, ignore_errors=True)
        (folder / "run.json").write_text(json.dumps({
            "runner": "cargo test", "exit_code": returncode, "timed_out": timed_out,
            "seconds": round(time.monotonic() - started, 1),
            "release": args.release, "scratch_root": str(scratch) if scratch else None,
            "survivors": left}, indent=2))
        signalled = [row for row in left if "reason" not in row]
        if left:
            print(f"runner run N={n}: {len(left)} processes outlived it, "
                  f"{len(signalled)} signalled after re-reading their recorded start time", flush=True)
        if returncode != 0:
            print(f"runner run N={n} failed (exit {returncode}); continuing", flush=True)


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
    parser.add_argument("--large-every", type=int, default=seed.Profile.large_every,
                        help="one tool output in this many is 128 KiB")
    parser.add_argument("--history", choices=("import", "turns", "head"), default="import",
                        help="seed the session through `opencode import` (and cut above W), "
                             "build it from real scripted turns, or (runner only) adopt a "
                             "seeded head whose own marker leaves W after it")
    parser.add_argument("--poll-ms", type=int, default=50,
                        help="how often the runner test reads a turn's run.status")
    parser.add_argument("--turn-timeout", type=float, default=DEFAULT_TURN_TIMEOUT,
                        help="seconds any one turn may take")
    parser.add_argument("--budget", type=float, default=DEFAULT_BUDGET,
                        help="seconds one N's run may take; the driver stops a runner run RUNNER_GRACE seconds past it")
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
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from probes.linux_resource_watchdog import guard_entrypoint
    guard_entrypoint(__file__, "opencode-scaling")
    sys.exit(main())
