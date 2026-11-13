#!/usr/bin/env python3
"""Measure real Pi RPC sessions using only private folders and a loopback model."""
import argparse
import concurrent.futures
import ctypes
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
import traceback

HERE = Path(__file__).resolve().parent
# Reuse the loopback server and RPC client without installing the probe directory as a package.
sys.path.insert(0, str(HERE.parent / "pi"))
import mock_provider  # pyright: ignore[reportMissingImports]
from probe import Rpc  # pyright: ignore[reportMissingImports]


def wait_for(predicate, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.001)
    raise TimeoutError("measurement condition not reached")


def entries(path):
    if not path or not Path(path).exists():
        return []
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line]


def inventory(folder):
    result = []
    for path in sorted(folder.rglob("*")):
        stat = path.stat()
        item = {"path": str(path.relative_to(folder)), "size": stat.st_size,
                "mtime_ns": stat.st_mtime_ns, "directory": path.is_dir()}
        if path.is_file():
            item["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        result.append(item)
    return result


class AgentWatch:
    """Record transient root-directory lock files, not just final directory contents."""
    def __init__(self, folder):
        libc = ctypes.CDLL(None, use_errno=True)
        self.fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if self.fd < 0:
            raise OSError(ctypes.get_errno(), "inotify_init1")
        # Writes, metadata changes, closes, moves, creates and deletes.
        if libc.inotify_add_watch(self.fd, os.fsencode(folder), 0x00000FCE) < 0:
            os.close(self.fd)
            raise OSError(ctypes.get_errno(), "inotify_add_watch")
        self.events = []

    def drain(self):
        while True:
            try:
                data = os.read(self.fd, 65536)
            except BlockingIOError:
                break
            at = 0
            while at < len(data):
                _, mask, cookie, length = struct.unpack_from("iIII", data, at)
                name = data[at + 16:at + 16 + length].split(b"\0", 1)[0].decode()
                self.events.append({"name": name, "mask": hex(mask), "cookie": cookie})
                at += 16 + length
        return self.events

    def close(self):
        self.drain()
        os.close(self.fd)


class Rig:
    def __init__(self, root, port):
        self.root = root
        self.home, self.agent, self.work = [root / name for name in ("home", "agent", "work")]
        for folder in (self.home, self.agent, self.work, root / "sessions", root / "tmp"):
            folder.mkdir(parents=True)
        (self.agent / "auth.json").write_text("{}\n")
        (self.agent / "models.json").write_text(json.dumps({"providers": {"probe": {
            "baseUrl": f"http://127.0.0.1:{port}/v1", "api": "openai-completions",
            "apiKey": "probe-fake-key", "models": [{"id": "probe", "name": "Probe",
                "contextWindow": 32768, "maxTokens": 1024, "input": ["text"], "reasoning": False}],
        }}}))
        (self.agent / "settings.json").write_text(json.dumps({
            "defaultProvider": "probe", "defaultModel": "probe", "cacheWarming": "off",
            "compaction": {"enabled": False}, "retry": {"enabled": False},
        }))

    def env(self):
        node = shutil.which("node")
        if node is None:
            raise RuntimeError("node is required to launch Pi")
        return {"PATH": str(Path(node).parent) + ":/usr/bin:/bin",
                "HOME": str(self.home), "TMPDIR": str(self.root / "tmp"), "LANG": "C.UTF-8",
                "PI_CODING_AGENT_DIR": str(self.agent), "PI_OFFLINE": "1",
                "PI_SKIP_VERSION_CHECK": "1", "PI_TELEMETRY": "0"}


class Pi:
    def __init__(self, binary, rig, label, flags, records, no_tools=False):
        self.rig = rig
        self.log = rig.root / f"{label}.extension.jsonl"
        self.stderr_path = rig.root / f"{label}.stderr"
        self.stderr = self.stderr_path.open("wb")
        self.record = {"label": label, "cwd": str(rig.work), "flags": flags}
        records.append(self.record)
        self.argv = [str(binary), "--mode", "rpc", *flags, "--no-extensions", "--extension",
                     str(HERE / "extension.mjs"), "--no-skills", "--no-prompt-templates",
                     "--no-context-files", "--no-mcp", "--no-approve", "--offline",
                     "--provider", "probe", "--model", "probe"]
        env = rig.env() | {"SESSIONS_PROBE_LOG": str(self.log),
                           "SESSIONS_PROBE_NO_TOOLS": "1" if no_tools else "0"}
        self.record.update(argv=self.argv, env=env)
        self.started_ns = time.monotonic_ns()
        self.process = subprocess.Popen(self.argv, env=env, cwd=rig.work, stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=self.stderr)
        assert self.process.stdin is not None and self.process.stdout is not None
        self.stdin, self.stdout = self.process.stdin, self.process.stdout
        self.record.update(pid=self.process.pid, started_ns=self.started_ns,
                           spawned_ns=time.monotonic_ns())
        self.rpc = Rpc(self.process, label)
        self.ready_id = self.rpc.post({"type": "get_state"})

    def ready(self):
        response = self.rpc.response(self.ready_id, timeout=30)
        at = self.rpc.responses[self.ready_id][0]
        hook = wait_for(lambda: next((e for e in entries(self.log) if e["kind"] == "session_start"), None))
        self.record.update(first_state=response, session_start=hook,
                           hook_ms=round((int(hook["monotonic_ns"]) - self.started_ns) / 1e6, 3),
                           state_ms=round(at * 1000 - self.started_ns / 1e6, 3))
        if not response.get("success"):
            raise RuntimeError(f"get_state failed: {response}")
        return response["data"]

    def snapshot(self):
        state = self.rpc.send({"type": "get_state"})
        path = state.get("data", {}).get("sessionFile")
        return {"state": state, "file_exists": bool(path and Path(path).exists()),
                "entries": entries(path)}

    def turn(self, message, hold=False):
        mark = self.rpc.mark()
        held = None
        if hold:
            mock_provider.Mock.arrived.clear()
            mock_provider.Mock.release.clear()
            mock_provider.Mock.hold_next = True
        prompt_id = self.rpc.post({"type": "prompt", "message": message})
        if hold:
            try:
                if not mock_provider.Mock.arrived.wait(20):
                    raise TimeoutError("stand-in did not receive held request")
                held = self.snapshot()
            finally:
                mock_provider.Mock.release.set()
        response = self.rpc.response(prompt_id, timeout=30)
        _, ended = self.rpc.wait_settled(mark, timeout=30)
        if not response.get("success") or ended is None:
            raise RuntimeError(f"prompt failed or did not settle: {response}")
        result = self.snapshot()
        if not any(e.get("message", {}).get("role") == "assistant" for e in result["entries"]):
            raise RuntimeError(f"no persisted assistant: {result}")
        if hold:
            result["held_before_reply"] = held
        return result

    def close(self):
        if self.process.poll() is None:
            try:
                self.stdin.close()
            except BrokenPipeError:
                pass
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.terminate()
                try:
                    self.process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=5)
        self.rpc.reader.join(timeout=2)
        self.stderr.close()
        self.record.update(exit_code=self.process.returncode, stderr=self.stderr_path.read_text(),
                           extension=entries(self.log), events=self.rpc.events,
                           responses=self.rpc.responses)
        for stream in (self.stdout, self.stdin):
            if not stream.closed:
                stream.close()


class FileWatch:
    def __init__(self, path):
        self.path = path
        self.first = None
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        while not self.done.is_set():
            if self.path.exists():
                self.first = {"monotonic_ns": time.monotonic_ns(), "size": self.path.stat().st_size}
                return
            self.done.wait(0.001)

    def close(self):
        self.done.set()
        self.thread.join()


def model_requests():
    with mock_provider.Mock.lock:
        return list(mock_provider.Mock.requests)


def chosen_ids(start, rig, result):
    result["chosen_id"] = []
    for label, chosen in (("uuid", "019ad75a-6c00-7000-8000-000000000001"), ("word", "shortword")):
        area = rig("id-" + label)
        directory = area.root / "sessions"
        flags = ["--session-dir", str(directory), "--session-id", chosen]
        item = {"chosen_id": chosen, "files_before": sorted(p.name for p in directory.iterdir())}
        result["chosen_id"].append(item)
        process = start(area, "id-" + label, flags)
        try:
            item["ready"] = process.ready()
            item["before_prompt"] = process.snapshot()
            item["files_at_ready"] = sorted(p.name for p in directory.iterdir())
            item["after_turn"] = process.turn("CHOSEN_ID_" + label, hold=True)
            item["files_after_turn"] = sorted(p.name for p in directory.iterdir())
            process.close()
            process = start(area, "id-" + label + "-resume", flags)
            item["resume_state"] = process.ready()
            item["resume"] = process.snapshot()
            item["resume_messages"] = process.rpc.send({"type": "get_messages"})
            item["files_after_resume"] = sorted(p.name for p in directory.iterdir())
        except (EOFError, TimeoutError, RuntimeError) as error:
            item["error"] = str(error)
        finally:
            process.close()


def measure(binary, root, port, result, only=None):
    owned = []
    records = result["processes"]

    def rig(name):
        return Rig(root / name, port)

    def start(area, label, flags=None, **kwargs):
        process = Pi(binary, area, label, flags or ["--session", str(area.root / "sessions/session.jsonl")],
                     records, **kwargs)
        owned.append(process)
        return process

    try:
        if only == "chosen-ids":
            chosen_ids(start, rig, result)
            return
        area = rig("explicit")
        path = area.root / "sessions/session.jsonl"
        watcher = FileWatch(path)
        process = start(area, "explicit-first")
        try:
            process.ready()
            before = process.snapshot()
            mock_provider.Mock.arrived.clear()
            mock_provider.Mock.release.clear()
            mock_provider.Mock.hold_next = True
            mark = process.rpc.mark()
            prompt_id = process.rpc.post({"type": "prompt", "message": "EXPLICIT_SESSION_FIRST_TURN"})
            if not mock_provider.Mock.arrived.wait(20):
                raise TimeoutError("stand-in did not receive held first request")
            held = process.snapshot()
            mock_provider.Mock.release.set()
            prompt = process.rpc.response(prompt_id, timeout=30)
            _, ended = process.rpc.wait_settled(mark, timeout=30)
            if not prompt.get("success") or ended is None:
                raise RuntimeError("explicit first turn did not settle")
            after = process.snapshot()
        finally:
            mock_provider.Mock.release.set()
            watcher.close()
            process.close()
        result["explicit"] = {"path": str(path), "before_prompt": before,
                              "request_held_before_reply": held, "after_reply": after,
                              "first_file_observed": watcher.first}
        process = start(area, "explicit-resume")
        process.ready()
        result["explicit"]["resume"] = process.snapshot()
        result["explicit"]["resume_messages"] = process.rpc.send({"type": "get_messages"})
        process.close()

        area = rig("missing-parent")
        path = area.root / "absent-parent/nested/session.jsonl"
        item = {"path": str(path), "parent_exists_before_launch": path.parent.exists()}
        result["missing_parent"] = item
        process = start(area, "missing-parent", ["--session", str(path)])
        try:
            item["ready"] = process.ready()
            item["parent_exists_at_ready"] = path.parent.exists()
            item["before_prompt"] = process.snapshot()
            item["after_turn"] = process.turn("MISSING_PARENT_TURN")
            item["parent_exists_after_turn"] = path.parent.exists()
        except (EOFError, TimeoutError, RuntimeError) as error:
            item["error"] = str(error)
        finally:
            process.close()

        chosen_ids(start, rig, result)

        result["timing"] = []
        for index in range(10):
            area = rig(f"timing-{index:02}")
            for temperature in ("cold", "warm"):
                process = start(area, f"sequential-{temperature}-{index:02}")
                process.ready()
                result["timing"].append({key: process.record[key] for key in
                                        ("label", "pid", "started_ns", "hook_ms", "state_ms")})
                if temperature == "cold":
                    process.turn(f"TIMING_PERSIST_{index:02}")
                process.close()

        areas = [rig(f"batch-{i}") for i in range(4)]
        result["concurrent_timing"] = []
        for temperature in ("cold", "warm"):
            barrier = threading.Barrier(4)

            def launch(index):
                barrier.wait(timeout=10)
                return start(areas[index], f"concurrent-{temperature}-{index}")

            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                processes = list(pool.map(launch, range(4)))
            for process in processes:
                process.ready()
                result["concurrent_timing"].append({key: process.record[key] for key in
                                                   ("label", "pid", "started_ns", "hook_ms", "state_ms")})
            if temperature == "cold":
                with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                    list(pool.map(lambda p: p.turn("BATCH_PERSIST_" + p.record["label"]), processes))
            for process in processes:
                process.close()

        area = rig("shared")
        result["shared"] = {"before": inventory(area.agent)}
        watch = AgentWatch(area.agent)
        barrier = threading.Barrier(4)

        def launch_shared(index):
            barrier.wait(timeout=10)
            return start(area, f"shared-{index}", ["--session", str(area.root / f"sessions/{index}.jsonl")])

        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                processes = list(pool.map(launch_shared, range(4)))
            for process in processes:
                process.ready()
            result["shared"]["at_ready"] = inventory(area.agent)
            barrier = threading.Barrier(4)

            def shared_turn(process):
                barrier.wait(timeout=10)
                return process.turn("SHARED_UNIQUE_" + process.record["label"])

            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                result["shared"]["sessions"] = list(pool.map(shared_turn, processes))
            for process in processes:
                process.close()
            result["shared"]["after"] = inventory(area.agent)
        finally:
            watch.close()
            result["shared"]["inotify_events"] = watch.events

        area = rig("no-tools")
        process = start(area, "no-tools", no_tools=True)
        process.ready()
        request_start = len(model_requests())
        result["no_tools"] = {"after_turn": process.turn("NO_TOOLS_REQUEST")}
        result["no_tools"]["requests"] = model_requests()[request_start:]
        process.close()
    finally:
        for process in owned:
            if "exit_code" not in process.record:
                process.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pi", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--only", choices=["chosen-ids"], help="repeat only chosen-ID persistence timing")
    args = parser.parse_args()
    if platform.system() != "Linux":
        parser.error("run only on the Linux build server")
    os.umask(0o077)
    result = {"processes": [], "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "machine": {"platform": platform.platform(), "cpu_count": os.cpu_count(),
                          "affinity_count": len(getattr(os, "sched_getaffinity")(0)), "python": platform.python_version(),
                          "node": subprocess.check_output(["node", "--version"], text=True).strip()},
              "clock": "Python monotonic_ns / Node hrtime.bigint: Linux CLOCK_MONOTONIC; start is before Popen",
              "process_start_count": 0}
    provider = mock_provider.serve()
    success = False
    try:
        with tempfile.TemporaryDirectory(prefix="pi-sessions-") as temporary:
            root = Path(temporary)
            version_rig = Rig(root / "version", provider.server_port)
            version = subprocess.run([str(args.pi.resolve()), "--version"], cwd=version_rig.work,
                                     env=version_rig.env(), capture_output=True, text=True, timeout=30)
            result["version"] = {"exit": version.returncode, "stdout": version.stdout, "stderr": version.stderr}
            if version.returncode or version.stdout.strip() != "1.5.0":
                raise RuntimeError(f"expected Pi 1.5.0: {result['version']}")
            measure(args.pi.resolve(), root, provider.server_port, result, args.only)
            success = True
    except Exception:
        result["runner_error"] = traceback.format_exc()
    finally:
        provider.shutdown()
        provider.server_close()
        result["requests"] = model_requests()
        result["process_start_count"] = len(result["processes"])
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({"completed": success, "version": result.get("version"), "machine": result["machine"],
                      "process_start_count": result["process_start_count"], "model_requests": len(result["requests"]),
                      "runner_error": result.get("runner_error"), "output": str(args.output)}, indent=2))
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
