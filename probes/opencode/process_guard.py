"""Private host process groups with a pid-reuse-safe stale-process ledger."""
from __future__ import annotations

import atexit
import ctypes
import fcntl
import json
import os
from pathlib import Path
import platform
import signal
import shlex
import struct
import subprocess
import sys
import tempfile
import threading
import time

TERM_TIMEOUT = 5.0
KILL_TIMEOUT = 5.0
_LEDGER = "host-process-ledger.json"
_MANAGERS = set()
_MANAGER_LOCK = threading.RLock()
_HANDLERS_INSTALLED = False
_PENDING_SIGNAL = None


def ensure_private_port(port):
    """Refuse the operator's OpenCode port before a private host can bind it."""
    if int(port) == 9999:
        raise ValueError("refusing to start a private host on operator port 9999")


def private_run_root(script_name):
    """Return this script's stable, mode-0700 directory for runtime state and ledgers."""
    safe_name = "".join(char if char.isalnum() or char in "-_" else "-" for char in script_name)
    base = Path(tempfile.gettempdir()) / ("thalamus-hosts-%s" % getattr(os, "getuid", lambda: 0)())
    base.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(base, 0o700)
    root = base / safe_name
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(root, 0o700)
    return root


def _darwin_process_identity(pid):
    library = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
    query = library.proc_pidinfo
    query.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
    query.restype = ctypes.c_int
    info = ctypes.create_string_buffer(136)
    if query(pid, 3, 0, info, len(info)) < 136:
        return None
    seconds, micros = struct.unpack_from("QQ", info.raw, 120)

    sysctl = ctypes.CDLL(None, use_errno=True).sysctl
    sysctl.argtypes = [ctypes.POINTER(ctypes.c_int), ctypes.c_uint, ctypes.c_void_p,
                       ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t]
    mib = (ctypes.c_int * 3)(1, 49, pid)  # KERN_PROCARGS2 for this process.
    size = ctypes.c_size_t()
    if sysctl(mib, 3, None, ctypes.byref(size), None, 0) != 0 or not size.value:
        return None
    arguments = ctypes.create_string_buffer(size.value)
    if sysctl(mib, 3, arguments, ctypes.byref(size), None, 0) != 0:
        return None
    raw = arguments.raw[:size.value]
    if len(raw) < 5:
        return None
    argc = struct.unpack_from("i", raw)[0]
    cursor = raw.find(b"\0", 4)
    if argc < 1 or cursor < 0:
        return None
    cursor += 1
    while cursor < len(raw) and raw[cursor] == 0:
        cursor += 1
    argv = []
    for _ in range(argc):
        end = raw.find(b"\0", cursor)
        if end < 0:
            break
        argv.append(os.fsdecode(raw[cursor:end]))
        cursor = end + 1
    if not argv:
        return None
    return "%d.%06d" % (seconds, micros), " ".join(argv), argv


def _linux_process_identity(pid):
    proc = Path("/proc") / str(pid)
    try:
        stat = (proc / "stat").read_text()
        fields = stat[stat.rfind(")") + 2:].split()
        start = fields[19]
        argv = (proc / "cmdline").read_bytes().split(b"\0")
    except (FileNotFoundError, IndexError, OSError):
        return None
    command = " ".join(os.fsdecode(argument) for argument in argv if argument)
    boot_id = (Path("/proc/sys/kernel/random/boot_id").read_text().strip()
               if Path("/proc/sys/kernel/random/boot_id").exists() else "")
    return (boot_id + ":" + start) if boot_id else start, command, [os.fsdecode(argument) for argument in argv if argument]


def _fallback_process_identity(pid):
    start = subprocess.run(["ps", "-p", str(pid), "-o", "lstart="], capture_output=True, text=True)
    command = subprocess.run(["ps", "-p", str(pid), "-o", "command="], capture_output=True, text=True)
    if start.returncode or command.returncode:
        return None
    return start.stdout.strip(), command.stdout.strip(), shlex.split(command.stdout.strip())


def process_identity(pid):
    """Read a process start-time token and full command line without matching its name."""
    pid = int(pid)
    for attempt in range(10):
        if platform.system() == "Darwin":
            identity = _darwin_process_identity(pid)
        elif Path("/proc").is_dir():
            identity = _linux_process_identity(pid)
        else:
            identity = _fallback_process_identity(pid)
        if identity and identity[0] and identity[1]:
            try:
                pgid = os.getpgid(pid)
            except (ProcessLookupError, PermissionError):
                pgid = None
            if pgid is not None:
                return {"pid": pid, "pgid": pgid, "start_time": identity[0],
                        "command": identity[1], "argv": identity[2]}
        if attempt < 9:
            time.sleep(0.01)
    return None


def _group_exists(pgid):
    try:
        os.killpg(int(pgid), 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _wait_group_gone(pgid, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _group_exists(pgid):
            return True
        time.sleep(0.05)
    return not _group_exists(pgid)


def _command_points_into(argv, runtime_dir):
    try:
        runtime_dir = Path(runtime_dir).resolve(strict=False)
    except (OSError, RuntimeError):
        return False
    for argument in argv:
        value = argument.partition("=")[2] if argument.startswith("--") and "=" in argument else argument
        try:
            if not value or not os.path.isabs(value):
                continue
            candidate = Path(value).resolve(strict=False)
            if candidate == runtime_dir or runtime_dir in candidate.parents:
                return True
        except (OSError, RuntimeError):
            continue
    return False


def command_points_into_runtime(identity, runtime_dir):
    try:
        runtime_dir = Path(os.path.abspath(os.fspath(runtime_dir)))
    except (OSError, RuntimeError):
        return False
    return bool(identity and _command_points_into(identity["argv"], runtime_dir))


def _process_ids():
    if platform.system() == "Darwin":
        library = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        query = library.proc_listpids
        query.argtypes = [ctypes.c_uint32, ctypes.c_uint32, ctypes.c_void_p, ctypes.c_int]
        query.restype = ctypes.c_int
        buffer = ctypes.create_string_buffer(256 * 1024)
        used = query(1, 0, buffer, len(buffer))
        return [pid for (pid,) in struct.iter_unpack("i", buffer.raw[:max(0, used)]) if pid > 0]
    if Path("/proc").is_dir():
        return [int(entry.name) for entry in Path("/proc").iterdir() if entry.name.isdigit()]
    result = subprocess.run(["ps", "-axo", "pid="], capture_output=True, text=True)
    return [int(value) for value in result.stdout.split() if value.isdigit()]


def _group_has_runtime_member(pgid, runtime_dir):
    runtime_dir = Path(runtime_dir).resolve()
    for pid in _process_ids():
        try:
            if os.getpgid(pid) != int(pgid):
                continue
        except (ProcessLookupError, PermissionError):
            continue
        identity = process_identity(pid)
        if identity and identity["pgid"] == int(pgid) and _command_points_into(identity["argv"], runtime_dir):
            return True
    return False


def _record_matches(record, private_dir):
    try:
        pid = int(record["pid"])
        pgid = int(record["pgid"])
        runtime_dir = Path(record["runtime_dir"]).resolve()
        private_dir = Path(private_dir).resolve()
        if private_dir != runtime_dir and private_dir not in runtime_dir.parents:
            return False
    except (KeyError, TypeError, ValueError, OSError):
        return False
    current = process_identity(pid)
    return bool(current and current["pid"] == pid and current["pgid"] == pgid
                and current["start_time"] == record.get("start_time")
                and _command_points_into(current["argv"], runtime_dir))


def _signal_group(pgid, sig):
    try:
        os.killpg(int(pgid), sig)
    except ProcessLookupError:
        pass


def _terminate_record(record, process=None):
    """Stop a previously verified process group and reap its direct child if owned."""
    pgid = int(record["pgid"])
    _signal_group(pgid, signal.SIGTERM)
    term_deadline = time.monotonic() + TERM_TIMEOUT
    if process is not None:
        try:
            process.wait(timeout=TERM_TIMEOUT)
        except subprocess.TimeoutExpired:
            pass
    if not _wait_group_gone(pgid, max(0.0, term_deadline - time.monotonic())):
        _signal_group(pgid, signal.SIGKILL)
        if process is not None:
            try:
                process.wait(timeout=KILL_TIMEOUT)
            except subprocess.TimeoutExpired:
                _signal_group(pgid, signal.SIGKILL)
                process.wait()
        if not _wait_group_gone(pgid, KILL_TIMEOUT):
            raise RuntimeError("private host process group %d survived SIGKILL" % pgid)
    elif process is not None:
        process.wait()


def _write_ledger(path, records):
    path = Path(path)
    temp_path = path.with_name(path.name + ".tmp-%d" % os.getpid())
    temp_path.write_text(json.dumps(records, separators=(",", ":")))
    os.chmod(temp_path, 0o600)
    os.replace(temp_path, path)
    os.chmod(path, 0o600)


def _cleanup_managers():
    with _MANAGER_LOCK:
        managers = list(_MANAGERS)
    for manager in managers:
        try:
            manager.cleanup()
        except Exception as error:  # cleanup must continue for every registered host
            print("private host cleanup failed:", error, file=sys.stderr)


def _handle_signal(signum, _frame):
    global _PENDING_SIGNAL
    for handled in (signal.SIGINT, signal.SIGTERM):
        signal.signal(handled, signal.SIG_IGN)
    if any(manager.launching for manager in _MANAGERS):
        _PENDING_SIGNAL = signum
        return
    _cleanup_managers()
    raise SystemExit(128 + signum)


def _register_signals_once():
    global _HANDLERS_INSTALLED
    with _MANAGER_LOCK:
        if _HANDLERS_INSTALLED:
            return
        atexit.register(_cleanup_managers)
        for signum in (signal.SIGINT, signal.SIGTERM):
            signal.signal(signum, _handle_signal)
        _HANDLERS_INSTALLED = True


class ProcessGroupManager:
    """Launch and track private subprocess groups, including groups left by SIGKILL."""

    def __init__(self, script_name, private_dir=None, ledger_name=None, allow_busy=False):
        self.private_dir = Path(private_dir or private_run_root(script_name)).resolve()
        self.private_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.private_dir, 0o700)
        self.ledger_path = self.private_dir / (ledger_name or _LEDGER)
        lock_name = self.ledger_path.name.removesuffix(".json") + ".lock"
        self.lock_file = (self.private_dir / lock_name).open("a+")
        try:
            fcntl.flock(self.lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            self.lock_file.close()
            if allow_busy:
                self.processes = {}
                self.external_processes = {}
                self.stopped = set()
                self.launching = 0
                self.closed = True
                return
            raise RuntimeError("another run owns private host directory %s" % self.private_dir) from error
        self.processes = {}
        self.external_processes = {}
        self.stopped = set()
        self.launching = 0
        self.closed = False
        try:
            self._reap_stale()
            _register_signals_once()
        except Exception:
            fcntl.flock(self.lock_file.fileno(), fcntl.LOCK_UN)
            self.lock_file.close()
            raise
        with _MANAGER_LOCK:
            _MANAGERS.add(self)

    def new_runtime_dir(self, prefix="run-"):
        return Path(tempfile.mkdtemp(prefix=prefix, dir=self.private_dir))

    def _read_ledger(self):
        try:
            value = json.loads(self.ledger_path.read_text())
            return value if isinstance(value, list) else []
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            return []

    def _reap_stale(self):
        for record in self._read_ledger():
            if _record_matches(record, self.private_dir):
                _terminate_record(record)
            # Mismatched records are discarded without signaling: a PID alone is never identity.
        _write_ledger(self.ledger_path, [])

    def _save(self):
        records = [entry["record"] for entry in self.processes.values()]
        records.extend(self.external_processes.values())
        _write_ledger(self.ledger_path, records)

    def track_external(self, pid, runtime_dir):
        runtime_dir = Path(runtime_dir).resolve()
        if self.private_dir != runtime_dir and self.private_dir not in runtime_dir.parents:
            raise ValueError("external process runtime must be inside its private run directory")
        identity = process_identity(pid)
        if not identity or not command_points_into_runtime(identity, runtime_dir):
            raise RuntimeError("external process identity does not point into the private runtime")
        record = {"pid": identity["pid"], "pgid": identity["pgid"], "start_time": identity["start_time"],
                  "runtime_dir": str(runtime_dir)}
        self.external_processes[record["pid"]] = record
        self._save()
        return record

    def signal_external(self, pid, sig):
        record = self.external_processes.get(int(pid))
        if record is None or not _record_matches(record, self.private_dir):
            raise RuntimeError("external process identity changed; refusing to signal it")
        try:
            os.kill(record["pid"], sig)
        except ProcessLookupError:
            return False
        return True

    def stop_external(self, pid):
        record = self.external_processes.get(int(pid))
        if record is None:
            return
        if _record_matches(record, self.private_dir):
            _terminate_record(record)
        self.external_processes.pop(int(pid), None)
        self._save()

    def signal_group(self, process, sig):
        entry = self.processes.get(process.pid)
        if entry is None or process.poll() is not None or not _record_matches(entry["record"], self.private_dir):
            raise RuntimeError("private host identity changed; refusing to signal its process group")
        _signal_group(entry["record"]["pgid"], sig)

    def start(self, argv, *, runtime_dir, **kwargs):
        global _PENDING_SIGNAL
        runtime_dir = Path(runtime_dir).resolve()
        if self.private_dir != runtime_dir and self.private_dir not in runtime_dir.parents:
            raise ValueError("host runtime must be inside its private run directory")
        if str(runtime_dir) not in " ".join(map(os.fspath, argv)):
            raise ValueError("host command line must name its private runtime directory")
        arguments = list(map(os.fspath, argv))
        for index, argument in enumerate(arguments):
            if argument == "--port" and index + 1 < len(arguments):
                ensure_private_port(arguments[index + 1])
            elif argument.startswith("--port="):
                ensure_private_port(argument.partition("=")[2])
        if kwargs.pop("start_new_session", True) is not True:
            raise ValueError("private hosts must start in a new process session")
        self.launching += 1
        try:
            process = subprocess.Popen(arguments, start_new_session=True, **kwargs)
            identity = process_identity(process.pid)
            if not identity or identity["pgid"] != process.pid or not _command_points_into(identity["argv"], runtime_dir):
                _signal_group(process.pid, signal.SIGKILL)
                process.wait()
                raise RuntimeError("could not verify the private host process identity")
            record = {"pid": identity["pid"], "pgid": identity["pgid"], "start_time": identity["start_time"],
                      "runtime_dir": str(runtime_dir)}
            self.processes[process.pid] = {"process": process, "record": record}
            self._save()
        finally:
            self.launching -= 1
            if self.launching == 0 and _PENDING_SIGNAL is not None:
                signum = _PENDING_SIGNAL
                _PENDING_SIGNAL = None
                _cleanup_managers()
                raise SystemExit(128 + signum)
        return process

    def stop(self, process):
        if process is None:
            return
        entry = self.processes.get(process.pid)
        if entry is None:
            if process.pid in self.stopped:
                process.wait()
                return
            if process.poll() is None:
                raise RuntimeError("private host process is not registered for cleanup")
            process.wait()
            return
        record = entry["record"]
        if process.poll() is None and _record_matches(record, self.private_dir):
            _terminate_record(record, process)
        elif process.poll() is None:
            raise RuntimeError("private host identity changed; refusing to signal its process group")
        elif _group_exists(record["pgid"]) and _group_has_runtime_member(record["pgid"], record["runtime_dir"]):
            _terminate_record(record, process)
        else:
            process.wait()
        self.processes.pop(process.pid, None)
        self.stopped.add(process.pid)
        self._save()

    def cleanup(self):
        if self.closed:
            return
        failures = []
        for entry in list(self.processes.values()):
            try:
                self.stop(entry["process"])
            except Exception as error:
                failures.append(error)
        for pid in list(self.external_processes):
            try:
                self.stop_external(pid)
            except Exception as error:
                failures.append(error)
        with _MANAGER_LOCK:
            _MANAGERS.discard(self)
        self.closed = True
        try:
            fcntl.flock(self.lock_file.fileno(), fcntl.LOCK_UN)
        finally:
            self.lock_file.close()
        if failures:
            raise RuntimeError("private host cleanup failed: %s" % failures[0]) from failures[0]

    close = cleanup

    def __enter__(self):
        return self

    def __exit__(self, _exc_type, _exc, _traceback):
        self.cleanup()
