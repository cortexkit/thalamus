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


# How long a fresh child may take to reach its own command. Popen returns once the fork
# exists; until exec completes, the child still shows this process's command line and may
# not yet lead its new session. A loaded machine can stretch that window past the few
# retries process_identity makes on its own.
_LAUNCH_IDENTITY_SECONDS = 5.0


def _identity_once(pid, accept, exited=lambda: False):
    """A process's identity once `accept` holds for it, or None.

    A just-forked process still shows its parent's command line until exec, so a single
    read can refuse a process that is about to run the right code. Retry until the time
    is up, or until `exited` says the process is gone.
    """
    deadline = time.monotonic() + _LAUNCH_IDENTITY_SECONDS
    while True:
        identity = process_identity(pid)
        if identity and accept(identity):
            return identity
        if exited() or time.monotonic() >= deadline:
            return None
        time.sleep(0.01)


def _launched_identity(process, runtime_dir):
    """Identity of a child just started in its own session, once it runs the host command.

    Returns None if the child exits, or still doesn't lead its own session running code
    from runtime_dir when the time is up.
    """
    return _identity_once(
        process.pid,
        lambda identity: identity["pgid"] == process.pid
        and _command_points_into(identity["argv"], runtime_dir),
        exited=lambda: process.poll() is not None)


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
    """Observation only (signal 0, which delivers nothing). Existence is not authority."""
    try:
        pgid = _positive_pid(pgid)
    except (TypeError, ValueError):
        return False
    try:
        os.killpg(pgid, 0)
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


# A real process id is positive and is not the kernel's init. A zero target means this
# process's own group and a negative one means another group, so neither may ever be
# addressed as a recorded identity: checking here means no caller can accidentally name
# the whole machine or its own group.
def _positive_pid(value):
    pid = int(value)
    if pid <= 1:
        raise ValueError("refusing process identity %d: only a real recorded process may be signalled" % pid)
    return pid


# Where a process's code lives, not merely what its arguments mention. An argument names
# something the program was told about and any other program can carry the same one
# (`--log=/private/run/out`), so ownership is decided on the executable name alone: the
# name the process was started with, and where a symlink by that name really points.
def _executable_paths(identity, pid=None):
    """The executable this process was started with, plus the kernel's image for it.

    An executable inside the private directory is proof that this run produced the process.
    Only the executable counts: a path argument names something the program was told about,
    and any other program can be handed the same argument.
    """
    names = [os.fspath(argument) for argument in identity.get("argv") or ()][:1]
    if pid is not None:
        running = _executable_path(pid)
        if running:
            names.insert(0, running)
    return names


def _named_inside(name, directory):
    """The named path, and where it really points, both inside `directory`?"""
    try:
        candidate = Path(name)
        lexical = Path(os.path.abspath(os.fspath(candidate)))
        resolved = candidate.resolve()
    except (OSError, RuntimeError, ValueError):
        return False
    for alias in (lexical, resolved):
        if alias == directory or directory in alias.parents:
            return True
    return False


def _executable_inside(identity, directory, pid=None):
    """True only when this process's own code sits inside `directory`.

    This is proof that a process belongs to a private run when the manager did not spawn
    it (an adopted process, or one read back from a ledger). Anything unreadable counts as
    not inside: unknown is never ownership. A path argument never counts, only the image
    the kernel runs and the name the process was started with.
    """
    try:
        directory = Path(directory).resolve()
    except (OSError, RuntimeError):
        return False
    names = _executable_paths(identity, pid)
    if not names:
        return False
    return any(_named_inside(name, directory) for name in names)


def _executable_path(pid):
    """The image the kernel is running for `pid`, or None when it cannot be read.

    Unknown is a refusal: a process this user may not inspect is not claimed by this run.
    """
    try:
        return os.readlink("/proc/%d/exe" % int(pid))
    except (OSError, ValueError):
        pass
    if platform.system() != "Darwin":
        return None
    try:
        library = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        query = library.proc_pidpath
        query.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]
        query.restype = ctypes.c_int
        buffer = ctypes.create_string_buffer(4096)
        if query(int(pid), buffer, len(buffer)) <= 0:
            return None
        return buffer.value.decode("utf-8", "replace") or None
    except (OSError, ValueError):
        return None


def _group_has_runtime_member(pgid, runtime_dir):
    """Report fetch-only: is any process in this group running code from this run?

    The answer from a process-table scan is never authority to signal that group, because
    a group holds members whose own creation the manager cannot prove."""
    try:
        pgid = _positive_pid(pgid)
    except (TypeError, ValueError):
        return False
    runtime_dir = Path(runtime_dir).resolve()
    for pid in _process_ids():
        try:
            if os.getpgid(pid) != pgid:
                continue
        except (ProcessLookupError, PermissionError):
            continue
        identity = process_identity(pid)
        if identity and identity["pgid"] == pgid and _executable_inside(identity, runtime_dir, pid):
            return True
    return False


def _record_matches(record, private_dir):
    """True when the live process is still exactly the one this record was made from.

    A record may be kept because this manager spawned the process, or because the manager
    adopted a process whose own code runs from inside this run's private directory. Either
    way the pid, its start time, its group leadership and (for an adopted process) its
    executable must still match. Anything unreadable is a refusal, never ownership."""
    try:
        pid = _positive_pid(record["pid"])
        start_time = record["start_time"]
        origin = record["origin"]
        runtime_dir = Path(record["runtime_dir"]).resolve()
        private_dir = Path(private_dir).resolve()
        if not isinstance(start_time, str) or not start_time or origin not in ("spawned", "external"):
            return False
        if private_dir != runtime_dir and private_dir not in runtime_dir.parents:
            return False
        # The group-leader requirement. A spawned host leads its own new session and an
        # adopted process is required to as well, so the recorded group is the pid itself.
        # A record naming any other group is refused rather than treated as close enough.
        if _positive_pid(record["pgid"]) != pid:
            return False
    except (KeyError, TypeError, ValueError, OSError, RuntimeError):
        return False
    current = process_identity(pid)
    if not current or current["start_time"] != start_time or current["pgid"] != pid:
        return False
    if origin == "external":
        # An adopted process is proven by its own executable, read now and compared with
        # the executable recorded when it was adopted; a different name is a different
        # process, whatever its pid says.
        executable = record.get("executable")
        return bool(isinstance(executable, str) and executable
                    and _executable_inside({"argv": [executable]}, runtime_dir, pid))
    return True


def _record_start(record):
    """The record's own start time, or None when it cannot be read at all."""
    try:
        return str(record["start_time"])
    except (KeyError, TypeError):
        return None


def _signal_process(pid, sig, record=None, process=None):
    """Send one signal to one proved process id.

    A child object that this manager spawned and has not reaped reserves its pid, which
    is why it can be signalled while it runs. A record from a ledger has no such
    reservation, so its start time must be re-read immediately before the send; a
    mismatch, or an unreadable identity, refuses instead of signalling. Only positive
    process ids are addressed: groups are never signalled.
    """
    pid = _positive_pid(pid)
    if process is not None:
        try:
            if process.poll() is not None:
                return False
            if process.pid != pid:
                raise RuntimeError("process object does not belong to pid %d" % pid)
            os.kill(pid, sig)
            return True
        except ProcessLookupError:
            return False
    if record is None:
        raise RuntimeError("refusing to signal pid %d without a recorded creation identity" % pid)
    current = process_identity(pid)
    if not current or current["start_time"] != _record_start(record):
        # No identity, or a different one: the pid is not this record's process any more.
        return False
    try:
        os.kill(pid, sig)
    except ProcessLookupError:
        return False
    return True


def _wait_process_gone(pid, timeout):
    """Poll for absence. Absence is not authority for anything; it only ends a wait."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process_identity(pid) is None:
            return True
        time.sleep(0.05)
    return process_identity(pid) is None


def _terminate_record(record, process=None):
    """Stop one proved process: TERM, then KILL only if the same process is still there.

    Nothing here addresses a process group, and a child whose pid this manager no longer
    holds (already reaped) is never escalated by number alone.
    """
    pid = _positive_pid(record["pid"])
    _signal_process(pid, signal.SIGTERM, record, process)
    term_deadline = time.monotonic() + TERM_TIMEOUT
    if process is not None:
        try:
            process.wait(timeout=TERM_TIMEOUT)
            return
        except subprocess.TimeoutExpired:
            pass
    if _wait_process_gone(pid, max(0.0, term_deadline - time.monotonic())):
        if process is not None:
            process.wait()
        return
    # Escalation re-reads the creation identity first: a pid that now belongs to another
    # process is refused rather than killed.
    if not _signal_process(pid, signal.SIGKILL, record, process):
        if process is not None:
            process.wait()
        return
    if process is not None:
        try:
            process.wait(timeout=KILL_TIMEOUT)
        except subprocess.TimeoutExpired:
            process.wait()
    elif not _wait_process_gone(pid, KILL_TIMEOUT):
        raise RuntimeError("private host process %d survived SIGKILL" % pid)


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
                self.unproven = []
                self.launching = 0
                self.closed = True
                return
            raise RuntimeError("another run owns private host directory %s" % self.private_dir) from error
        self.processes = {}
        self.external_processes = {}
        self.stopped = set()
        self.unproven = []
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
        records = self._read_ledger()
        kept = []
        for record in records:
            if _record_matches(record, self.private_dir):
                _terminate_record(record)
            else:
                # Mismatched records are never signalled: a pid alone is not identity. What
                # cannot be proven is reported next to the ledger instead of vanishing.
                kept.append({"pid": record.get("pid") if isinstance(record, dict) else None,
                             "reason": "creation identity could not be proven at this start"})
        self._write_refused(kept)
        _write_ledger(self.ledger_path, [])

    def _write_refused(self, refused):
        path = self.private_dir / "host-process-refused.json"
        try:
            path.write_text(json.dumps(refused, separators=(",", ":")))
            os.chmod(path, 0o600)
        except OSError:
            pass

    def _save(self):
        records = [entry["record"] for entry in self.processes.values()]
        records.extend(self.external_processes.values())
        _write_ledger(self.ledger_path, records)

    def track_external(self, pid, runtime_dir):
        """Adopt a process whose own code runs from this run's private directory.

        Arguments are not ownership: a process that merely mentions the private path on
        its command line may be any other program of the operator's. Only an executable
        (or interpreter script) inside the private directory is evidence that this run
        produced it, and the recorded start time then has to match before every signal.
        """
        pid = _positive_pid(pid)
        runtime_dir = Path(runtime_dir).resolve()
        if self.private_dir != runtime_dir and self.private_dir not in runtime_dir.parents:
            raise ValueError("external process runtime must be inside its private run directory")
        identity = _identity_once(pid, lambda identity: _executable_inside(identity, runtime_dir, pid))
        if not identity:
            raise RuntimeError("external process %d does not run code from the private runtime" % pid)
        record = {"pid": pid, "pgid": pid, "start_time": identity["start_time"],
                  "runtime_dir": str(runtime_dir), "origin": "external",
                  "executable": identity["argv"][0]}
        self.external_processes[pid] = record
        self._save()
        return record

    def signal_external(self, pid, sig):
        record = self.external_processes.get(_positive_pid(pid))
        if record is None or not _record_matches(record, self.private_dir):
            raise RuntimeError("external process identity changed; refusing to signal it")
        return _signal_process(record["pid"], sig, record)

    def stop_external(self, pid):
        record = self.external_processes.get(int(pid))
        if record is None:
            return
        if _record_matches(record, self.private_dir):
            _terminate_record(record)
        self.external_processes.pop(int(pid), None)
        self._save()

    def signal_member(self, process, sig):
        """Signal this manager's own unreaped child process, which reserves its pid."""
        entry = self.processes.get(process.pid)
        if entry is None or entry["process"] is not process:
            raise RuntimeError("process is not registered for cleanup")
        if not _signal_process(process.pid, sig, process=process):
            raise RuntimeError("private host process is already gone")
        return True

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
            identity = _launched_identity(process, runtime_dir)
            if not identity:
                # The failed launch is our own unreaped child: signal it by pid, never its group.
                _signal_process(process.pid, signal.SIGKILL, process=process)
                process.wait()
                raise RuntimeError("could not verify the private host process identity")
            record = {"pid": identity["pid"], "pgid": identity["pgid"], "start_time": identity["start_time"],
                      "runtime_dir": str(runtime_dir), "origin": "spawned",
                      "executable": identity["argv"][0]}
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
            raise RuntimeError("private host identity changed; refusing to signal it")
        elif _group_exists(record["pgid"]) and _group_has_runtime_member(record["pgid"], record["runtime_dir"]):
            # Report only. A group member's executable says the run produced something, but it
            # says nothing about the other members, and none of them was recorded when it
            # started, so a number this manager holds no reservation for is not signalled.
            process.wait()
            self.unproven.append({"pid": process.pid, "runtime_dir": record["runtime_dir"],
                                  "reason": "group members were never recorded when they started"})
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
