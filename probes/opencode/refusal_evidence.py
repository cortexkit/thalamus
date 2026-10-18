"""Confirm a model-send refusal from its reply or one retained server record."""
import json
from pathlib import Path
import re
import shlex
import time


MODEL_SEND_REFUSED = "THALAMUS_MODEL_SEND_REFUSED"
# Stock v1.18.35 core/src/observability/logging.ts:49-52 uses Effect 4.0.0-beta.83
# Logger.toFile's default 1000 ms batch window. The harness collector's
# host/logging.rs::IDLE_FLUSH_INTERVAL flushes safe held bytes after 25 ms idle.
# Add five seconds for scheduling/I/O; this is a polling deadline, not a delivery guarantee.
REFUSAL_LOG_WAIT_SECONDS = 1.0 + 0.025 + 5.0
_MARKER = re.compile(r"(?<![A-Za-z0-9_])" + MODEL_SEND_REFUSED + r"(?![A-Za-z0-9_])")
_NAMED_ERROR = re.compile(r"(?:^|\n|\\n)\s*(?:Error:\s*)?" + MODEL_SEND_REFUSED + r"(?=$|[:\s]|\\n)")
_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]*")


def _record(line):
    if line.lstrip().startswith("{"):
        try:
            value = json.loads(line)
            return value if isinstance(value, dict) else {}
        except ValueError:
            return {}
    fields = {}
    lexer = shlex.shlex(line, posix=True)
    lexer.whitespace_split = True
    lexer.commenters = ""
    try:
        for token in lexer:
            key, separator, value = token.partition("=")
            if not separator or not _KEY.fullmatch(key):
                break
            if key in fields:
                return {}
            fields[key] = value
    except ValueError:
        # The running log collector can withhold a trailing cause fragment.
        # Only complete earlier fields (such as ref and error) are usable.
        pass
    return fields


def _matching_record(path, ref):
    try:
        with Path(path).open(encoding="utf8", errors="replace") as log:
            for line in log:
                record = _record(line)
                if record.get("ref") != ref:
                    continue
                if any(_NAMED_ERROR.search(str(record.get(key, ""))) for key in ("error", "cause")):
                    return True
    except OSError:
        pass
    return False


def model_refusal_evidence(reply, provider_requests, retained_log, *, refresh=None, timeout: float = 0):
    """Return evidence only with zero sends and a named, correlated refusal.

    provider_requests may be a callback so sends arriving while the retained log
    is refreshed still disqualify the prompt. refresh must write retained_log;
    validation never reads the live source log or guesses from an HTTP status.
    """
    requests = provider_requests if callable(provider_requests) else lambda: provider_requests
    if requests():
        return None
    if isinstance(reply, str):
        # probe.request preserves HTTPError bodies as text, including JSON errors.
        try:
            reply = json.loads(reply)
        except ValueError:
            pass
    text = reply if isinstance(reply, str) else json.dumps(reply)
    if _MARKER.search(text):
        return None if requests() else {"marker": MODEL_SEND_REFUSED, "source": "reply"}
    if not isinstance(reply, dict) or reply.get("name") != "UnknownError":
        return None
    data = reply.get("data")
    ref = data.get("ref") if isinstance(data, dict) else None
    if not isinstance(ref, str) or not ref:
        return None
    deadline = time.monotonic() + timeout
    while True:
        if requests():
            return None
        if refresh:
            refresh()
        matched = _matching_record(retained_log, ref)
        if requests():
            return None
        if matched:
            return {"marker": MODEL_SEND_REFUSED, "source": "retained-server-log", "ref": ref, "log": str(retained_log)}
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        time.sleep(min(0.025, remaining))
