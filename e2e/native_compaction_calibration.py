#!/usr/bin/env python3
"""Measure native Claude Code compaction against a loopback fake provider.

The same file runs the provider child and the PTY driver so request classification,
fault scheduling, and the evidence schema stay reusable as one probe. The driver uses
Claude Code's real ``/compact`` command; it never fabricates a summary request.
"""

import argparse
import base64
import collections
import datetime
import hashlib
import ipaddress
import json
import os
import pty
import re
import select
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

COMPACTION_PREFIX = "CRITICAL: Respond with TEXT ONLY"
RECEIPT_INNER_TEXT = (
    "Conversation history compacted and preserved by Magic Context. "
    "Full context continues to be served automatically."
)
RECEIPT_MARKER = re.compile(
    r" mc-d5:([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"
    r":([a-z2-7]{20})"
)
D5_REFUSAL_MESSAGES = {
    "d5_carry_proof_missing": "Context preservation evidence is missing. This turn was not sent.",
    "d5_carry_proof_mismatch": "Context preservation evidence does not match this turn. This turn was not sent.",
    "d5_preservation_unavailable": "Context preservation is unavailable. This turn was not sent.",
    "d5_post_seal_overflow": "The preserved context exceeds this turn's safe request budget. This turn was not sent.",
}
FORBIDDEN_PORTS = {8377, 8378}
ANSI = re.compile(
    rb"\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07]*(?:\x07|\x1b\\)|\x1b[()][AB012]"
)
PROVIDER = None
LOG_LOCK = threading.Lock()

CASES = (
    {
        "name": "normal-200",
        "suite": "initial",
        "trigger": "manual",
        "summary_refusals": 0,
        "summary_delay_seconds": 0,
        "watchdog_seconds": 60,
    },
    {
        "name": "first-two-503-then-200",
        "suite": "initial",
        "trigger": "manual",
        "summary_refusals": 2,
        "summary_delay_seconds": 0,
        "watchdog_seconds": 240,
    },
    {
        "name": "persistent-summary-503",
        "suite": "initial",
        "trigger": "manual",
        "summary_refusals": -1,
        "summary_delay_seconds": 0,
        "watchdog_seconds": 300,
    },
    {
        "name": "delayed-summary-20s",
        "suite": "initial",
        "trigger": "manual",
        "summary_refusals": 0,
        "summary_delay_seconds": 20,
        "watchdog_seconds": 90,
    },
    {
        "name": "delayed-summary-125s",
        "suite": "initial",
        "trigger": "manual",
        "summary_refusals": 0,
        "summary_delay_seconds": 125,
        "watchdog_seconds": 190,
    },
    {
        "name": "auto-first-two-503-then-200",
        "suite": "followup",
        "trigger": "auto",
        "summary_refusals": 2,
        "summary_delay_seconds": 0,
        "watchdog_seconds": 240,
    },
    {
        "name": "auto-persistent-summary-503",
        "suite": "followup",
        "trigger": "auto",
        "summary_refusals": -1,
        "summary_delay_seconds": 0,
        "watchdog_seconds": 300,
    },
    {
        "name": "manual-first-120s-503-then-200",
        "suite": "followup",
        "trigger": "manual",
        "summary_refusals": 0,
        "summary_delay_seconds": 0,
        "summary_plan": [
            {"status": 503, "delay_seconds": 120},
            {"status": 200, "delay_seconds": 0},
        ],
        "watchdog_seconds": 300,
    },
    {
        "name": "auto-first-120s-503-then-200",
        "suite": "followup",
        "trigger": "auto",
        "summary_refusals": 0,
        "summary_delay_seconds": 0,
        "summary_plan": [
            {"status": 503, "delay_seconds": 120},
            {"status": 200, "delay_seconds": 0},
        ],
        "watchdog_seconds": 300,
    },
    {
        "name": "receipt-marker-manual-inside-summary",
        "suite": "receipt-marker",
        "trigger": "manual",
        "summary_refusals": 0,
        "summary_delay_seconds": 0,
        "receipt_marker_position": "inside",
        "expected_marker_in_native_anchor": True,
        "watchdog_seconds": 90,
    },
    {
        "name": "receipt-marker-auto-inside-summary",
        "suite": "receipt-marker",
        "trigger": "auto",
        "summary_refusals": 0,
        "summary_delay_seconds": 0,
        "receipt_marker_position": "inside",
        "expected_marker_in_native_anchor": True,
        "watchdog_seconds": 90,
    },
    {
        "name": "receipt-marker-manual-after-summary",
        "suite": "receipt-marker",
        "trigger": "manual",
        "summary_refusals": 0,
        "summary_delay_seconds": 0,
        "receipt_marker_position": "after",
        "expected_marker_in_native_anchor": None,
        "watchdog_seconds": 90,
    },
    {
        "name": "d5-coded-refusal-manual-carry-proof-missing",
        "suite": "coded-refusal",
        "trigger": "manual",
        "summary_refusals": 0,
        "summary_delay_seconds": 0,
        "summary_plan": [
            {"status": 503, "delay_seconds": 0},
            {"status": 200, "delay_seconds": 0},
        ],
        "refusal_code": "d5_carry_proof_missing",
        "expected_refusal_body": '{"error":{"code":"d5_carry_proof_missing","message":"Context preservation evidence is missing. This turn was not sent.","type":"overloaded_error"},"type":"error"}',
        "receipt_marker_position": "inside",
        "expected_marker_in_native_anchor": True,
        "watchdog_seconds": 120,
    },
    {
        "name": "d5-coded-refusal-auto-carry-proof-missing",
        "suite": "coded-refusal",
        "trigger": "auto",
        "summary_refusals": 0,
        "summary_delay_seconds": 0,
        "summary_plan": [
            {"status": 503, "delay_seconds": 0},
            {"status": 200, "delay_seconds": 0},
        ],
        "refusal_code": "d5_carry_proof_missing",
        "expected_refusal_body": '{"error":{"code":"d5_carry_proof_missing","message":"Context preservation evidence is missing. This turn was not sent.","type":"overloaded_error"},"type":"error"}',
        "receipt_marker_position": "inside",
        "expected_marker_in_native_anchor": True,
        "watchdog_seconds": 120,
    },
)


def utc_now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def sha256_bytes(value):
    return hashlib.sha256(value).hexdigest()


def d5_refusal_body(error_code):
    """Serialize a test-only candidate for the gateway-owned D5 refusal contract."""
    try:
        message = D5_REFUSAL_MESSAGES[error_code]
    except KeyError as error:
        raise ValueError(f"unknown D5 refusal code: {error_code}") from error
    return json.dumps(
        {
            "error": {
                "code": error_code,
                "message": message,
                "type": "overloaded_error",
            },
            "type": "error",
        },
        separators=(",", ":"),
    ).encode("utf-8")


def refusal_body(error_code, fallback_message):
    """Keep historical calibration bytes unless a D5 experiment opts in."""
    if error_code:
        return d5_refusal_body(error_code)
    return json.dumps(
        {
            "type": "error",
            "error": {
                "type": "overloaded_error",
                "message": fallback_message,
            },
        }
    ).encode()


def text_blocks(message):
    """Return authored text blocks, excluding text nested in tool results."""
    content = message.get("content")
    if isinstance(content, str):
        return [(0, "string", content)]
    if not isinstance(content, list):
        return []
    found = []
    for index, block in enumerate(content):
        if not isinstance(block, dict) or block.get("type") != "text":
            continue
        text = block.get("text")
        if isinstance(text, str):
            found.append((index, "text", text))
    return found


def generate_receipt_marker():
    """Create the exact synthetic D5 receipt marker carried by this probe."""
    receipt_id = str(uuid.uuid4())
    nonce = base64.b32encode(os.urandom(12)).decode("ascii").rstrip("=").lower()
    marker = f" mc-d5:{receipt_id}:{nonce}"
    facts = receipt_marker_facts(marker)
    if not facts["valid"]:
        raise RuntimeError(f"generated invalid receipt marker: {facts['errors']}")
    return marker


def receipt_marker_facts(marker):
    errors = []
    try:
        encoded = marker.encode("ascii")
    except UnicodeEncodeError:
        encoded = b""
        errors.append("marker is not ASCII")
    match = RECEIPT_MARKER.fullmatch(marker)
    nonce_bytes = None
    receipt_id = None
    uuid_version = None
    if match is None:
        errors.append("marker does not match the lowercase receipt wire shape")
    else:
        receipt_id, nonce = match.groups()
        parsed = uuid.UUID(receipt_id)
        uuid_version = parsed.version
        if str(parsed) != receipt_id:
            errors.append("receipt UUID is not canonical lowercase hyphenated text")
        try:
            nonce_bytes = base64.b32decode((nonce.upper() + "====").encode("ascii"))
        except ValueError:
            errors.append("receipt nonce is not unpadded RFC 4648 base32")
        if nonce_bytes is not None:
            if len(nonce_bytes) != 12:
                errors.append("receipt nonce does not decode to 12 bytes")
            canonical_nonce = (
                base64.b32encode(nonce_bytes).decode("ascii").rstrip("=").lower()
            )
            if canonical_nonce != nonce:
                errors.append("receipt nonce has non-canonical unused trailing bits")
    if len(encoded) != 64:
        errors.append(f"marker is {len(encoded)} ASCII bytes instead of 64")
    return {
        "valid": not errors,
        "errors": errors,
        "ascii_bytes": len(encoded),
        "receipt_uuid": receipt_id,
        "uuid_version": uuid_version,
        "nonce_bytes": len(nonce_bytes) if nonce_bytes is not None else None,
    }


def receipt_summary_response(marker, position):
    if position == "inside":
        return f"<summary>\n{RECEIPT_INNER_TEXT}{marker}\n</summary>"
    if position == "after":
        return f"<summary>\n{RECEIPT_INNER_TEXT}\n</summary>{marker}"
    raise ValueError(f"unsupported receipt marker position: {position}")


def summary_payload(response_text):
    start_tag = "<summary>"
    end_tag = "</summary>"
    start = response_text.find(start_tag)
    end = response_text.find(end_tag, start + len(start_tag))
    if start < 0 or end < 0:
        return None
    return response_text[start + len(start_tag) : end].strip("\n")


def native_inner_anchor(text):
    """Extract the summary payload from Claude's native continuation wrapper."""
    prefix = "Summary:\n"
    suffix = "\n\nIf you need specific details"
    start = text.find(prefix)
    if start < 0:
        return None
    start += len(prefix)
    end = text.find(suffix, start)
    if end < 0:
        return None
    return text[start:end]


def tool_result_marker_count(message, marker):
    content = message.get("content")
    if not isinstance(content, list):
        return 0
    return sum(
        value.count(marker)
        for block in content
        if isinstance(block, dict) and block.get("type") == "tool_result"
        for value in strings_in(block.get("content"))
    )


def first_native_user_message_facts(request, marker):
    """Inspect direct text on the first user message in a native following request."""
    facts = {
        "message_index": None,
        "direct_text_block_count": 0,
        "direct_text_blocks": [],
        "direct_marker_count": 0,
        "native_wrapper_block_index": None,
        "native_wrapper_utf8_bytes": None,
        "native_wrapper_sha256": None,
        "tool_result_marker_count": 0,
        "inner_anchor": None,
        "inner_anchor_utf8_bytes": None,
        "inner_anchor_sha256": None,
        "inner_anchor_marker_count": 0,
        "inner_anchor_has_summary_tags": None,
    }
    messages = request.get("messages")
    if not isinstance(messages, list):
        return facts
    for message_index, message in enumerate(messages):
        if not isinstance(message, dict) or message.get("role") != "user":
            continue
        direct = text_blocks(message)
        direct_shapes = [
            {
                "block_index": block_index,
                "block_type": block_type,
                "utf8_bytes": len(text.encode()),
                "sha256": sha256_bytes(text.encode()),
                "marker_count": text.count(marker),
            }
            for block_index, block_type, text in direct
        ]
        anchors = [
            (block_index, text, native_inner_anchor(text))
            for block_index, _, text in direct
        ]
        anchors = [
            (index, text, anchor)
            for index, text, anchor in anchors
            if anchor is not None
        ]
        wrapper = anchors[0][1] if anchors else None
        anchor = anchors[0][2] if anchors else None
        facts.update(
            {
                "message_index": message_index,
                "direct_text_block_count": len(direct),
                "direct_text_blocks": direct_shapes,
                "direct_marker_count": sum(text.count(marker) for _, _, text in direct),
                "tool_result_marker_count": tool_result_marker_count(message, marker),
                "native_wrapper_block_index": anchors[0][0] if anchors else None,
                "native_wrapper_utf8_bytes": (
                    len(wrapper.encode()) if wrapper is not None else None
                ),
                "native_wrapper_sha256": (
                    sha256_bytes(wrapper.encode()) if wrapper is not None else None
                ),
                "inner_anchor": anchor,
                "inner_anchor_block_index": anchors[0][0] if anchors else None,
                "inner_anchor_utf8_bytes": len(anchor.encode()) if anchor is not None else None,
                "inner_anchor_sha256": sha256_bytes(anchor.encode()) if anchor is not None else None,
                "inner_anchor_marker_count": anchor.count(marker) if anchor is not None else 0,
                "inner_anchor_has_summary_tags": (
                    "<summary>" in anchor or "</summary>" in anchor
                    if anchor is not None
                    else None
                ),
            }
        )
        return facts
    return facts


def native_compact_summary_facts(path, marker):
    """Inspect the first compact-summary user row in Claude's native transcript."""
    facts = {
        "compact_boundary_count": 0,
        "compact_summary_count": 0,
        "direct_text_blocks": [],
        "direct_marker_count": 0,
        "native_wrapper_utf8_bytes": None,
        "native_wrapper_sha256": None,
        "tool_result_marker_count": 0,
        "inner_anchor": None,
        "inner_anchor_utf8_bytes": None,
        "inner_anchor_sha256": None,
        "inner_anchor_marker_count": 0,
        "inner_anchor_has_summary_tags": None,
    }
    compact_messages = []
    with Path(path).open(encoding="utf-8", errors="replace") as handle:
        for line in handle:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("type") == "compact_boundary" or (
                row.get("type") == "system" and row.get("subtype") == "compact_boundary"
            ):
                facts["compact_boundary_count"] += 1
            if row.get("type") == "user" and row.get("isCompactSummary") is True:
                message = row.get("message")
                if isinstance(message, dict) and message.get("role") == "user":
                    compact_messages.append(message)
    facts["compact_summary_count"] = len(compact_messages)
    if not compact_messages:
        return facts
    message = compact_messages[0]
    direct = text_blocks(message)
    direct_shapes = [
        {
            "block_index": block_index,
            "block_type": block_type,
            "utf8_bytes": len(text.encode()),
            "sha256": sha256_bytes(text.encode()),
            "marker_count": text.count(marker),
        }
        for block_index, block_type, text in direct
    ]
    anchors = [
        (text, native_inner_anchor(text)) for _, _, text in direct
    ]
    anchors = [(text, anchor) for text, anchor in anchors if anchor is not None]
    wrapper = anchors[0][0] if anchors else None
    anchor = anchors[0][1] if anchors else None
    facts.update(
        {
            "direct_text_blocks": direct_shapes,
            "direct_marker_count": sum(text.count(marker) for _, _, text in direct),
            "native_wrapper_utf8_bytes": (
                len(wrapper.encode()) if wrapper is not None else None
            ),
            "native_wrapper_sha256": (
                sha256_bytes(wrapper.encode()) if wrapper is not None else None
            ),
            "tool_result_marker_count": tool_result_marker_count(message, marker),
            "inner_anchor": anchor,
            "inner_anchor_utf8_bytes": len(anchor.encode()) if anchor is not None else None,
            "inner_anchor_sha256": sha256_bytes(anchor.encode()) if anchor is not None else None,
            "inner_anchor_marker_count": anchor.count(marker) if anchor is not None else 0,
            "inner_anchor_has_summary_tags": (
                "<summary>" in anchor or "</summary>" in anchor
                if anchor is not None
                else None
            ),
        }
    )
    return facts


def receipt_response_facts(response_text, marker):
    encoded = response_text.encode()
    payload = summary_payload(response_text)
    return {
        "utf8_bytes": len(encoded),
        "sha256": sha256_bytes(encoded),
        "marker_count": response_text.count(marker),
        "summary_payload": payload,
        "summary_payload_marker_count": payload.count(marker) if payload is not None else None,
    }


def receipt_marker_contract(response_facts, request_facts, transcript_facts, marker, expected):
    response_payload_count = 1 if expected is True else 0
    observed_count = request_facts["direct_marker_count"]
    required_count = observed_count if expected is None else (1 if expected else 0)
    expected_anchor = RECEIPT_INNER_TEXT + (marker if required_count == 1 else "")
    failures = []
    if not receipt_marker_facts(marker)["valid"]:
        failures.append("receipt marker encoding is invalid")
    if response_facts["marker_count"] != 1:
        failures.append("provider response did not contain exactly one marker")
    if response_facts["summary_payload_marker_count"] != response_payload_count:
        failures.append("provider summary payload marker position did not match the case")
    if expected is None and observed_count not in (0, 1):
        failures.append("outside-summary control produced an ambiguous direct marker count")
    for label, facts in (("following request", request_facts), ("native transcript", transcript_facts)):
        if facts["direct_marker_count"] != required_count:
            failures.append(f"{label} direct text marker count was not {required_count}")
        if facts["tool_result_marker_count"] != 0:
            failures.append(f"{label} carried the marker in a tool result")
        if facts["inner_anchor_marker_count"] != required_count:
            failures.append(f"{label} native inner anchor marker count was not {required_count}")
        if facts["inner_anchor_has_summary_tags"] is not False:
            failures.append(f"{label} native inner anchor retained summary tags or was absent")
        if facts["inner_anchor"] != expected_anchor:
            failures.append(f"{label} native inner anchor was not the exact extracted payload")
    if transcript_facts["compact_boundary_count"] < 1:
        failures.append("native transcript had no compact boundary")
    if transcript_facts["compact_summary_count"] < 1:
        failures.append("native transcript had no compact-summary user row")
    return {
        "passed": not failures,
        "expected_marker_in_native_anchor": expected,
        "observed_marker_in_native_anchor": required_count == 1,
        "observation": "survived" if required_count == 1 else "absent",
        "failures": failures,
    }


def compaction_match(messages):
    """Classify only a command appended to the newest authored user message."""
    evidence = {
        "is_compaction": False,
        "newest_authored_index": None,
        "newest_authored_role": None,
        "matched_block_index": None,
        "matched_block_type": None,
        "matched_text_prefix": None,
        "matched_text_sha256": None,
    }
    if not isinstance(messages, list):
        return evidence
    for message_index in range(len(messages) - 1, -1, -1):
        message = messages[message_index]
        if not isinstance(message, dict) or message.get("role") == "system":
            continue
        evidence["newest_authored_index"] = message_index
        evidence["newest_authored_role"] = message.get("role")
        if message.get("role") != "user":
            return evidence
        for block_index, block_type, text in text_blocks(message):
            if text.startswith(COMPACTION_PREFIX):
                evidence.update(
                    {
                        "is_compaction": True,
                        "matched_block_index": block_index,
                        "matched_block_type": block_type,
                        "matched_text_prefix": text[:160],
                        "matched_text_sha256": sha256_bytes(text.encode()),
                    }
                )
                return evidence
        return evidence
    return evidence


def fault_for_request(
    messages,
    summary_attempt,
    summary_refusals,
    summary_delay_seconds,
    summary_plan=None,
):
    """Return the fault for this request; ordinary turns are always untouched."""
    match = compaction_match(messages)
    if not match["is_compaction"]:
        return {"status": 200, "delay_seconds": 0, "match": match}
    if summary_plan:
        index = min(max(summary_attempt - 1, 0), len(summary_plan) - 1)
        step = summary_plan[index]
        return {
            "status": int(step["status"]),
            "delay_seconds": float(step.get("delay_seconds", 0)),
            "match": match,
        }
    refuse = summary_refusals < 0 or summary_attempt <= summary_refusals
    return {
        "status": 503 if refuse else 200,
        "delay_seconds": float(summary_delay_seconds),
        "match": match,
    }


def strings_in(value):
    """Yield strings from a JSON value without mistaking container metadata for content."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, list):
        for item in value:
            yield from strings_in(item)
    elif isinstance(value, dict):
        for item in value.values():
            yield from strings_in(item)


def history_facts(request, summary_marker, warmup_markers):
    """Describe replacement evidence carried by an actual following request body."""
    text = "\n".join(strings_in({
        "system": request.get("system") or [],
        "messages": request.get("messages") or [],
    }))
    present = [marker for marker in warmup_markers if marker in text]
    return {
        "summary_marker_present": summary_marker in text,
        "warmup_markers_present": present,
        "warmup_markers_absent": [marker for marker in warmup_markers if marker not in text],
        "successful_compact_boundary_present": (
            "Compacted (ctrl+o" in text or "Conversation compacted" in text
        ),
    }


def history_contract(facts, warmup_markers, expect_replacement):
    """Judge success from content replacement, not merely from a provider HTTP 200."""
    if expect_replacement:
        passed = facts["summary_marker_present"] and not facts["warmup_markers_present"]
        reason = "summary marker present and warmup history absent" if passed else (
            "following request did not carry the unique summary as replacement history"
        )
    else:
        passed = (
            not facts["summary_marker_present"]
            and facts["warmup_markers_present"] == warmup_markers
            and not facts["successful_compact_boundary_present"]
        )
        reason = "warmup history retained with no summary or successful compact boundary" if passed else (
            "failed compaction changed or lost the warmup history"
        )
    return {"passed": passed, "reason": reason, "expect_replacement": expect_replacement}


def native_transcript_facts(path, summary_marker, warmup_markers):
    """Read the append-only native transcript for boundary and content evidence."""
    text = Path(path).read_text(encoding="utf-8", errors="replace")
    compact_boundary_count = 0
    for line in text.splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get("type") == "compact_boundary" or (
            row.get("type") == "system" and row.get("subtype") == "compact_boundary"
        ):
            compact_boundary_count += 1
    return {
        "summary_marker_present": summary_marker in text,
        "warmup_markers_present": [marker for marker in warmup_markers if marker in text],
        "compact_boundary_count": compact_boundary_count,
    }


def append_log(row):
    row = dict(row)
    row.setdefault("wall_time", utc_now())
    row.setdefault("monotonic_seconds", round(time.monotonic(), 6))
    with LOG_LOCK:
        with open(PROVIDER["log"], "a", encoding="utf-8") as handle:
            handle.write(json.dumps(row, sort_keys=True) + "\n")
            handle.flush()


def sse(kind, payload):
    return f"event: {kind}\ndata: {json.dumps(payload)}\n\n".encode()


def wait_for_delay_or_close(connection, seconds):
    """Wait before headers while observing a client FIN instead of inferring one."""
    deadline = time.monotonic() + seconds
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        readable, _, _ = select.select([connection], [], [], min(remaining, 0.05))
        if not readable:
            continue
        try:
            pending = connection.recv(1, socket.MSG_PEEK)
        except (BlockingIOError, InterruptedError):
            continue
        except (ConnectionResetError, OSError):
            return round(time.monotonic(), 6)
        if pending == b"":
            return round(time.monotonic(), 6)
        # A pipelined byte is not a close. Avoid spinning while the current response waits.
        time.sleep(min(remaining, 0.05))


class CalibrationProvider(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_GET(self):
        body = b'{"ok":true,"data":[]}'
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        length = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(length)
        request_started = round(time.monotonic(), 6)
        try:
            request = json.loads(raw)
        except ValueError:
            request = {}
        messages = request.get("messages") or []
        preliminary = compaction_match(messages)
        with PROVIDER["state_lock"]:
            PROVIDER["request_count"] += 1
            request_number = PROVIDER["request_count"]
            summary_attempt = None
            if preliminary["is_compaction"]:
                PROVIDER["summary_attempts"] += 1
                summary_attempt = PROVIDER["summary_attempts"]
        fault = fault_for_request(
            messages,
            summary_attempt or 0,
            PROVIDER["summary_refusals"],
            PROVIDER["summary_delay_seconds"],
            PROVIDER["summary_plan"],
        )
        match = fault["match"]
        latest = None
        if match["newest_authored_index"] is not None:
            latest = messages[match["newest_authored_index"]]
        latest_texts = [text for _, _, text in text_blocks(latest or {})]
        event = {
            "event": "request",
            "request_number": request_number,
            "request_started_monotonic_seconds": request_started,
            "path": self.path,
            "body_bytes": len(raw),
            "body_sha256": sha256_bytes(raw),
            "model": request.get("model"),
            "stream": request.get("stream"),
            "message_count": len(messages),
            "request_kind": "summary" if match["is_compaction"] else "ordinary",
            "summary_attempt": summary_attempt,
            "planned_http_status": fault["status"],
            "planned_delay_seconds": fault["delay_seconds"],
            "recognition": match,
            "newest_authored_text_prefixes": [text[:160] for text in latest_texts],
            "newest_authored_text_sha256": [sha256_bytes(text.encode()) for text in latest_texts],
        }
        append_log(event)
        request_dump = Path(PROVIDER["request_dump_dir"]) / f"request-{request_number}.json"
        request_dump.write_bytes(raw)

        if match["is_compaction"] and summary_attempt == 1:
            dump = Path(PROVIDER["summary_dump"])
            dump.write_bytes(raw)

        if fault["delay_seconds"]:
            closed_at = wait_for_delay_or_close(self.connection, fault["delay_seconds"])
            if closed_at is not None:
                append_log(
                    {
                        "event": "response",
                        "request_number": request_number,
                        "request_kind": event["request_kind"],
                        "summary_attempt": summary_attempt,
                        "http_status_sent": None,
                        "outcome": "client_closed_before_status",
                        "client_close_observed_monotonic_seconds": closed_at,
                        "elapsed_seconds": round(closed_at - request_started, 6),
                    }
                )
                self.close_connection = True
                return

        response_started = round(time.monotonic(), 6)
        response_capture = None
        try:
            if fault["status"] == 503:
                body = refusal_body(PROVIDER["error_code"], PROVIDER["error_message"])
                self.send_response(503)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                self.wfile.flush()
                response_capture = capture_response_body(
                    request_number, 503, "application/json", body
                )
            else:
                text = (
                    PROVIDER["summary_response_text"]
                    if match["is_compaction"]
                    else "acknowledged calibration turn"
                )
                response_capture = self._send_stream(request, request_number, text)
        except (BrokenPipeError, ConnectionResetError, OSError) as error:
            closed_at = round(time.monotonic(), 6)
            append_log(
                {
                    "event": "response",
                    "request_number": request_number,
                    "request_kind": event["request_kind"],
                    "summary_attempt": summary_attempt,
                    "http_status_sent": fault["status"],
                    "response_started_monotonic_seconds": response_started,
                    "outcome": "connection_error_while_sending",
                    "connection_error": type(error).__name__,
                    "client_close_observed_monotonic_seconds": closed_at,
                    "elapsed_seconds": round(closed_at - request_started, 6),
                    "response_body": response_capture,
                }
            )
            self.close_connection = True
            return
        completed = round(time.monotonic(), 6)
        append_log(
            {
                "event": "response",
                "request_number": request_number,
                "request_kind": event["request_kind"],
                "summary_attempt": summary_attempt,
                "http_status_sent": fault["status"],
                "response_started_monotonic_seconds": response_started,
                "response_completed_monotonic_seconds": completed,
                "outcome": "completed",
                "elapsed_seconds": round(completed - request_started, 6),
                "response_body": response_capture,
            }
        )

    def _send_stream(self, request, request_number, text):
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("cache-control", "no-cache")
        self.send_header("transfer-encoding", "chunked")
        self.end_headers()
        frames = [
            sse(
                "message_start",
                {
                    "type": "message_start",
                    "message": {
                        "id": f"msg_calibration_{request_number:04d}",
                        "type": "message",
                        "role": "assistant",
                        "model": request.get("model", "fake"),
                        "content": [],
                        "stop_reason": None,
                        "usage": {
                            "input_tokens": (
                                PROVIDER["auto_input_tokens"]
                                if PROVIDER["auto_usage_marker"]
                                and PROVIDER["auto_usage_marker"]
                                in "\n".join(strings_in(request.get("messages") or []))
                                else PROVIDER["input_tokens"]
                            ),
                            "output_tokens": 1,
                            "cache_read_input_tokens": 0,
                            "cache_creation_input_tokens": 0,
                        },
                    },
                },
            ),
            sse(
                "content_block_start",
                {
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {"type": "text", "text": ""},
                },
            ),
            sse("ping", {"type": "ping"}),
            sse(
                "content_block_delta",
                {
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "text_delta", "text": text},
                },
            ),
            sse("content_block_stop", {"type": "content_block_stop", "index": 0}),
            sse(
                "message_delta",
                {
                    "type": "message_delta",
                    "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                    "usage": {"output_tokens": 10},
                },
            ),
            sse("message_stop", {"type": "message_stop"}),
        ]
        for frame in frames:
            self.wfile.write(f"{len(frame):X}\r\n".encode() + frame + b"\r\n")
            self.wfile.flush()
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()
        return capture_response_body(
            request_number, 200, "text/event-stream", b"".join(frames)
        )


class PtySession:
    def __init__(self, argv, env, cwd, raw_path):
        self.argv = argv
        self.raw_path = Path(raw_path)
        self.raw_handle = self.raw_path.open("wb")
        self.raw = bytearray()
        self.eof = False
        self.returncode = None
        self.pid, self.fd = pty.fork()
        if self.pid == 0:
            os.chdir(cwd)
            os.execve(argv[0], argv, env)

    def pump(self, timeout=0.1):
        if self.eof:
            self._poll()
            time.sleep(min(timeout, 0.05))
            return b""
        readable, _, _ = select.select([self.fd], [], [], timeout)
        if not readable:
            self._poll()
            return b""
        try:
            chunk = os.read(self.fd, 65536)
        except OSError:
            chunk = b""
        if not chunk:
            self.eof = True
            self._poll()
            return b""
        self.raw.extend(chunk)
        self.raw_handle.write(chunk)
        self.raw_handle.flush()
        self._poll()
        return chunk

    def send(self, text):
        os.write(self.fd, text.encode())
        time.sleep(0.2)
        os.write(self.fd, b"\r")

    def text(self):
        text = ANSI.sub(b"", bytes(self.raw)).decode("utf-8", "replace")
        return text.replace("\r\n", "\n")

    def _poll(self):
        if self.returncode is not None:
            return
        try:
            waited, status = os.waitpid(self.pid, os.WNOHANG)
        except ChildProcessError:
            return
        if waited:
            self.returncode = os.waitstatus_to_exitcode(status)

    def finish(self):
        """Stop this session's own pty child, asked to exit first and signalled only by pid.

        The pty child was forked here, so it is this process's direct child and its pid is
        reserved until it is reaped. Its process group is never signalled: members of that
        group were started by the child, not here. Once the child is reaped there is no
        reservation left, so nothing is sent to that number afterwards.
        """
        if self.returncode is None:
            try:
                self.send("/exit")
            except OSError:
                pass
            deadline = time.monotonic() + 4
            while self.returncode is None and time.monotonic() < deadline:
                self.pump(0.1)
        if self.returncode is None:
            self.signal_own_child(signal.SIGTERM)
            deadline = time.monotonic() + 3
            while self.returncode is None and time.monotonic() < deadline:
                self.pump(0.1)
        if self.returncode is None:
            self.signal_own_child(signal.SIGKILL)
            try:
                _, status = os.waitpid(self.pid, 0)
                self.returncode = os.waitstatus_to_exitcode(status)
            except ChildProcessError:
                pass
        try:
            os.close(self.fd)
        except OSError:
            pass
        self.raw_handle.close()

    def signal_own_child(self, signum):
        """Signal the pty child by its own pid, and only while it is still unreaped."""
        if self.returncode is not None or self.pid <= 1:
            return
        try:
            os.kill(self.pid, signum)
        except (ProcessLookupError, PermissionError):
            pass
        try:
            os.close(self.fd)
        except OSError:
            pass
        self.raw_handle.close()


def read_events(path):
    events = []
    try:
        with open(path, encoding="utf-8") as handle:
            for line in handle:
                try:
                    events.append(json.loads(line))
                except ValueError:
                    continue
    except OSError:
        pass
    return events


def wait_until(session, predicate, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        session.pump(min(0.1, max(0.0, deadline - time.monotonic())))
        value = predicate()
        if value:
            return value
        if session.returncode is not None:
            return predicate()
    return predicate()


def settle_screen(session, seconds=1.5):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if session.pump(0.1):
            deadline = time.monotonic() + seconds


def process_stop(proc):
    """Stop one child this call started, through the handle that reserves its pid.

    Its process group is not signalled: other members were started by the child, and none of
    them was recorded when it started. A child that outlives SIGKILL is reported rather than
    signalled again after its pid has been released by the reap.
    """
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=3)
        return
    except subprocess.TimeoutExpired:
        pass
    if proc.poll() is None:
        proc.kill()
    try:
        proc.wait(timeout=3)
    except subprocess.TimeoutExpired:
        print("calibration child %s survived SIGKILL" % proc.pid)


def snapshot_native_transcript(case_dir, config_dir, home_dir, phase):
    candidates = []
    for root in (config_dir, home_dir):
        candidates.extend(Path(root).glob("**/*.jsonl"))
    candidates = [path for path in candidates if path.is_file()]
    if not candidates:
        result = {"phase": phase, "source": None, "line_count": 0, "record_types": {}}
    else:
        source = max(candidates, key=lambda path: (path.stat().st_mtime_ns, path.stat().st_size))
        rows = []
        with source.open(encoding="utf-8", errors="replace") as handle:
            for line in handle:
                try:
                    rows.append(json.loads(line))
                except ValueError:
                    rows.append({"type": "unparsed"})
        destination = Path(case_dir) / f"native-transcript-{phase}.jsonl"
        shutil.copyfile(source, destination)
        result = {
            "phase": phase,
            "source": str(source),
            "snapshot": str(destination),
            "line_count": len(rows),
            "record_types": dict(collections.Counter(row.get("type", "missing") for row in rows)),
        }
    with (Path(case_dir) / "native-transcript-counts.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(result, sort_keys=True) + "\n")
    return result


def executable_facts(executable):
    resolved = str(Path(executable).resolve())
    version = subprocess.run(
        [resolved, "--version"], capture_output=True, text=True, timeout=15, check=True
    ).stdout.strip()
    return {
        "requested": executable,
        "resolved": resolved,
        "version": version,
        "sha256": sha256_bytes(Path(resolved).read_bytes()),
    }


def git_facts(repo):
    head = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, check=True
    ).stdout.strip()
    status = subprocess.run(
        ["git", "status", "--porcelain"], cwd=repo, capture_output=True, text=True, check=True
    ).stdout.splitlines()
    return {"source_sha": head, "source_modified": bool(status), "status_entries": status}


def safe_environment(case_dir, base_url):
    home = Path(case_dir) / "home"
    config = Path(case_dir) / "claude-config"
    runtime = Path(case_dir) / "runtime"
    temp = runtime / "tmp"
    for path in (home, config, runtime, temp):
        path.mkdir(parents=True, exist_ok=True)
    env = {
        "PATH": "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
        "HOME": str(home),
        "USER": "calibration",
        "LOGNAME": "calibration",
        "SHELL": "/bin/sh",
        "TMPDIR": str(temp),
        "TERM": "xterm-256color",
        "LANG": "en_US.UTF-8",
        "LC_ALL": "en_US.UTF-8",
        "ANTHROPIC_BASE_URL": base_url,
        "ANTHROPIC_API_KEY": "fake",
        "CLAUDE_CONFIG_DIR": str(config),
        "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
        "DISABLE_AUTOUPDATER": "1",
        "DISABLE_ERROR_REPORTING": "1",
        "DISABLE_TELEMETRY": "1",
        "NO_PROXY": "127.0.0.1,localhost",
    }
    return env, home, config


def loopback_proof(url):
    parsed = urllib.parse.urlparse(url)
    address = ipaddress.ip_address(parsed.hostname)
    return {
        "url": url,
        "scheme": parsed.scheme,
        "host": parsed.hostname,
        "port": parsed.port,
        "is_loopback": address.is_loopback,
        "forbidden_port": parsed.port in FORBIDDEN_PORTS,
    }


def write_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def capture_response_body(request_number, status, content_type, body):
    """Record the exact HTTP entity body only after the provider sent it."""
    path = Path(PROVIDER["response_dump_dir"]) / f"response-{request_number}-{status}.bin"
    path.write_bytes(body)
    return {
        "path": str(path),
        "bytes": len(body),
        "sha256": sha256_bytes(body),
        "content_type": content_type,
        "provenance": "provider-recorded HTTP entity bytes after successful socket writes",
    }


def provider_for_case(script, case, case_dir):
    log = Path(case_dir) / "provider.jsonl"
    ready = Path(case_dir) / "provider-ready.json"
    dump = Path(case_dir) / "first-summary-request.json"
    request_dump_dir = Path(case_dir) / "request-bodies"
    response_dump_dir = Path(case_dir) / "response-bodies"
    request_dump_dir.mkdir()
    response_dump_dir.mkdir()
    if case.get("receipt_marker_position"):
        summary_marker = generate_receipt_marker()
        history_marker = RECEIPT_INNER_TEXT
        summary_response_text = receipt_summary_response(
            summary_marker, case["receipt_marker_position"]
        )
    else:
        summary_marker = f"NATIVE_COMPACTION_SUMMARY::{case['name']}"
        history_marker = summary_marker
        summary_response_text = (
            f"<summary>\n{summary_marker}\n"
            "The disposable conversation contained calibration-only turns.\n</summary>"
        )
    response_bytes = summary_response_text.encode()
    response_path = Path(case_dir) / "summary-response-text.bin"
    response_path.write_bytes(response_bytes)
    response_capture = {
        "path": str(response_path),
        "utf8_bytes": len(response_bytes),
        "sha256": sha256_bytes(response_bytes),
    }
    auto_usage_marker = f"AUTO_COMPACTION_ARM::{case['name']}"
    stdout = (Path(case_dir) / "provider-terminal.txt").open("w", encoding="utf-8")
    command = [
        sys.executable,
        str(script),
        "serve",
        "--port",
        "0",
        "--ready-file",
        str(ready),
        "--log",
        str(log),
        "--summary-dump",
        str(dump),
        "--summary-refusals",
        str(case["summary_refusals"]),
        "--summary-delay-seconds",
        str(case["summary_delay_seconds"]),
        "--summary-plan-json",
        json.dumps(case.get("summary_plan") or []),
        "--summary-marker",
        summary_marker,
        "--summary-response-text",
        summary_response_text,
        "--request-dump-dir",
        str(request_dump_dir),
        "--response-dump-dir",
        str(response_dump_dir),
        "--error-code",
        case.get("refusal_code", ""),
        "--input-tokens",
        str(case.get("input_tokens", 20000)),
        "--auto-input-tokens",
        str(case.get("auto_input_tokens", 99000)),
        "--auto-usage-marker",
        auto_usage_marker,
        "--error-message",
        f"native-compaction-calibration-{case['name']}-summary-overloaded",
    ]
    proc = subprocess.Popen(
        command,
        stdout=stdout,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    found = wait_for_file(ready, 10, proc)
    if not found:
        stdout.close()
        process_stop(proc)
        raise RuntimeError(f"provider did not become ready; see {case_dir}/provider-terminal.txt")
    details = json.loads(ready.read_text(encoding="utf-8"))
    return (
        proc,
        stdout,
        command,
        log,
        details,
        summary_marker,
        history_marker,
        auto_usage_marker,
        response_capture,
    )


def wait_for_file(path, timeout, proc=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if Path(path).exists():
            return True
        if proc is not None and proc.poll() is not None:
            return False
        time.sleep(0.05)
    return Path(path).exists()


def response_for(events, request_number):
    return next(
        (
            event
            for event in events
            if event.get("event") == "response" and event.get("request_number") == request_number
        ),
        None,
    )


def request_events(events, kind=None):
    rows = [event for event in events if event.get("event") == "request"]
    if kind is not None:
        rows = [event for event in rows if event.get("request_kind") == kind]
    return rows


def is_auxiliary_title_request(event):
    prefixes = event.get("newest_authored_text_prefixes") or []
    return event.get("message_count") == 1 and any(
        text.startswith("<session>\n")
        and "Write the title in the predominant" in text
        for text in prefixes
        if isinstance(text, str)
    )


def first_actual_ordinary_after_successful_summary(events):
    """Select the first conversation request after the recorded successful summary."""
    successful = []
    for request in request_events(events, "summary"):
        response = response_for(events, request.get("request_number"))
        if not response or response.get("http_status_sent") != 200:
            continue
        if response.get("outcome") != "completed":
            continue
        number = request.get("request_number")
        if isinstance(number, int):
            successful.append(number)
    if not successful:
        return None
    # The client can act on received bytes before the provider records completion.
    # This fixture drives one conversation serially; exclude its independent title call.
    summary_request_number = min(successful)
    candidates = [
        request
        for request in request_events(events, "ordinary")
        if (request.get("path") or "").split("?", 1)[0] == "/v1/messages"
        and request.get("request_number", -1) > summary_request_number
        and not is_auxiliary_title_request(request)
    ]
    return min(
        candidates,
        key=lambda request: request["request_number"],
        default=None,
    )


def receipt_request_artifact(case_dir, event, marker):
    if event is None:
        return None
    path = Path(case_dir) / "request-bodies" / f"request-{event['request_number']}.json"
    raw = path.read_bytes()
    body = json.loads(raw)
    capture_sha256 = sha256_bytes(raw)
    return {
        "request_number": event["request_number"],
        "request_started_monotonic_seconds": event[
            "request_started_monotonic_seconds"
        ],
        "selection": "first subsequent non-title ordinary /v1/messages request in the serialized fixture, paired to a successful summary",
        "capture": {
            "path": str(path),
            "bytes": len(raw),
            "sha256": capture_sha256,
            "matches_recorded_event": (
                len(raw) == event.get("body_bytes")
                and capture_sha256 == event.get("body_sha256")
            ),
        },
        "native_user_message": first_native_user_message_facts(body, marker),
    }


def recorded_request_artifact(case_dir, event, selection):
    if event is None:
        return None
    path = Path(case_dir) / "request-bodies" / f"request-{event['request_number']}.json"
    raw = path.read_bytes()
    capture_sha256 = sha256_bytes(raw)
    return {
        "request_number": event["request_number"],
        "summary_attempt": event.get("summary_attempt"),
        "request_started_monotonic_seconds": event["request_started_monotonic_seconds"],
        "selection": selection,
        "recognition": event.get("recognition"),
        "capture": {
            "path": str(path),
            "bytes": len(raw),
            "sha256": capture_sha256,
            "matches_recorded_event": (
                len(raw) == event.get("body_bytes")
                and capture_sha256 == event.get("body_sha256")
            ),
        },
    }


def recorded_response_artifact(event):
    if event is None or not event.get("response_body"):
        return None
    recorded = event["response_body"]
    path = Path(recorded["path"])
    raw = path.read_bytes()
    capture_sha256 = sha256_bytes(raw)
    return {
        "request_number": event["request_number"],
        "summary_attempt": event.get("summary_attempt"),
        "http_status": event.get("http_status_sent"),
        "outcome": event.get("outcome"),
        "response_started_monotonic_seconds": event.get(
            "response_started_monotonic_seconds"
        ),
        "response_completed_monotonic_seconds": event.get(
            "response_completed_monotonic_seconds"
        ),
        "capture": {
            **recorded,
            "matches_recorded_event": (
                len(raw) == recorded.get("bytes")
                and capture_sha256 == recorded.get("sha256")
            ),
            "utf8": raw.decode("utf-8"),
        },
    }


def coded_refusal_retry_contract(
    case,
    summary_rows,
    retry_request,
    refusal_response,
    success_response,
    summary_marker,
):
    """Prove the retry transition from provider-recorded request and response bytes."""
    failures = []
    expected_body = case["expected_refusal_body"]
    if len(summary_rows) != 2:
        failures.append(f"expected exactly 2 summary attempts, observed {len(summary_rows)}")
    if refusal_response is None:
        failures.append("first summary attempt has no recorded response body")
    else:
        capture = refusal_response["capture"]
        if refusal_response["http_status"] != 503 or refusal_response["outcome"] != "completed":
            failures.append("first summary response was not a completed HTTP 503")
        if capture["content_type"] != "application/json":
            failures.append("HTTP 503 content type was not application/json")
        if capture["utf8"] != expected_body:
            failures.append("HTTP 503 bytes did not equal the independently specified literal")
        if not capture["matches_recorded_event"]:
            failures.append("HTTP 503 capture did not match its recorded event")
    if retry_request is None:
        failures.append("no subsequent native summary retry request was captured")
    else:
        if retry_request["summary_attempt"] != 2:
            failures.append("subsequent summary request was not attempt 2")
        if not retry_request["capture"]["matches_recorded_event"]:
            failures.append("summary retry capture did not match its recorded event")
        recognition = retry_request.get("recognition") or {}
        if not recognition.get("is_compaction"):
            failures.append("subsequent request was not recognized as native compaction")
        # The client can retry before the provider records its completion log.
        # This serialized fixture uses request identities, not that observation clock.
        if refusal_response is not None and (
            retry_request["request_number"] <= refusal_response["request_number"]
        ):
            failures.append("summary retry did not follow the refused request")
    if success_response is None:
        failures.append("retry has no recorded successful response body")
    else:
        capture = success_response["capture"]
        if retry_request is not None and (
            success_response["request_number"] != retry_request["request_number"]
        ):
            failures.append("successful response did not belong to the summary retry")
        if success_response["http_status"] != 200 or success_response["outcome"] != "completed":
            failures.append("summary retry response was not a completed HTTP 200")
        if capture["content_type"] != "text/event-stream":
            failures.append("successful summary response was not text/event-stream")
        if capture["utf8"].count(summary_marker) != 1:
            failures.append("successful response entity did not contain exactly one receipt marker")
        if not capture["matches_recorded_event"]:
            failures.append("successful response capture did not match its recorded event")
    return {
        "passed": not failures,
        "error_code_driven": case["refusal_code"],
        "expected_refusal_body_utf8": expected_body,
        "expected_refusal_body_bytes": len(expected_body.encode("utf-8")),
        "expected_refusal_body_sha256": sha256_bytes(expected_body.encode("utf-8")),
        "summary_attempt_count": len(summary_rows),
        "actual_retry_count": max(0, len(summary_rows) - 1),
        "failures": failures,
    }


def completed_ordinary_for_prompt(events, prompt):
    """Return the exact ordinary request/response pair completing a typed prompt."""
    prompt_hash = sha256_bytes(prompt.encode())
    for request in request_events(events, "ordinary"):
        if prompt_hash not in request["newest_authored_text_sha256"]:
            continue
        response = response_for(events, request["request_number"])
        if response is not None:
            return request, response
    return None


def send_ordinary_and_wait(session, log, prompt, timeout=20):
    before = {event.get("request_number") for event in request_events(read_events(log))}
    prompt_hash = sha256_bytes(prompt.encode())
    sent_at = round(time.monotonic(), 6)
    session.send(prompt)

    def completed():
        events = read_events(log)
        for request in request_events(events, "ordinary"):
            number = request["request_number"]
            if number in before or prompt_hash not in request["newest_authored_text_sha256"]:
                continue
            response = response_for(events, number)
            if response is not None:
                return request, response
        return None

    value = wait_until(session, completed, timeout)
    return sent_at, value


def screen_error_excerpt(text, marker):
    position = text.rfind(marker)
    if position < 0:
        return None
    return text[max(0, position - 160) : position + len(marker) + 240]


def run_case(script, executable, output_root, case, global_deadline):
    case_dir = Path(output_root) / "cases" / case["name"]
    case_dir.mkdir(parents=True)
    provider = provider_stdout = session = None
    started_wall = utc_now()
    started_mono = time.monotonic()
    result = {
        "name": case["name"],
        "measurement": "incomplete",
        "started_at": started_wall,
        "fault": {
            "summary_refusals": case["summary_refusals"],
            "summary_delay_seconds": case["summary_delay_seconds"],
            "summary_plan": case.get("summary_plan") or [],
            "refusal_code": case.get("refusal_code"),
        },
        "harness_watchdog_seconds": case["watchdog_seconds"],
        "notes": [],
    }
    try:
        (
            provider,
            provider_stdout,
            provider_command,
            log,
            ready,
            summary_marker,
            history_marker,
            auto_usage_marker,
            response_capture,
        ) = provider_for_case(script, case, case_dir)
        base_url = f"http://{ready['host']}:{ready['port']}"
        proof = loopback_proof(base_url)
        if not proof["is_loopback"] or proof["forbidden_port"]:
            raise RuntimeError(f"unsafe provider endpoint: {proof}")
        env, home, config = safe_environment(case_dir, base_url)
        workspace = case_dir / "workspace"
        workspace.mkdir()
        initial_claude_state = {
            "hasCompletedOnboarding": True,
            "numStartups": 5,
            "customApiKeyResponses": {
                "approved": [env["ANTHROPIC_API_KEY"]],
                "rejected": [],
            },
            "bypassPermissionsModeAccepted": True,
            "projects": {
                str(workspace): {
                    "hasTrustDialogAccepted": True,
                    "projectOnboardingSeenCount": 5,
                }
            },
        }
        write_json(config / ".claude.json", initial_claude_state)
        write_json(case_dir / "initial-claude-state.json", initial_claude_state)
        mcp = case_dir / "empty-mcp.json"
        settings = case_dir / "settings.json"
        write_json(mcp, {"mcpServers": {}})
        write_json(
            settings,
            {
                "autoUpdatesChannel": "stable",
                "permissions": {"defaultMode": "dontAsk"},
            },
        )
        session_id = str(uuid.uuid4())
        debug_file = case_dir / "claude-debug.log"
        argv = [
            executable["resolved"],
            "--bare",
            "--ax-screen-reader",
            "--tools",
            "",
            "--model",
            "sonnet",
            "--mcp-config",
            str(mcp),
            "--strict-mcp-config",
            "--setting-sources",
            "",
            "--settings",
            str(settings),
            "--session-id",
            session_id,
            "--debug-file",
            str(debug_file),
        ]
        if case["trigger"] == "auto":
            argv.extend(["--autocompact", "100k"])
        invocation = {
            "argv": argv,
            "cwd": str(workspace),
            "environment": env,
            "inherited_environment_names": ["PATH"],
            "provider_command": provider_command,
            "provider_binding": ready,
            "base_url_proof": proof,
            "fake_credential": True,
            "trigger": case["trigger"],
            "summary_marker": summary_marker,
            "history_marker": history_marker,
            "summary_response_variant": case.get("receipt_marker_position", "legacy"),
            "summary_response_capture": response_capture,
            "refusal_code": case.get("refusal_code"),
        }
        write_json(case_dir / "invocation.json", invocation)
        session = PtySession(argv, env, str(workspace), case_dir / "pty.raw")
        settle_screen(session, 5)
        startup = session.text()
        startup_failures = (
            "Select login method",
            "custom API key in your environment",
            "trust this folder",
            "Invalid MCP configuration",
        )
        flat_startup = startup.lower().replace(" ", "")
        if any(marker.lower() in startup.lower() for marker in startup_failures) or any(
            marker in flat_startup
            for marker in ("choosethetextstyle", "selectloginmethod", "trustthisfolder")
        ):
            result["notes"].append("startup menu or configuration error blocked the native command")
            return result

        warmup_sent = []
        warmup_markers = []
        for turn in range(1, 4):
            warmup_marker = f"WARMUP::{case['name']}::{turn}"
            warmup_markers.append(warmup_marker)
            sent_at, warmup = send_ordinary_and_wait(
                session,
                log,
                f"{warmup_marker} Return a short acknowledgement.",
                timeout=25,
            )
            warmup_sent.append(sent_at)
            if warmup is None:
                result["notes"].append(
                    f"ordinary warmup {turn} did not complete through the provider"
                )
                return result
            settle_screen(session)
        if case["trigger"] == "auto":
            arm_marker = f"WARMUP::{case['name']}::auto-arm"
            warmup_markers.append(arm_marker)
            arm_sent, armed = send_ordinary_and_wait(
                session,
                log,
                f"{arm_marker} {auto_usage_marker} Return a short acknowledgement.",
                timeout=25,
            )
            warmup_sent.append(arm_sent)
            if armed is None:
                result["notes"].append("autocompaction usage-arm turn did not complete")
                return result
            settle_screen(session)
        before_count = snapshot_native_transcript(case_dir, config, home, "before-compact")

        compaction_sent = round(time.monotonic(), 6)
        auto_trigger_prompt = None
        if case["trigger"] == "manual":
            session.send("/compact")
        else:
            auto_trigger_prompt = (
                f"AUTO_TRIGGER::{case['name']} Return a short acknowledgement."
            )
            session.send(auto_trigger_prompt)

        def first_summary():
            rows = request_events(read_events(log), "summary")
            return rows[0] if rows else None

        first = wait_until(session, first_summary, 25)
        if first is None:
            result["notes"].append(
                "native compaction trigger never reached the summary detector; this case is a setup gap"
            )
            result["auto_setup_unavailable"] = case["trigger"] == "auto"
            return result

        marker = f"native-compaction-calibration-{case['name']}-summary-overloaded"
        watchdog = min(
            case["watchdog_seconds"], max(0.0, global_deadline - time.monotonic())
        )
        outcome_deadline = time.monotonic() + watchdog
        terminal_kind = None
        post_probe = None
        post_probe_sent_at = None
        while time.monotonic() < outcome_deadline:
            session.pump(0.1)
            events = read_events(log)
            summaries = request_events(events, "summary")
            completed_success = next(
                (
                    (request, response_for(events, request["request_number"]))
                    for request in summaries
                    if response_for(events, request["request_number"])
                    and response_for(events, request["request_number"]).get("http_status_sent") == 200
                    and response_for(events, request["request_number"]).get("outcome") == "completed"
                ),
                None,
            )
            if completed_success:
                terminal_kind = "summary_response_completed"
                settle_screen(session)
                post_probe_sent_at, post_probe = send_ordinary_and_wait(
                    session,
                    log,
                    f"Post-compaction probe for {case['name']}: return a short acknowledgement.",
                    timeout=25,
                )
                break
            if auto_trigger_prompt and summaries:
                fallback = completed_ordinary_for_prompt(events, auto_trigger_prompt)
                if fallback:
                    terminal_kind = "automatic_fallback_after_summary_error"
                    post_probe_sent_at = fallback[0]["request_started_monotonic_seconds"]
                    post_probe = fallback
                    break
            error_excerpt = screen_error_excerpt(session.text(), marker)
            if error_excerpt:
                terminal_kind = "model_visible_error"
                settle_screen(session)
                post_probe_sent_at, post_probe = send_ordinary_and_wait(
                    session,
                    log,
                    f"Post-error probe for {case['name']}: return a short acknowledgement.",
                    timeout=25,
                )
                break
            if session.returncode is not None:
                terminal_kind = "client_process_exit"
                break
        settle_screen(session, 0.5)
        after_count = snapshot_native_transcript(case_dir, config, home, "after-compact")
        events = read_events(log)
        summaries = request_events(events, "summary")
        ordinary = request_events(events, "ordinary")
        summary_rows = []
        for request in summaries:
            response = response_for(events, request["request_number"])
            summary_rows.append(
                {
                    "attempt": request["summary_attempt"],
                    "request_number": request["request_number"],
                    "request_started_monotonic_seconds": request[
                        "request_started_monotonic_seconds"
                    ],
                    "since_previous_attempt_seconds": None,
                    "planned_http_status": request["planned_http_status"],
                    "planned_delay_seconds": request["planned_delay_seconds"],
                    "recognition": request["recognition"],
                    "response": response,
                }
            )
        for previous, current in zip(summary_rows, summary_rows[1:]):
            current["since_previous_attempt_seconds"] = round(
                current["request_started_monotonic_seconds"]
                - previous["request_started_monotonic_seconds"],
                6,
            )
        ordinary_responses = [
            response_for(events, request["request_number"]) for request in ordinary
        ]
        ordinary_faulted = any(
            request["planned_http_status"] != 200 or request["planned_delay_seconds"] != 0
            for request in ordinary
        ) or any(
            response is None or response.get("http_status_sent") != 200
            for response in ordinary_responses
        )
        terminal_excerpt = screen_error_excerpt(session.text(), marker)
        history = None
        history_verdict = None
        native_history = None
        following_body = None
        body_path = None
        if post_probe is not None:
            post_request = post_probe[0]
            body_path = case_dir / "request-bodies" / f"request-{post_request['request_number']}.json"
            following_body = json.loads(body_path.read_text(encoding="utf-8"))
            history = history_facts(following_body, history_marker, warmup_markers)
            history_verdict = history_contract(
                history,
                warmup_markers,
                expect_replacement=terminal_kind == "summary_response_completed",
            )
        if after_count.get("snapshot"):
            native_history = native_transcript_facts(
                after_count["snapshot"], history_marker, warmup_markers
            )

        receipt_enabled = bool(case.get("receipt_marker_position"))
        response_facts = None
        first_receipt_artifact = None
        post_probe_receipt_facts = None
        receipt_transcript_facts = None
        receipt_contract = None
        if receipt_enabled:
            response_text = Path(response_capture["path"]).read_text(encoding="utf-8")
            response_facts = receipt_response_facts(response_text, summary_marker)
            first_receipt_artifact = receipt_request_artifact(
                case_dir,
                first_actual_ordinary_after_successful_summary(events),
                summary_marker,
            )
            if following_body is not None:
                post_probe_receipt_facts = first_native_user_message_facts(
                    following_body, summary_marker
                )
            if after_count.get("snapshot"):
                receipt_transcript_facts = native_compact_summary_facts(
                    after_count["snapshot"], summary_marker
                )
            if first_receipt_artifact is not None and receipt_transcript_facts is not None:
                receipt_contract = receipt_marker_contract(
                    response_facts,
                    first_receipt_artifact["native_user_message"],
                    receipt_transcript_facts,
                    summary_marker,
                    case["expected_marker_in_native_anchor"],
                )
                if not first_receipt_artifact["capture"]["matches_recorded_event"]:
                    receipt_contract["passed"] = False
                    receipt_contract["failures"].append(
                        "first native request capture did not match its recorded event"
                    )

        coded_refusal_enabled = bool(case.get("refusal_code"))
        retry_request_artifact = None
        refusal_response_artifact = None
        successful_summary_response_artifact = None
        coded_refusal_contract = None
        if coded_refusal_enabled:
            first_response_event = (
                response_for(events, summaries[0]["request_number"])
                if summaries
                else None
            )
            retry_event = summaries[1] if len(summaries) > 1 else None
            successful_response_event = next(
                (
                    response_for(events, request["request_number"])
                    for request in summaries
                    if response_for(events, request["request_number"])
                    and response_for(events, request["request_number"]).get(
                        "http_status_sent"
                    )
                    == 200
                ),
                None,
            )
            retry_request_artifact = recorded_request_artifact(
                case_dir,
                retry_event,
                "first native summary request after the completed coded HTTP 503",
            )
            refusal_response_artifact = recorded_response_artifact(first_response_event)
            successful_summary_response_artifact = recorded_response_artifact(
                successful_response_event
            )
            coded_refusal_contract = coded_refusal_retry_contract(
                case,
                summary_rows,
                retry_request_artifact,
                refusal_response_artifact,
                successful_summary_response_artifact,
                summary_marker,
            )

        accepted_and_replaced = (
            terminal_kind == "summary_response_completed"
            and history_verdict
            and history_verdict["passed"]
            and native_history
            and native_history["summary_marker_present"]
            and native_history["compact_boundary_count"] > 0
        )
        refusal_retained_history = (
            terminal_kind in (
                "model_visible_error",
                "automatic_fallback_after_summary_error",
            )
            and history_verdict
            and history_verdict["passed"]
            and native_history
            and native_history["warmup_markers_present"] == warmup_markers
            and not native_history["summary_marker_present"]
            and native_history["compact_boundary_count"] == 0
        )
        receipt_passed = not receipt_enabled or receipt_contract and receipt_contract["passed"]
        coded_refusal_passed = (
            not coded_refusal_enabled
            or coded_refusal_contract
            and coded_refusal_contract["passed"]
        )
        if accepted_and_replaced and receipt_passed and coded_refusal_passed:
            terminal_kind = "summary_accepted_and_replaced"
        elif accepted_and_replaced and coded_refusal_enabled and not coded_refusal_passed:
            terminal_kind = "coded_refusal_retry_contract_failed"
        elif accepted_and_replaced and receipt_enabled:
            terminal_kind = "receipt_marker_contract_failed"
        elif refusal_retained_history:
            terminal_kind = (
                "automatic_fallback_history_retained"
                if terminal_kind == "automatic_fallback_after_summary_error"
                else "model_visible_error_history_retained"
            )
        result.update(
            {
                "ended_at": utc_now(),
                "elapsed_seconds": round(time.monotonic() - started_mono, 3),
                "trigger": case["trigger"],
                "warmup_markers": warmup_markers,
                "warmup_sent_monotonic_seconds": warmup_sent,
                "compaction_trigger_sent_monotonic_seconds": compaction_sent,
                "summary_attempt_count": len(summary_rows),
                "summary_attempts": summary_rows,
                "actual_retry_count": max(0, len(summary_rows) - 1),
                "terminal_outcome": terminal_kind or "harness_watchdog",
                "model_visible_error": terminal_excerpt,
                "post_terminal_probe_sent_monotonic_seconds": post_probe_sent_at,
                "post_terminal_ordinary_completed": post_probe is not None,
                "ordinary_request_count": len(ordinary),
                "ordinary_http_statuses": [
                    response.get("http_status_sent") if response else None
                    for response in ordinary_responses
                ],
                "ordinary_faulted": ordinary_faulted,
                "native_transcript_before": before_count,
                "native_transcript_after": after_count,
                "following_request_number": post_probe[0]["request_number"] if post_probe else None,
                "following_request_history": history,
                "history_contract": history_verdict,
                "native_history": native_history,
                "summary_response_capture": response_capture,
                "receipt_marker": summary_marker if receipt_enabled else None,
                "receipt_marker_facts": (
                    receipt_marker_facts(summary_marker) if receipt_enabled else None
                ),
                "receipt_marker_position": case.get("receipt_marker_position"),
                "receipt_response": response_facts,
                "first_native_request_after_summary": first_receipt_artifact,
                "following_native_request": post_probe_receipt_facts,
                "native_compact_summary": receipt_transcript_facts,
                "receipt_marker_contract": receipt_contract,
                "coded_refusal_retry_contract": coded_refusal_contract,
                "refusal_response": refusal_response_artifact,
                "summary_retry_request": retry_request_artifact,
                "successful_summary_response": successful_summary_response_artifact,
                "following_request_capture": (
                    {
                        "path": str(body_path),
                        "bytes": body_path.stat().st_size,
                        "sha256": sha256_bytes(body_path.read_bytes()),
                    }
                    if body_path is not None
                    else None
                ),
                "native_transcript_capture": (
                    {
                        "path": after_count["snapshot"],
                        "bytes": Path(after_count["snapshot"]).stat().st_size,
                        "sha256": sha256_bytes(Path(after_count["snapshot"]).read_bytes()),
                    }
                    if after_count.get("snapshot")
                    else None
                ),
                "pty_eof": session.eof,
                "client_exit_code": session.returncode,
            }
        )
        if ordinary_faulted:
            result["measurement"] = "harness_error"
            result["notes"].append("summary-only fault escaped onto an ordinary turn")
        elif terminal_kind is None:
            result["measurement"] = "incomplete"
            result["notes"].append(
                "the bounded harness watchdog fired; this is not classified as a client timeout"
            )
        elif terminal_kind in (
            "summary_response_completed",
            "model_visible_error",
            "automatic_fallback_after_summary_error",
            "receipt_marker_contract_failed",
            "coded_refusal_retry_contract_failed",
        ):
            result["measurement"] = "harness_error"
            result["notes"].append(
                "provider/terminal completion occurred without the required following-body, native-history, and receipt-marker contract"
            )
        elif terminal_kind in (
            "summary_accepted_and_replaced",
            "model_visible_error_history_retained",
            "automatic_fallback_history_retained",
        ):
            result["measurement"] = "pass"
        else:
            result["measurement"] = "incomplete"
        write_json(case_dir / "result.json", result)
        return result
    except Exception as error:
        result["measurement"] = "harness_error"
        result["notes"].append(f"{type(error).__name__}: {error}")
        return result
    finally:
        if session is not None:
            session.finish()
            (case_dir / "screen.txt").write_text(session.text(), encoding="utf-8")
            result["client_exit_code_after_scoped_cleanup"] = session.returncode
        process_stop(provider)
        if provider_stdout is not None:
            provider_stdout.close()
        removed_fixtures = []
        for name in ("claude-config", "home", "runtime", "workspace", "latest"):
            fixture = case_dir / name
            if fixture.is_symlink():
                fixture.unlink()
                removed_fixtures.append(name)
            elif fixture.is_dir():
                shutil.rmtree(fixture)
                removed_fixtures.append(name)
        result["removed_disposable_fixtures"] = removed_fixtures
        result.setdefault("ended_at", utc_now())
        result.setdefault("elapsed_seconds", round(time.monotonic() - started_mono, 3))
        write_json(case_dir / "result.json", result)


def private_capture_index(output):
    """Hash exact case captures without embedding their private contents in reports."""
    root = Path(output)
    captures = []
    for path in sorted((root / "cases").rglob("*")):
        if not path.is_file():
            continue
        data = path.read_bytes()
        captures.append(
            {
                "path": str(path.relative_to(root)),
                "bytes": len(data),
                "sha256": sha256_bytes(data),
            }
        )
    return {
        "schema": 1,
        "root": str(root),
        "capture_count": len(captures),
        "captures": captures,
    }


def receipt_report_markdown(manifest):
    lines = [
        "# Native Claude Code D5 receipt-marker verification",
        "",
        f"Claude Code: `{manifest['executable']['version']}` (`{manifest['executable']['resolved']}`).",
        f"Container: `{manifest['container_recipe']['image_ref']}` at "
        f"`{manifest['container_recipe']['image_id']}`; network mode: "
        f"`{manifest['isolation']['network_mode']}`.",
        f"Magic Context correction input: `{manifest['contract_input']['magic_context_revision']}`; "
        f"contract SHA-256: `{manifest['contract_input']['contract_sha256']}`.",
        "",
        "| case | trigger | response placement | response bytes | first actual request | later post-probe request | first-request marker count | transcript marker count | native marker observation | summary tags in native anchors | result |",
        "|---|---|---|---:|---|---|---:|---:|---|---|---|",
    ]
    for case in manifest["cases"]:
        first_request = case.get("first_native_request_after_summary") or {}
        request = first_request.get("native_user_message") or {}
        transcript = case.get("native_compact_summary") or {}
        response = case.get("receipt_response") or {}
        tags = bool(request.get("inner_anchor_has_summary_tags")) or bool(
            transcript.get("inner_anchor_has_summary_tags")
        )
        lines.append(
            f"| {case['name']} | {case.get('trigger')} | {case.get('receipt_marker_position')} "
            f"| {response.get('utf8_bytes')} | {first_request.get('request_number')} "
            f"| {case.get('following_request_number')} | {request.get('direct_marker_count')} "
            f"| {transcript.get('direct_marker_count')} "
            f"| {(case.get('receipt_marker_contract') or {}).get('observation')} "
            f"| {str(tags).lower()} | {case.get('measurement')} |"
        )
    lines.extend(
        [
            "",
            "## Scope and limitations",
            "",
            "- The response-text capture, first actual ordinary request, and later explicit post-probe request are separate artifacts and oracles.",
            "- First-request selection uses the serialized fixture's recorded request order and successful summary outcome, excluding title calls; it does not rely on a completion-log timestamp.",
            "- Marker assertions inspect direct text on the first native user message and exclude text nested in tool results.",
            "- This probe observes native compaction extraction only. It does not implement a production recognizer or test future MID, archive, or live-traffic behavior.",
        ]
    )
    return "\n".join(lines) + "\n"


def coded_refusal_report_markdown(manifest):
    lines = [
        "# Native Claude Code coded-preservation-refusal verification",
        "",
        f"Claude Code: `{manifest['executable']['version']}` (`{manifest['executable']['resolved']}`).",
        f"Container: `{manifest['container_recipe']['image_ref']}` at "
        f"`{manifest['container_recipe']['image_id']}`; network mode: "
        f"`{manifest['isolation']['network_mode']}`.",
        "",
        "| case | trigger | 503 response | summary retry | 200 response | first native successor | retries | marker/history | result |",
        "|---|---|---|---|---|---|---:|---|---|",
    ]
    for case in manifest["cases"]:
        refusal = (case.get("refusal_response") or {}).get("capture") or {}
        retry = (case.get("summary_retry_request") or {}).get("capture") or {}
        success = (case.get("successful_summary_response") or {}).get("capture") or {}
        successor = (case.get("first_native_request_after_summary") or {}).get(
            "capture"
        ) or {}
        marker = (case.get("receipt_marker_contract") or {}).get("passed")
        history = (case.get("history_contract") or {}).get("passed")
        lines.append(
            f"| {case['name']} | {case.get('trigger')} "
            f"| {refusal.get('bytes')} / `{refusal.get('sha256')}` "
            f"| #{(case.get('summary_retry_request') or {}).get('request_number')} / `{retry.get('sha256')}` "
            f"| {success.get('bytes')} / `{success.get('sha256')}` "
            f"| #{(case.get('first_native_request_after_summary') or {}).get('request_number')} / `{successor.get('sha256')}` "
            f"| {case.get('actual_retry_count')} | {marker}/{history} "
            f"| {case.get('measurement')} |"
        )
    lines.extend(
        [
            "",
            "Response hashes cover provider-recorded HTTP entity bytes after successful socket writes. Request hashes cover the exact provider-received bodies and must match their request events.",
            "",
            "Raw provider logs, request bodies, generated receipt values, transcripts, and PTY output remain in the private evidence root. They are not publication fixtures.",
            "",
            "This is a test-only client compatibility experiment. It does not implement or deploy a D5 gateway refusal path.",
        ]
    )
    return "\n".join(lines) + "\n"


def report_markdown(manifest):
    if manifest.get("suite") == "receipt-marker":
        return receipt_report_markdown(manifest)
    if manifest.get("suite") == "coded-refusal":
        return coded_refusal_report_markdown(manifest)
    lines = [
        "# Native Claude Code compaction calibration",
        "",
        f"Claude Code: `{manifest['executable']['version']}` (`{manifest['executable']['resolved']}`)",
        f"Source at execution: `{manifest['source']['source_sha']}`; modified: "
        f"`{str(manifest['source']['source_modified']).lower()}`.",
        f"Isolation: `{manifest['isolation']['execution_isolation']}`; network mode: "
        f"`{manifest['isolation']['network_mode']}`.",
        "",
        "| case | trigger | result | summary statuses | elapsed / close (s) | retry gaps (s) | terminal | history contract |",
        "|---|---|---:|---|---|---|---|---|",
    ]
    for case in manifest["cases"]:
        statuses = []
        timings = []
        gaps = []
        for attempt in case.get("summary_attempts", []):
            response = attempt.get("response")
            if response is None:
                statuses.append("no response observed")
                timings.append("not observed")
            elif response.get("http_status_sent") is None:
                statuses.append(response.get("outcome", "no status"))
                timings.append(f"close@{response.get('elapsed_seconds')}s")
            else:
                statuses.append(str(response["http_status_sent"]))
                timings.append(str(response.get("elapsed_seconds")))
            if attempt.get("since_previous_attempt_seconds") is not None:
                gaps.append(str(attempt["since_previous_attempt_seconds"]))
        contract = case.get("history_contract") or {}
        lines.append(
            f"| {case['name']} | {case.get('trigger', 'manual')} | {case['measurement']} "
            f"| {', '.join(statuses) or 'none'} | {', '.join(timings) or 'none'} "
            f"| {', '.join(gaps) or 'none'} | {case.get('terminal_outcome', 'not run')} "
            f"| {contract.get('reason', 'not observed')} |"
        )
    lines.extend(
        [
            "",
            "Retry counts and gaps are provider-observed requests. A harness watchdog is not a client timeout, and a successful provider send is not called acceptance unless the following request and native transcript prove replacement.",
            "",
            "## Recommendation",
            "",
            "Keep 120s as the product's provisional preservation budget. A successful response after 125s is evidence that this client tolerated that wait, not evidence that 120s is a client timeout and not a reason by itself to raise the server budget.",
        ]
    )
    policy_cases = [
        case for case in manifest["cases"] if "first-120s-503-then-200" in case["name"]
    ]
    if policy_cases:
        lines.append(
            "The bounded 120s-then-503 arms below measure what happens when that server policy expires; use their observed sequence and history contract rather than extrapolating from immediate refusals."
        )
    lines.extend(
        [
            "",
            "## Evidence and limitations",
            "",
            "- Every case retains raw request bodies, provider monotonic events, PTY output, and native transcript snapshots locally. The tracked sanitized manifest/report should carry checksums and pointers rather than those raw files.",
            "- Per-case invocation data records the executable, argv, sanitized fake environment, strict empty MCP file, trigger, loopback endpoint, and forbidden-port check.",
            "- Manual `/compact` and native autocompaction are reported separately. Delays hold response headers, not body chunks.",
            "- The harness does not infer a timeout from EOF, cancellation, or its own watchdog, and does not claim OS/network isolation unless the invocation declares a container with network mode none.",
        ]
    )
    return "\n".join(lines) + "\n"


def run_probe(args):
    script = Path(__file__).resolve()
    repo = script.parent.parent
    output = Path(args.output).resolve()
    if output.exists():
        print(f"REFUSED: output already exists: {output}", file=sys.stderr)
        return 2
    output.mkdir(parents=True)
    executable = executable_facts(shutil.which(args.claude) or args.claude)
    selected = [
        case
        for case in CASES
        if (
            case["name"] == args.case
            or (args.case == "all" and (args.suite == "all" or case["suite"] == args.suite))
        )
    ]
    if not selected:
        print(f"REFUSED: unknown case {args.case}", file=sys.stderr)
        return 2
    receipt_selected = any(case["suite"] == "receipt-marker" for case in selected)
    coded_refusal_selected = any(case["suite"] == "coded-refusal" for case in selected)
    d5_selected = receipt_selected or coded_refusal_selected
    if d5_selected:
        requirements = (
            args.execution_isolation == "container",
            args.network_mode == "none",
            executable["version"] == "2.1.258 (Claude Code)",
            bool(args.container_image_ref),
            bool(args.container_image_id),
            bool(args.mc_revision),
            bool(args.contract_sha),
        )
        if not all(requirements):
            print(
                "REFUSED: D5 client-compatibility cases require exact Claude Code 2.1.258, "
                "declared container isolation, network none, image identity, and contract pins",
                file=sys.stderr,
            )
            return 2
    global_deadline = time.monotonic() + args.total_watchdog_seconds
    source = (
        {
            "source_sha": args.source_sha,
            "source_modified": args.source_modified == "true",
            "status_entries": ["caller-declared; repository metadata unavailable in container"],
        }
        if args.source_sha
        else git_facts(repo)
    )
    manifest = {
        "schema": 2,
        "purpose": (
            "Claude Code 2.1.258 native compaction coded D5 refusal retry"
            if coded_refusal_selected
            else (
                "Claude Code 2.1.258 native compaction D5 receipt-marker extraction"
                if receipt_selected
                else "current installed Claude Code native compaction refusal, delay, and history calibration"
            )
        ),
        "suite": args.suite,
        "created_at": utc_now(),
        "executable": executable,
        "source": source,
        "isolation": {
            "provider": "local dedicated fake Anthropic provider",
            "execution_isolation": args.execution_isolation,
            "network_mode": args.network_mode,
            "client_environment": "sanitized environment with one loopback base URL, fake API key, and no inherited proxy or credential variables",
            "forbidden_ports": sorted(FORBIDDEN_PORTS),
            "mcp": "strict empty per-case configuration",
            "workspace": "disposable per-case directories under this evidence root",
            "nonessential_traffic_disabled": True,
            "os_sandbox_claimed": args.execution_isolation == "container",
        },
        "total_harness_watchdog_seconds": args.total_watchdog_seconds,
        "contract_input": {
            "magic_context_revision": args.mc_revision,
            "contract_sha256": args.contract_sha,
        },
        "container_recipe": {
            "image_ref": args.container_image_ref,
            "image_id": args.container_image_id,
            "repository_mount": "read-only",
            "evidence_mount": "dedicated task output under writable evidence root",
            "network_flag": "--network none" if args.network_mode == "none" else None,
        },
        "cases": [],
    }
    stop = False
    for case in selected:
        if stop or time.monotonic() >= global_deadline:
            result = {
                "name": case["name"],
                "measurement": "incomplete",
                "terminal_outcome": "not_run_after_suite_stop",
                "notes": ["an earlier apparatus failure stopped the suite before this case"],
            }
        else:
            print(f"--- {case['name']}", flush=True)
            result = run_case(script, executable, output, case, global_deadline)
            print(
                f"    {result['measurement']}: {result.get('summary_attempt_count', 0)} summary attempt(s), "
                f"{result.get('terminal_outcome', 'no terminal outcome')}",
                flush=True,
            )
            stop = bool(result.get("stop_suite"))
        manifest["cases"].append(result)
        write_json(output / "manifest.json", manifest)
        (output / "REPORT.md").write_text(report_markdown(manifest), encoding="utf-8")
    manifest["completed_at"] = utc_now()
    write_json(output / "manifest.json", manifest)
    (output / "REPORT.md").write_text(report_markdown(manifest), encoding="utf-8")
    if d5_selected:
        write_json(output / "private-capture-hashes.json", private_capture_index(output))
    if any(case["measurement"] == "harness_error" for case in manifest["cases"]):
        return 1
    if any(case["measurement"] != "pass" for case in manifest["cases"]):
        return 3
    return 0


def serve(args):
    global PROVIDER
    log = Path(args.log)
    log.parent.mkdir(parents=True, exist_ok=True)
    log.write_text("", encoding="utf-8")
    PROVIDER = {
        "log": str(log),
        "summary_dump": args.summary_dump,
        "request_dump_dir": args.request_dump_dir,
        "response_dump_dir": args.response_dump_dir,
        "summary_refusals": args.summary_refusals,
        "summary_delay_seconds": args.summary_delay_seconds,
        "summary_plan": json.loads(args.summary_plan_json),
        "summary_marker": args.summary_marker,
        "summary_response_text": args.summary_response_text,
        "input_tokens": args.input_tokens,
        "auto_input_tokens": args.auto_input_tokens,
        "auto_usage_marker": args.auto_usage_marker,
        "error_message": args.error_message,
        "error_code": args.error_code,
        "request_count": 0,
        "summary_attempts": 0,
        "state_lock": threading.Lock(),
    }
    server = None
    for _ in range(20):
        candidate = ThreadingHTTPServer(("127.0.0.1", args.port), CalibrationProvider)
        if candidate.server_port not in FORBIDDEN_PORTS:
            server = candidate
            break
        candidate.server_close()
        if args.port:
            raise RuntimeError(f"port {args.port} is forbidden")
    if server is None:
        raise RuntimeError("could not allocate an allowed loopback port")
    ready = {
        "host": server.server_address[0],
        "port": server.server_port,
        "pid": os.getpid(),
        "ready_wall_time": utc_now(),
        "ready_monotonic_seconds": round(time.monotonic(), 6),
    }
    write_json(args.ready_file, ready)
    append_log({"event": "provider_ready", **ready})
    try:
        server.serve_forever()
    finally:
        server.server_close()
    return 0


def parser():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="drive native /compact cases and preserve evidence")
    run.add_argument("--output", required=True)
    run.add_argument("--claude", default="claude")
    run.add_argument("--case", default="all", choices=["all"] + [case["name"] for case in CASES])
    run.add_argument(
        "--suite",
        default="initial",
        choices=["initial", "followup", "receipt-marker", "coded-refusal", "all"],
    )
    run.add_argument("--total-watchdog-seconds", type=int, default=1200)
    run.add_argument("--source-sha")
    run.add_argument("--source-modified", choices=["true", "false"], default="true")
    run.add_argument("--container-image-ref")
    run.add_argument("--container-image-id")
    run.add_argument("--mc-revision")
    run.add_argument("--contract-sha")
    run.add_argument(
        "--execution-isolation", choices=["host-process", "container"], default="host-process"
    )
    run.add_argument("--network-mode", choices=["not-enforced", "none"], default="not-enforced")
    provider = sub.add_parser("serve", help=argparse.SUPPRESS)
    provider.add_argument("--port", type=int, default=0)
    provider.add_argument("--ready-file", required=True)
    provider.add_argument("--log", required=True)
    provider.add_argument("--summary-dump", required=True)
    provider.add_argument("--summary-refusals", type=int, required=True)
    provider.add_argument("--summary-delay-seconds", type=float, required=True)
    provider.add_argument("--summary-plan-json", required=True)
    provider.add_argument("--summary-marker", required=True)
    provider.add_argument("--summary-response-text", required=True)
    provider.add_argument("--request-dump-dir", required=True)
    provider.add_argument("--response-dump-dir", required=True)
    provider.add_argument("--error-code", default="")
    provider.add_argument("--input-tokens", type=int, required=True)
    provider.add_argument("--auto-input-tokens", type=int, required=True)
    provider.add_argument("--auto-usage-marker", required=True)
    provider.add_argument("--error-message", required=True)
    return ap


def main():
    args = parser().parse_args()
    if args.command == "serve":
        return serve(args)
    return run_probe(args)


if __name__ == "__main__":
    sys.exit(main())
