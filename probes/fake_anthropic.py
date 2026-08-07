#!/usr/bin/env python3
"""A fake Anthropic Messages endpoint, enough for a real Claude Code to talk to.

Answers /v1/messages with a streaming SSE reply in the provider's own event shape, and
records every request it receives. Point the harness at it with ANTHROPIC_BASE_URL and
any non-empty ANTHROPIC_API_KEY; no real credential is involved, so a test can run
offline and without spending anything.

WHY THE REPORTED USAGE MATTERS MORE THAN THE REPLY TEXT: the harness counts its own
context against the token usage the provider reports, so a fake upstream can walk a
conversation up to its limit in a handful of short turns rather than by feeding it
megabytes of real text. Measured against a 200k window: the harness begins warning near
94% and refuses to send at 100%, and it refuses rather than compacting when a single
turn's jump carries it across both at once. A step that lands several turns inside the
warning band is what leaves room for a compaction to happen.

WHAT THIS CANNOT DRIVE: automatic compaction never fires in the headless (-p) mode,
which goes straight from sending to refusing. Only the interactive harness compacts on
its own, so an automated test either drives a terminal or issues the compact command
explicitly.
"""
import json, os, re, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# Grows by this much per turn, so the harness's own accounting crosses its limit on a
# predictable turn rather than whenever real text happens to add up.
USAGE_STEP = int(os.environ.get("FAKE_USAGE_STEP", "0"))
CEILING = int(os.environ.get("FAKE_USAGE_CEILING", "150000"))
LOG = os.environ.get("FAKE_LOG", "/tmp/fake-anthropic/requests.jsonl")
# Carries the message count it was built from, so a test can distinguish a summary of
# one span from a summary of another and a stale one cannot pass as fresh.
SUMMARY_TEXT = os.environ.get(
    "FAKE_SUMMARY", "Fake summary of {n} messages. Deterministic test content."
)

# Counted per conversation rather than per process: the harness compares its total
# against a window, so a counter shared across sessions would report a new session as
# already full and it would refuse to send rather than compacting.
state = {"turns": 0, "per_session": {}}


def sse(kind, payload):
    return f"event: {kind}\ndata: {json.dumps(payload)}\n\n".encode()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header("content-type", "application/json")
        body = b'{"ok":true}'
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        n = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(n)
        try:
            req = json.loads(raw)
        except ValueError:
            req = {}

        # The summariser reaches its model through a different wire family than the
        # harness does, so one fake serves both only by answering both shapes: the
        # harness streams events from /v1/messages, the summariser posts and reads one
        # JSON body from /chat/completions.
        if self.path.rstrip("/").endswith("/chat/completions"):
            return self._chat_completion(req)

        msgs = req.get("messages") or []
        state["turns"] += 1
        turn = state["turns"]

        # Record what arrived, so a test can assert on the bytes the gateway forwarded
        # rather than only on what the harness displayed.
        with open(LOG, "a") as fh:
            fh.write(json.dumps({
                "turn": turn,
                "at_ms": int(time.time() * 1000),
                "session": self.headers.get("x-claude-code-session-id"),
                "agent": self.headers.get("x-claude-code-agent-id"),
                "messages": len(msgs),
                "session_turn": state["per_session"].get(
                    self.headers.get("x-claude-code-session-id") or "none", 0) + 1,
                "system_blocks": len(req.get("system") or []),
                "tools": len(req.get("tools") or []),
                "is_compaction": _looks_like_compaction(msgs),
                "bytes": len(raw),
            }) + "\n")

        sid = self.headers.get("x-claude-code-session-id") or "none"
        seen = state["per_session"].get(sid, 0) + 1
        state["per_session"][sid] = seen

        text = _reply_for(msgs)
        # Held below the provider's own ceiling: past that the harness stops sending
        # entirely, which looks like a stall rather than the compaction being tested.
        used = min(1000 + USAGE_STEP * seen, CEILING)

        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("cache-control", "no-cache")
        # Chunked, because the real endpoint streams and a reader cannot know where an
        # unchunked HTTP/1.1 body without a length ends. Without this the client waits
        # for a close that never comes, which presents as the fake server hanging.
        self.send_header("transfer-encoding", "chunked")
        self.end_headers()

        w = _Chunked(self.wfile)
        w.write(sse("message_start", {"type": "message_start", "message": {
            "id": f"msg_fake{turn:05d}", "type": "message", "role": "assistant",
            "model": req.get("model", "fake"), "content": [], "stop_reason": None,
            "usage": {"input_tokens": used, "output_tokens": 1,
                      "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}}}))
        w.write(sse("content_block_start", {"type": "content_block_start", "index": 0,
                                            "content_block": {"type": "text", "text": ""}}))
        w.write(sse("ping", {"type": "ping"}))
        w.write(sse("content_block_delta", {"type": "content_block_delta", "index": 0,
                                            "delta": {"type": "text_delta", "text": text}}))
        w.write(sse("content_block_stop", {"type": "content_block_stop", "index": 0}))
        w.write(sse("message_delta", {"type": "message_delta",
                                      "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                                      "usage": {"output_tokens": 1}}))
        w.write(sse("message_stop", {"type": "message_stop"}))
        w.close()


class _Chunked:
    """Writes HTTP chunked-encoding frames, so each event leaves as its own chunk."""

    def __init__(self, raw):
        self.raw = raw

    def write(self, data):
        self.raw.write(f"{len(data):X}\r\n".encode() + data + b"\r\n")
        self.raw.flush()

    def close(self):
        self.raw.write(b"0\r\n\r\n")
        self.raw.flush()


def _chat_completion(self, req):
    """Answer the summariser in the OpenAI-Chat shape, non-streaming.

    The text is derived from the request rather than fixed, so a test can tell which
    span a summary was built from and a stale summary cannot pass as a fresh one.
    """
    msgs = req.get("messages") or []
    marker = f"{len(msgs)}"
    body = json.dumps({
        "id": "chatcmpl-fake",
        "object": "chat.completion",
        "model": req.get("model", "fake"),
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": SUMMARY_TEXT.replace("{n}", marker),
            },
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120},
    }).encode()

    with open(LOG, "a") as fh:
        fh.write(json.dumps({
            "at_ms": int(time.time() * 1000),
            "kind": "chat_completion",
            "messages": len(msgs),
            "bytes": len(body),
        }) + "\n")

    self.send_response(200)
    self.send_header("content-type", "application/json")
    self.send_header("content-length", str(len(body)))
    self.end_headers()
    self.wfile.write(body)


Handler._chat_completion = _chat_completion


def _blocks(m):
    c = m.get("content")
    if isinstance(c, str):
        return [c]
    return [b.get("text", "") for b in (c or []) if isinstance(b, dict)]


def _looks_like_compaction(msgs):
    # Each block separately: the harness appends the instruction as a LATER block on an
    # existing message, so a scan that joins them and checks the start misses every one.
    for m in reversed(msgs):
        if m.get("role") == "system":
            continue
        if m.get("role") != "user":
            return False
        return any(b.startswith("CRITICAL: Respond with TEXT ONLY") for b in _blocks(m))
    return False


def _reply_for(msgs):
    if _looks_like_compaction(msgs):
        return ("<summary>\nThe conversation so far covered the fake drive: files were read "
                "and summarised, and notes were taken.\n</summary>")
    return "ack"


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8899
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    open(LOG, "w").close()
    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()
