"""A loopback stand-in for an OpenAI-compatible chat model.

OpenCode is configured with a provider whose base URL points here, so a turn runs
end to end without any real model. Every request body is kept in memory, in the
order received, so a test can show exactly which messages OpenCode sent: that is
how we see whether a summary marker cut the history the way we expect.
"""

import json
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


# OpenCode rejects a compaction answer that does not fill its summary template, so the
# stand-in answers its summary request with every section heading present.
SUMMARY = """## Objective
- SERVER_SUMMARY written by the stand-in for a server-run compaction

## Requirements
- (none)

## Decisions
- (none)

## Work State
### Completed
- (none)

### Active
- (none)

### Blocked
- (none)

## Next Move
1. (none)

## Relevant Files
- (none)

## Important Context
- (none)"""

ROW = re.compile(r"ROW (\d+)")


def text_of(content):
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return " ".join(part.get("text", "") for part in content if isinstance(part, dict))
    return ""


def summary_requested(body):
    messages = body.get("messages") if isinstance(body, dict) else None
    if not messages:
        return False
    return any("You MUST summarize the conversation above" in text_of(m.get("content"))
               for m in messages[-3:] if m.get("role") == "user")


def digest(body):
    """Per message: its role, the first synthetic row number it carries, and a short head.

    The generated rows put `ROW <n>` at the start of each user text and tool result,
    so this list shows exactly which copied rows a request held, and in which order.
    """
    out = []
    for message in (body.get("messages") or []) if isinstance(body, dict) else []:
        text = text_of(message.get("content"))
        match = ROW.search(text[:64])
        entry = {"role": message.get("role"), "row": int(match.group(1)) if match else None,
                 "head": text[:160], "chars": len(text),
                 "tool_calls": len(message.get("tool_calls") or [])}
        if text.startswith("<conversation-checkpoint>"):
            # The message OpenCode builds from a compaction marker: keep enough to show
            # which summary it carries and what else it serialized.
            entry["checkpoint_text"] = text[:3000]
            entry["checkpoint_rows"] = [int(n) for n in ROW.findall(text)]
        out.append(entry)
    return out


class StandIn:
    def __init__(self, reply="STANDIN_REPLY ok", delay=0.0):
        self.reply = reply
        self.delay = delay
        self.requests = []
        self.lock = threading.Lock()
        standin = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_GET(self):
                # Some clients list models first; answer with the one model we serve.
                body = json.dumps({"object": "list", "data": [
                    {"id": "standin-model", "object": "model", "owned_by": "probe"}]}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                try:
                    body = json.loads(raw)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    body = {"undecodable": raw[:2000].decode(errors="replace")}
                with standin.lock:
                    index = len(standin.requests)
                    record = {"index": index, "path": self.path, "received": time.time(),
                              "bytes": len(raw), "digest": digest(body)}
                    # Keep whole bodies only while small; a 30,000-message history is
                    # hundreds of MB, and the digest already says which rows it held.
                    if len(raw) <= 2_000_000:
                        record["body"] = body
                    standin.requests.append(record)
                text = standin.reply
                if summary_requested(body):
                    text = SUMMARY
                if standin.delay:
                    time.sleep(standin.delay)
                stream = isinstance(body, dict) and body.get("stream")
                if stream:
                    self.stream_reply(index, text)
                else:
                    self.plain_reply(index, text)

            def chunk(self, payload):
                data = b"data: " + json.dumps(payload).encode() + b"\n\n"
                self.wfile.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")
                self.wfile.flush()

            def stream_reply(self, index, reply):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                base = {"id": f"chatcmpl-standin-{index}", "object": "chat.completion.chunk",
                        "created": int(time.time()), "model": "standin-model"}
                text = reply if reply == SUMMARY else f"{reply} #{index}"
                self.chunk({**base, "choices": [{"index": 0, "delta": {
                    "role": "assistant", "content": ""}, "finish_reason": None}]})
                for piece in (text[: len(text) // 2], text[len(text) // 2:]):
                    self.chunk({**base, "choices": [{"index": 0, "delta": {
                        "content": piece}, "finish_reason": None}]})
                self.chunk({**base, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                            "usage": {"prompt_tokens": 10, "completion_tokens": 5,
                                      "total_tokens": 15}})
                done = b"data: [DONE]\n\n"
                self.wfile.write(f"{len(done):x}\r\n".encode() + done + b"\r\n0\r\n\r\n")
                self.wfile.flush()

            def plain_reply(self, index, reply):
                body = json.dumps({
                    "id": f"chatcmpl-standin-{index}", "object": "chat.completion",
                    "created": int(time.time()), "model": "standin-model",
                    "choices": [{"index": 0, "finish_reason": "stop", "message": {
                        "role": "assistant", "content": f"{reply} #{index}"}}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.httpd.daemon_threads = True
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    def start(self):
        self.thread.start()
        return self

    def stop(self):
        self.httpd.shutdown()
        self.httpd.server_close()

    def since(self, index):
        with self.lock:
            return list(self.requests[index:])

    def count(self):
        with self.lock:
            return len(self.requests)
