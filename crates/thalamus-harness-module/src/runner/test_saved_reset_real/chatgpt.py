"""Loopback stand-in for ChatGPT, over WebSocket and HTTP, for one account.

The account answers the first request of a turn with one tool call. It refuses the
request that carries the tool's result with its usage limit, and refuses every later one
too, until POST /reset. From then on that request gets the whole text answer.

POST /release-tool lets a turn whose prompt holds PRIORITY_PROBE_MID go on from its first
tool call. Its next request gets a second tool call, and the one after that the answer.
After POST /refuse-other, ChatGPT refuses the model gpt-5.6-other as one that the account
doesn't have.

The first argument names a JSON file with the refusal: `frame`, the text sent over a
WebSocket, and `headers`, which go with the same error over HTTP. GET / lists every model
request as it arrived, with its raw text.
"""
import base64
import hashlib
import json
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

WEBSOCKET_KEY = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
ANSWER = ["The build is green: ", "128 tests passed, ", "none failed."]

with open(sys.argv[1], encoding="utf-8") as file:
    refusal = json.load(file)
captures = []
connections = 0
limited = True
release_tool = threading.Event()
refuse_other = threading.Event()
second_call = threading.Event()
lock = threading.Lock()


def response(number, model):
    # The number is the request's place in `captures`, counted from 1.
    return {"id": f"resp_{number}", "object": "response", "created_at": int(time.time()),
            "model": model, "output": [], "status": "in_progress"}


def tool_call(number, model):
    base = response(number, model)
    # Both hosts write a call's arguments without spaces when they send it back.
    arguments = json.dumps({"command": "make test", "description": "Run the tests"},
                           separators=(",", ":"))
    item = {"type": "function_call", "id": f"fc_{number}", "call_id": f"call_{number}",
            "name": "bash", "arguments": "", "status": "in_progress"}
    done = {**item, "arguments": arguments, "status": "completed"}
    yield {"type": "response.created", "response": base}
    yield {"type": "response.output_item.added", "output_index": 0, "item": item}
    yield {"type": "response.function_call_arguments.delta", "item_id": item["id"],
           "output_index": 0, "delta": arguments}
    yield {"type": "response.function_call_arguments.done", "item_id": item["id"],
           "output_index": 0, "arguments": arguments}
    yield {"type": "response.output_item.done", "output_index": 0, "item": done}
    yield completed(base, [done])


def text(number, model, pieces):
    base = response(number, model)
    part = {"type": "output_text", "text": "".join(pieces), "annotations": []}
    item = {"type": "message", "id": f"msg_{number}", "role": "assistant", "content": [],
            "status": "in_progress"}
    at = {"item_id": item["id"], "output_index": 0, "content_index": 0}
    done = {**item, "content": [part], "status": "completed"}
    yield {"type": "response.created", "response": base}
    yield {"type": "response.output_item.added", "output_index": 0, "item": item}
    yield {"type": "response.content_part.added", "part": {**part, "text": ""}, **at}
    for piece in pieces:
        yield {"type": "response.output_text.delta", "delta": piece, **at}
    yield {"type": "response.output_text.done", "text": part["text"], **at}
    yield {"type": "response.content_part.done", "part": part, **at}
    yield {"type": "response.output_item.done", "output_index": 0, "item": done}
    yield completed(base, [done])


def completed(base, output):
    return {"type": "response.completed", "response": {
        **base, "status": "completed", "output": output,
        "usage": {"input_tokens": 10, "output_tokens": 5, "total_tokens": 15,
                  "input_tokens_details": {"cached_tokens": 0},
                  "output_tokens_details": {"reasoning_tokens": 0}}}}


class ChatGPT(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        pass

    def reply(self, value, status=200, headers=()):
        body = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for name, header in headers:
            self.send_header(name, header)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.headers.get("Upgrade", "").lower() == "websocket":
            return self.websocket()
        if self.path == "/quota":
            now = int(time.time())
            return self.reply({"plan_type": "pro", "rate_limit": {
                "primary_window": {"used_percent": 1, "limit_window_seconds": 18000,
                                   "reset_at": now + 14400},
                "secondary_window": {"used_percent": 1, "limit_window_seconds": 604800,
                                     "reset_at": now + 604800}}})
        with lock:
            self.reply({"captures": captures})

    def do_POST(self):
        global limited
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if urlsplit(self.path).path == "/release-tool":
            release_tool.set()
            return self.reply({})
        if urlsplit(self.path).path == "/refuse-other":
            refuse_other.set()
            return self.reply({})
        if urlsplit(self.path).path == "/reset":
            with lock:
                limited = False
            return self.reply({})
        events = self.answer("http", 0, raw.decode())
        if events is None:
            error = json.loads(refusal["frame"])["error"]
            return self.reply({"error": error}, 429, refusal["headers"].items())
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        for sequence, event in enumerate(events):
            data = json.dumps({**event, "sequence_number": sequence})
            self.wfile.write(f"event: {event['type']}\ndata: {data}\n\n".encode())
            self.wfile.flush()

    def answer(self, transport, connection, raw):
        """The events that answer a request, or None when the account is at its limit."""
        body = json.loads(raw)
        rows = body.get("input") or []
        has_result = any(row.get("type") == "function_call_output" for row in rows)
        with lock:
            number = len(captures) + 1
            # The hosts' own side requests, such as a title, offer no tools. Pi lists its
            # tools as an item of the input.
            tools = body.get("tools") or [row for row in rows if row.get("type") == "additional_tools"]
            if not tools and "previous_response_id" not in body:
                outcome = "side"
            elif refuse_other.is_set() and body.get("model") == "gpt-5.6-other":
                outcome = "no_such_model"
            elif "PRIORITY_PROBE_MID" in raw and not release_tool.is_set():
                outcome = "tool_call"
            elif release_tool.is_set() and not second_call.is_set():
                second_call.set()
                outcome = "tool_call"
            elif "PRIORITY_PROBE" in raw or release_tool.is_set():
                outcome = "answered"
            elif not has_result:
                outcome = "tool_call"
            else:
                outcome = "refused" if limited else "answered"
            model = body.get("model")
            if outcome == "refused":
                events = None
            elif outcome == "no_such_model":
                message = f"The '{model}' model is not supported when using Codex with a ChatGPT account."
                events = [{"type": "error", "status": 400,
                           "error": {"type": "invalid_request_error", "message": message}}]
            elif outcome == "tool_call":
                events = list(tool_call(number, model))
            else:
                events = list(text(number, model, ANSWER if outcome == "answered" else ["Build status"]))
            captures.append({"at_ms": int(time.time() * 1000), "transport": transport,
                             "connection": connection, "path": urlsplit(self.path).path,
                             "authorization": self.headers.get("Authorization"),
                             "account": self.headers.get("ChatGPT-Account-Id"),
                             "outcome": outcome, "text": raw,
                             "output": events[-1]["response"]["output"] if events and "response" in events[-1] else []})
        if outcome == "tool_call" and "PRIORITY_PROBE_MID" in raw:
            assert release_tool.wait(75), "no selection arrived before the tool call"
        return events

    def websocket(self):
        global connections
        accept = hashlib.sha1((self.headers["Sec-WebSocket-Key"] + WEBSOCKET_KEY).encode())
        self.send_response(101)
        self.send_header("Upgrade", "websocket")
        self.send_header("Connection", "Upgrade")
        self.send_header("Sec-WebSocket-Accept", base64.b64encode(accept.digest()).decode())
        self.end_headers()
        self.close_connection = True
        with lock:
            connections += 1
            connection = connections
        while (raw := self.message()) is not None:
            events = self.answer("websocket", connection, raw)
            if events is None:
                self.frame(1, refusal["frame"].encode())
                continue
            for sequence, event in enumerate(events):
                self.frame(1, json.dumps({**event, "sequence_number": sequence}).encode())

    def message(self):
        """The next text message, or None once the client closes."""
        whole = b""
        while True:
            head = self.rfile.read(2)
            if len(head) < 2:
                return None
            size = head[1] & 0x7F
            if size == 126:
                size = int.from_bytes(self.rfile.read(2), "big")
            elif size == 127:
                size = int.from_bytes(self.rfile.read(8), "big")
            mask = self.rfile.read(4)
            data = self.rfile.read(size)
            data = bytes(byte ^ mask[at % 4] for at, byte in enumerate(data))
            opcode = head[0] & 0x0F
            if opcode == 8:
                self.frame(8, data[:2])
                return None
            if opcode == 9:
                self.frame(10, data)
            elif opcode in (0, 1):
                whole += data
                if head[0] & 0x80:
                    return whole.decode()

    def frame(self, opcode, data):
        head = bytes([0x80 | opcode])
        if len(data) < 126:
            head += bytes([len(data)])
        elif len(data) < 1 << 16:
            head += bytes([126]) + len(data).to_bytes(2, "big")
        else:
            head += bytes([127]) + len(data).to_bytes(8, "big")
        self.wfile.write(head + data)
        self.wfile.flush()


with ThreadingHTTPServer(("127.0.0.1", 0), ChatGPT) as server:
    server.daemon_threads = True
    print(server.server_port, flush=True)
    server.serve_forever()
