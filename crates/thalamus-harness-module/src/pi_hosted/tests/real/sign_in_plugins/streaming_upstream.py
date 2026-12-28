"""Loopback provider for the catalog withdrawal tests.

It answers the Anthropic, ChatGPT and chat-completions APIs. A request whose newest user
text contains HOLD streams the start of a tool call and stops until POST /release, so a
test can change the catalog while the reply is still arriving. The tool doesn't exist:
the program answers the call itself and asks the model again, which is the request a
withdrawal has to stop. Every other request gets a short text reply.
"""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

TOOL = "catalog_trust_probe"
captures = []
lock = threading.Lock()
release = threading.Event()


def newest_user_text(body):
    rows = body.get("messages") or body.get("input") or []
    if not rows or rows[-1].get("role") != "user":
        return ""
    return json.dumps(rows[-1].get("content"))


class Upstream(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def reply(self, value):
        body = json.dumps(value).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/quota":
            now = int(time.time())
            self.reply({"plan_type": "pro", "rate_limit": {
                "primary_window": {"used_percent": 1, "limit_window_seconds": 18000,
                                   "reset_at": now + 14400},
                "secondary_window": {"used_percent": 1, "limit_window_seconds": 604800,
                                     "reset_at": now + 604800}}})
        else:
            with lock:
                self.reply({"captures": captures})

    def event(self, value, name=None):
        text = f"event: {name}\n" if name else ""
        self.wfile.write(f"{text}data: {json.dumps(value)}\n\n".encode())
        self.wfile.flush()

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}"
        path = urlsplit(self.path).path
        if path == "/release":
            release.set()
            return self.reply({})
        body = json.loads(raw)
        hold = "HOLD" in newest_user_text(body)
        with lock:
            captures.append({"path": path, "model": body.get("model"), "hold": hold,
                             "max_tokens": body.get("max_tokens"),
                             "effort": (body.get("output_config") or {}).get("effort"),
                             "paid": self.headers.get("x-api-key") == "synthetic-platform",
                             "authorization": self.headers.get("Authorization")})
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        if path.endswith("/v1/messages"):
            self.anthropic(body, hold)
        elif path.endswith("/responses"):
            self.chatgpt(body, hold)
        else:
            self.completions(body, hold)

    def wait(self, hold):
        if hold:
            release.wait(60)
            release.clear()

    def anthropic(self, body, hold):
        def send(kind, **rest):
            self.event({"type": kind, **rest}, kind)
        send("message_start", message={
            "id": f"msg_{len(captures)}", "type": "message", "role": "assistant", "content": [],
            "model": body.get("model"), "stop_reason": None, "stop_sequence": None,
            "usage": {"input_tokens": 10, "output_tokens": 1}})
        if hold:
            send("content_block_start", index=0, content_block={
                "type": "tool_use", "id": f"toolu_{len(captures)}", "name": TOOL, "input": {}})
            self.wait(hold)
            send("content_block_delta", index=0,
                 delta={"type": "input_json_delta", "partial_json": "{}"})
        else:
            send("content_block_start", index=0, content_block={"type": "text", "text": ""})
            send("content_block_delta", index=0, delta={"type": "text_delta", "text": "Done."})
        send("content_block_stop", index=0)
        send("message_delta", delta={"stop_reason": "tool_use" if hold else "end_turn",
                                     "stop_sequence": None}, usage={"output_tokens": 5})
        send("message_stop")

    def chatgpt(self, body, hold):
        number = len(captures)
        sequence = iter(range(100))

        def send(kind, **rest):
            self.event({"type": kind, "sequence_number": next(sequence), **rest}, kind)
        base = {"id": f"resp_{number}", "object": "response", "created_at": int(time.time()),
                "model": body.get("model"), "output": [], "status": "in_progress"}
        send("response.created", response=base)
        if hold:
            item = {"type": "function_call", "id": f"fc_{number}", "call_id": f"call_{number}",
                    "name": TOOL, "arguments": "", "status": "in_progress"}
            send("response.output_item.added", output_index=0, item=item)
            self.wait(hold)
            send("response.function_call_arguments.delta", item_id=item["id"], output_index=0,
                 delta="{}")
            send("response.function_call_arguments.done", item_id=item["id"], output_index=0,
                 arguments="{}")
            done = {**item, "arguments": "{}", "status": "completed"}
        else:
            part = {"type": "output_text", "text": "Done.", "annotations": []}
            item = {"type": "message", "id": f"msg_{number}", "role": "assistant", "content": [],
                    "status": "in_progress"}
            at = {"item_id": item["id"], "output_index": 0, "content_index": 0}
            send("response.output_item.added", output_index=0, item=item)
            send("response.content_part.added", part={**part, "text": ""}, **at)
            send("response.output_text.delta", delta="Done.", **at)
            send("response.output_text.done", text="Done.", **at)
            send("response.content_part.done", part=part, **at)
            done = {**item, "content": [part], "status": "completed"}
        send("response.output_item.done", output_index=0, item=done)
        send("response.completed", response={**base, "status": "completed", "output": [done], "usage": {
            "input_tokens": 10, "output_tokens": 5, "total_tokens": 15,
            "input_tokens_details": {"cached_tokens": 0},
            "output_tokens_details": {"reasoning_tokens": 0}}})

    def completions(self, body, hold):
        def send(delta, finish=None, **rest):
            self.event({"id": f"chat_{len(captures)}", "object": "chat.completion.chunk",
                        "created": int(time.time()), "model": body.get("model"),
                        "choices": [{"index": 0, "delta": delta, "finish_reason": finish}], **rest})
        if hold:
            send({"role": "assistant", "tool_calls": [{
                "index": 0, "id": f"call_{len(captures)}", "type": "function",
                "function": {"name": TOOL, "arguments": ""}}]})
            self.wait(hold)
            send({"tool_calls": [{"index": 0, "function": {"arguments": "{}"}}]})
        else:
            send({"role": "assistant", "content": "Done."})
        send({}, "tool_calls" if hold else "stop",
             usage={"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15})
        self.wfile.write(b"data: [DONE]\n\n")


with ThreadingHTTPServer(("127.0.0.1", 0), Upstream) as server:
    print(server.server_port, flush=True)
    server.serve_forever()
