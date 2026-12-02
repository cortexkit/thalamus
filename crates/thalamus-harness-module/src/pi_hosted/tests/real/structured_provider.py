"""Loopback completions stand-in for Pi structured-output tests."""
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Provider(BaseHTTPRequestHandler):
    captures = []

    def log_message(self, *_):
        pass

    def do_GET(self):
        payload = json.dumps({"captures": self.captures}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.captures.append({"path": self.path, "body": body})
        messages = body["messages"]
        user = next(m for m in reversed(messages) if m["role"] == "user")
        prompt = json.dumps(user["content"])
        tool_results = messages[-1]["role"] == "tool"
        tools = []
        text = "ordinary reply"
        if "final valid" in prompt:
            text = '{"answer":"final"}'
        if "provider step pair" in prompt and not tool_results:
            tools = [(f"step_{i}", "bash", {"command": f"step {i}"}) for i in range(2)]
        if "ordered siblings" in prompt and not tool_results:
            tools = [
                ("first", "bash", {"command": "first"}),
                ("submit", "submit_result", {"answer": "accepted"}),
                ("third", "bash", {"command": "never run"}),
                ("ill_typed", "bash", {"command": None}),
            ]
        if "limited siblings" in prompt and not tool_results:
            tools = [
                ("first", "bash", {"command": "never run"}),
                ("submit", "submit_result", {"answer": "accepted"}),
                ("third", "bash", {"command": "never run"}),
            ]
        if "invalid submit" in prompt or "corrected submit" in prompt:
            if not tool_results:
                tools = [("invalid", "submit_result", {"answer": 42}),
                         ("after_invalid", "bash", {"command": "never run"})]
            elif "corrected submit" in prompt and not any(m.get("tool_call_id") == "corrected" for m in messages):
                tools = [("corrected", "submit_result", {"answer": "corrected"})]
        if "check missing confirmation" in prompt and not tool_results:
            tools = [("missing_confirmation", "submit_result", {"answer": "not an email"})]
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()

        def chunk(delta, finish=None):
            data = {"id": "pi-structured", "object": "chat.completion.chunk", "created": 1,
                    "model": "probe", "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
            self.wfile.write(("data: " + json.dumps(data) + "\n\n").encode())

        if tools:
            chunk({"role": "assistant", "tool_calls": [
                {"index": index, "id": call, "type": "function", "function": {"name": tool, "arguments": json.dumps(args)}}
                for index, (call, tool, args) in enumerate(tools)
            ]})
        else:
            chunk({"role": "assistant", "content": text[:9]})
            chunk({"content": text[9:]})
        chunk({}, "tool_calls" if tools else "stop")
        self.wfile.write(b"data: [DONE]\n\n")


with ThreadingHTTPServer(("127.0.0.1", 0), Provider) as server:
    print(server.server_port, flush=True)
    server.serve_forever()
