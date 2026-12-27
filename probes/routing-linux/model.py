#!/usr/bin/env python3
"""Loopback Claude Messages fixture for real_routing.rs; use synthetic keys only."""
import json
import sys
import time
from http.server import ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "claude-code-spike"))
import standin  # noqa: E402


class Server(ThreadingHTTPServer):
    state: standin.State


class Handler(standin.Handler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
        if self.path.split("?")[0].endswith("/count_tokens"):
            return self._send_json(200, {"input_tokens": 1000})
        if not self.path.split("?")[0].endswith("/v1/messages"):
            return self._send_json(404, {"error": "only the model endpoint is scripted"})
        sent = self.headers.get("authorization", "").removeprefix("Bearer ") or self.headers.get("x-api-key", "")
        key = next((name for name in ("initial", "approved", "replacement")
                    if sent == f"fixture-token-{name}"), "unexpected")
        messages = body.get("messages", [])
        last_user = next((m["content"] for m in reversed(messages) if m["role"] == "user"), [])
        tool_result = isinstance(last_user, list) and any(
            block.get("type") == "tool_result" for block in last_user if isinstance(block, dict)
        )
        text = json.dumps(messages)
        main = "routing-case-prompt" in text
        new_turn = "routing-next-turn" in text
        tool_steps = self.st.out / "tool-steps"
        results = None
        entry = {"key": key, "main": main, "next": new_turn, "tool_result": tool_result}
        if tool_steps.exists() and (main or new_turn):
            # Count results for this turn only: a second turn sees the first one's history.
            prompt = "routing-next-turn" if new_turn else "routing-case-prompt"
            results = 0
            for message in messages:
                content = message["content"]
                if message["role"] == "user" and prompt in json.dumps(content):
                    results = 0
                if isinstance(content, list):
                    results += sum(isinstance(block, dict) and block.get("type") == "tool_result"
                                   for block in content)
            entry["turn_tool_results"] = results
        seq = self.st.recorder.record(entry)
        if key == "unexpected":
            return self._send_json(401, {"error": "synthetic API key required"})
        if key == "approved" and (self.st.out / "hold-exchange-open").exists():
            # Keep the new placement active until the runner releases the old one.
            ready = self.st.out / "exchange-observed"
            deadline = time.monotonic() + 15
            while not ready.exists() and time.monotonic() < deadline:
                time.sleep(0.025)
            if not ready.exists():
                return self._send_json(500, {"error": "test did not observe the hold exchange"})
        if main and not new_turn and tool_result and key == "initial" and (self.st.out / "exhaust-initial").exists():
            payload = json.dumps({"type": "error", "error": {"type": "rate_limit_error", "message": "Fixture quota exhausted"}}).encode()
            self.send_response(429)
            self.send_header("request-id", f"req_routing_{seq}")
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(payload)))
            self.send_header("anthropic-ratelimit-unified-status", "rejected")
            self.send_header("anthropic-ratelimit-unified-representative-claim", "five_hour")
            self.send_header("anthropic-ratelimit-unified-reset", str(int(time.time()) + 600))
            self.end_headers()
            self.wfile.write(payload)
            return
        step = {"text": "The synthetic model finished."}
        if results is not None:
            if results < int(tool_steps.read_text()):
                turn = "next" if new_turn else "case"
                step = {"tools": [{"name": "read", "input": {"filePath": f"synthetic-{turn}-{results}.txt"}}]}
        elif main and not new_turn and not tool_result and (self.st.out / "use-tool").exists():
            step = {"tools": [{"name": "read", "input": {"filePath": "synthetic.txt"}}]}
        blocks = self.blocks_for(step, body, seq)
        stop = "tool_use" if "tools" in step else "end_turn"
        usage = {"input_tokens": 1000, "output_tokens": 50,
                 "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0}
        ident, model = f"msg_routing_{seq}", body.get("model", "claude-haiku-5-5")
        if body.get("stream"):
            self.stream(ident, model, blocks, stop, usage)
        else:
            self._send_json(200, {"id": ident, "type": "message", "role": "assistant", "model": model,
                                  "content": blocks, "stop_reason": stop, "stop_sequence": None, "usage": usage})


if __name__ == "__main__":
    with Server(("127.0.0.1", 0), Handler) as server:
        server.state = standin.State(Path(sys.argv[1]), None, None)
        print(server.server_port, flush=True)
        server.serve_forever()
