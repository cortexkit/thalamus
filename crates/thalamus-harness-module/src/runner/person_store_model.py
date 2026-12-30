"""The shared loopback model, with a Markdown checkpoint for compaction requests."""

import json
import sys
from http.server import ThreadingHTTPServer

sys.path.insert(0, sys.argv[1])
from probe import Mock


class PersonStoreModel(Mock):
    def anthropic(self, body):
        latest = next((message for message in reversed(body.get("messages", []))
                       if message.get("role") == "user"), {})
        request = json.dumps(latest.get("content"))
        if "into a structured summary" in request:
            # OpenCode rejects a summary that lacks headings from its prompt template.
            summary = "## Objective\n- Exercise the personal chat store.\n\n## Next Move\n1. Read the stored messages."
            block = {"type": "text", "text": ""}
            delta = {"type": "text_delta", "text": summary}
            stop = "end_turn"
        elif "PERSON_STORE_MISSING_TOOL" in request and '"tool_result"' not in request:
            block = {"type": "tool_use", "id": "call_person_store_missing", "name": "read", "input": {}}
            delta = {"type": "input_json_delta", "partial_json": '{"path":"no-such-person-store-file.txt"}'}
            stop = "tool_use"
        else:
            return super().anthropic(body)

        events = [
            {"type": "message_start", "message": {
                "id": "msg_checkpoint_probe", "type": "message", "role": "assistant",
                "model": body["model"], "content": [], "stop_reason": None,
                "stop_sequence": None, "usage": {"input_tokens": 1, "output_tokens": 0},
            }},
            {"type": "content_block_start", "index": 0, "content_block": block},
            {"type": "content_block_delta", "index": 0, "delta": delta},
            {"type": "content_block_stop", "index": 0},
            {"type": "message_delta", "delta": {"stop_reason": stop, "stop_sequence": None},
             "usage": {"output_tokens": 1}},
            {"type": "message_stop"},
        ]
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        for event in events:
            self.wfile.write(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode())


with ThreadingHTTPServer(("127.0.0.1", 0), PersonStoreModel) as server:
    print(server.server_port, flush=True)
    server.serve_forever()
