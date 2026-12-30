#!/usr/bin/env python3
"""A loopback stand-in for an OpenAI-compatible chat-completions provider, shaped for Pi.

Pi's `openai-completions` API streams `/v1/chat/completions` requests. This server records
every request body it receives, so a probe can count model calls and read exactly what Pi
sent, and answers from markers in the newest user text:

- `SLOW_TURN`: the plain-text answer comes after half a second, in two pieces 0.3 s apart.
- `STALL_TURN`: as `SLOW_TURN`, but the second piece comes only after 30 seconds, so a
  probe can stop the turn while its reply is still streaming.
- `HOLD_TURN`: as `SLOW_TURN`, but the second piece waits for a `POST /release` (at most
  30 seconds), so a probe can act while the turn is provably still running and then let it
  finish. A release that comes before the reply reaches its hold is kept for it.
- `TOOL_TURN`: while the newest message is that user text, the answer is a `bash` tool call
  (`printf PROBE_TOOL`); once a tool result follows it the answer is plain text `PROBE_DONE`.
- `SAYS:<words>`: the answer is the rest of that line.
- `SAY_LIVE_TURN`: call the plan's `say` tool, then answer `Done.` after its result.
- `STREAM_TOOL_INPUT`: a `bash` tool call in three chunks, held after the second until
  `POST /release`, then `PROBE_DONE` after the tool result.
- `STOP_HALF_WAY`: `Half of an answer`, and then nothing until the client goes away, for a
  stop in the middle of a reply; with `STOP_HALF_WAY_CALL` a call whose arguments are still
  arriving follows the words.
- `EDIT_TURN`: while the newest message is that user text, the answer is an `edit` tool
  call on `notes.txt`; once a tool result follows it the answer is plain text `PROBE_DONE`.
- `GATE_DENY`: as `TOOL_TURN`, but the command prints `PROBE_GATE`, which the probe
  extension blocks.
- `LONG_TOOL`: as `TOOL_TURN`, but the command sleeps for about 42 seconds first.
- `ENV_TOOL`: as `TOOL_TURN`, but the command prints the bridge token variable, if the
  tool's shell inherited it.
- `FD_TOOL`: as `TOOL_TURN`, but the command reports whether the descriptor named by
  `PROBE_TOKEN_FD` is open in the tool's shell (and prints what it holds if so), with the
  shell's own stderr descriptor as an always-open control.
- `NULL_ARG`: as `TOOL_TURN`, but the call's `command` is JSON `null`, which a tool whose
  schema requires a string must refuse rather than run.
- `OVERFLOW`: a 400 whose message reads like a context-length overflow.
- `FAIL`: a non-retryable 400.
- `LIMIT_429`: a 429, as a provider answers a request whose account reached its usage limit.
- `RETRY_ONCE_TURN`: a 529 on the first request, then the normal answer.
- otherwise `PROBE_DONE`.

`Mock.hold_next` makes the next request wait for `Mock.release` before answering, which lets a
probe act while a turn is provably in flight. Nothing here contacts a real model service.
Run directly to serve on an ephemeral port (printed on stdout); probe.py imports it instead.
"""
import json
import os
import re
import time
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


# A distinctive duration, so the probe can find exactly this tool's process and nothing else.
LONG_TOOL_COMMAND = "sleep 41.731; printf PROBE_LONG"
FORK_FINAL = "Answer now from what you have; no more tools."


def _text_of(message):
    content = message.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(part.get("text", "") for part in content if isinstance(part, dict))
    return ""


def _fork_probe(messages):
    """Fork-only scenarios, starting at the current question rather than earlier asks."""
    for i in range(len(messages) - 1, -1, -1):
        message = messages[i]
        text = _text_of(message)
        if message.get("role") != "user" or not text or text == FORK_FINAL:
            continue
        marker = re.search(r"\bFORK_PROBE_(PAIR|LOOP|TIMEOUT)\b", text)
        if not marker:
            return None
        suffix = messages[i + 1:]
        step = 1 + sum(m.get("role") == "assistant" for m in suffix)
        mode = marker.group(1)
        if mode == "LOOP" or step == 1:
            return step, f"checking-{step}", ["read", "edit"] if mode == "PAIR" else ["read"]
        if mode == "PAIR":
            results = [m for m in suffix if m.get("role") == "tool"]
            if [_text_of(m) for m in results] != ["FORK_READ_RESULT", "This tool isn't available on a quick question."]:
                return step, "missing results", []
        return step, "FORK_PROBE_ANSWER", []
    return None


class Mock(BaseHTTPRequestHandler):
    requests = []
    record_raw_body = os.environ.get("THALAMUS_PROBE_RAW_MODEL_REQUESTS") == "1"
    lock = threading.Lock()
    release = threading.Event()
    arrived = threading.Event()
    hold_next = False
    overloaded_once = False
    held_first_reply = False
    # Set by `POST /release`: a reply holding its remaining pieces goes on.
    turn_released = threading.Event()

    def log_message(self, format, *args):
        pass

    def do_GET(self):
        with Mock.lock:
            body = json.dumps({"requests": len(Mock.requests), "captures": Mock.requests}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        # Usage readers tell one answer from another by this id, as with a real provider.
        self.answer_id = f"chatcmpl-{uuid.uuid4().hex}"
        if self.path == "/release":
            Mock.turn_released.set()
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        raw_body = self.rfile.read(int(self.headers["Content-Length"]))
        body = json.loads(raw_body)
        capture = {"path": self.path, "body": body}
        if self.record_raw_body:
            capture["raw_body"] = raw_body.decode()
        with Mock.lock:
            Mock.requests.append(capture)
            hold = Mock.hold_next
            Mock.hold_next = False
        if hold:
            Mock.arrived.set()
            Mock.release.wait(timeout=20)
            Mock.release.clear()
        if self.path.split("?")[0].endswith("/messages"):
            return self._anthropic(body)
        messages = body.get("messages", [])
        users = [m for m in messages if m.get("role") == "user"]
        newest_user = _text_of(users[-1]) if users else ""
        has_tool_result = bool(messages) and messages[-1].get("role") == "tool"
        if "PI_PLAN_PAUSE" in newest_user and has_tool_result:
            with Mock.lock:
                # The tool result reaches the upstream once at the limit and once after it.
                first = sum("PI_PLAN_PAUSE" in json.dumps(r["body"]) and
                            r["body"].get("messages", [{}])[-1].get("role") == "tool"
                            for r in Mock.requests) == 1
            if first:
                return self._error(429, "PROBE_PI_PLAN_LIMIT", "usage_limit_reached",
                                   resets_at=int(time.time()) + 300)
        if "OTHER_MODEL_LIMIT" in newest_user and body.get("model") == "probe-alt":
            return self._error(429, "PROBE_OTHER_MODEL_LIMIT")
        if "HOLD_FIRST_REPLY" in newest_user:
            with Mock.lock:
                first = not Mock.held_first_reply
                Mock.held_first_reply = True
            if first:
                # The request is captured, but no model answer has reached Pi yet.
                Mock.turn_released.wait(timeout=30)
        if "RETRY_ONCE_TURN" in newest_user:
            with Mock.lock:
                first = not Mock.overloaded_once
                Mock.overloaded_once = True
            if first:
                return self._error(529, "stand-in overloaded")
        if "OVERFLOW" in newest_user and not has_tool_result:
            return self._error(400, "This model's maximum context length is 32768 tokens. However, your messages "
                                    "resulted in 99999 tokens. Please reduce the length of the messages.")
        if "FAIL" in newest_user and not has_tool_result:
            return self._error(400, "PROBE_FAILURE")
        if "LIMIT_429" in newest_user and not has_tool_result:
            return self._error(429, "PROBE_USAGE_LIMIT")
        if "STREAM_TOOL_INPUT" in newest_user and messages[-1].get("role") == "user":
            return self._stream_tool_input()
        if "STOP_HALF_WAY" in newest_user:
            return self._stop_half_way("STOP_HALF_WAY_CALL" in newest_user)
        delta: dict[str, object] = {"role": "assistant", "content": "PROBE_DONE"}
        finish = "stop"
        usage = {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13}
        if "WAKE_TURN" in newest_user:
            delta["content"] = 'Check again.\n<wake in="90s">check progress</wake>'
        says = re.search(r"SAYS:(.*)", newest_user)
        if says:
            delta["content"] = says.group(1)
        if "THINK_USAGE" in newest_user and not has_tool_result:
            # A reply that thinks before it answers, its thinking billed only inside the
            # output count, as Anthropic reports it: no separate reasoning figure.
            delta = {"role": "assistant", "reasoning_content": "Weigh the request before answering it.",
                     "content": "Thought it through."}
            usage = {"prompt_tokens": 11, "completion_tokens": 400, "total_tokens": 411}
        if "HEAD_FIXTURE" in newest_user:
            delta = {"role": "assistant", "reasoning_content": "Fixture reasoning.",
                     "content": "Fixture assistant text."}
            if not has_tool_result:
                delta["tool_calls"] = [{"index": 0, "id": "call_head_fixture", "type": "function",
                                        "function": {"name": "head_fixture_image", "arguments": "{}"}}]
                finish = "tool_calls"
        if "SAY_LIVE_TURN" in newest_user:
            if has_tool_result:
                delta["content"] = "Done."
            else:
                delta = {"role": "assistant", "content": None, "tool_calls": [{
                    "index": 0, "id": "call_say", "type": "function",
                    "function": {"name": "say", "arguments": '{"text":"The build passed.","reply_to":"handoff_1"}'}}]}
                finish = "tool_calls"
        if "READ_TOOL_SAMPLE" in newest_user or "TOOL_MEDIA_SAMPLE" in newest_user:
            answered = {m.get("tool_call_id") for m in messages if m.get("role") == "tool"}
            paths = (["fixture.png", "src/search.rs"] if "TOOL_MEDIA_SAMPLE" in newest_user
                     else ["src/search.rs", "missing.rs"])
            for i, path in enumerate(paths):
                read_id = f"call_read_{i}"
                if read_id not in answered:
                    delta = {"role": "assistant", "content": None, "tool_calls": [{
                        "index": 0, "id": read_id, "type": "function", "function": {
                            "name": "read", "arguments": json.dumps({
                                "path": path, "startLine": 167, "endLine": 169})}}]}
                    finish = "tool_calls"
                    break
            else:
                delta["content"] = "Done."
        if "TOOL_TURN" in newest_user and messages and messages[-1].get("role") == "user":
            command = "printf PROBE_TOOL"
            if "GATE_DENY" in newest_user:
                command = "printf PROBE_GATE"
            elif "LONG_TOOL" in newest_user:
                command = LONG_TOOL_COMMAND
            elif "ENV_TOOL" in newest_user:
                command = 'printf "TOKEN=%s" "$PROBE_BRIDGE_TOKEN"'
            elif "FD_TOOL" in newest_user:
                command = ('if [ -e /dev/fd/2 ]; then printf "CONTROL_FD_OPEN "; fi; '
                           'if [ -e "/dev/fd/$PROBE_TOKEN_FD" ]; then printf "TOKEN_FD_OPEN:"; '
                           'cat <&"$PROBE_TOKEN_FD"; else printf TOKEN_FD_CLOSED; fi')
            arguments = {"command": None if "NULL_ARG" in newest_user else command}
            if "ROUTED_TOOL_TURN" in newest_user:
                arguments["machine"] = "workstation"
            delta = {"role": "assistant", "content": None, "tool_calls": [{
                "index": 0, "id": "call_probe_%d" % len(Mock.requests), "type": "function",
                "function": {"name": "bash", "arguments": json.dumps(arguments)}}]}
            finish = "tool_calls"
        if ("NO_PROPERTIES_PROBE" in newest_user or "RESULT_STATUS_PROBE" in newest_user) and messages and messages[-1].get("role") == "user":
            delta = {"role": "assistant", "content": None, "tool_calls": [{
                "index": 0, "id": "call_no_properties", "type": "function",
                "function": {"name": "probe_no_properties", "arguments": "{}"}}]}
            finish = "tool_calls"
        if "DOTTED_TOOL_PROBE" in newest_user and messages and messages[-1].get("role") == "user":
            delta = {"role": "assistant", "content": None, "tool_calls": [{
                "index": 0, "id": "call_dotted", "type": "function",
                "function": {"name": "probe_search_code_HuyCFG", "arguments": "{}"}}]}
            finish = "tool_calls"
        if "EDIT_TURN" in newest_user and messages and messages[-1].get("role") == "user":
            arguments = {"path": "notes.txt", "oldText": "draft", "newText": "final"}
            delta = {"role": "assistant", "content": None, "tool_calls": [{
                "index": 0, "id": "call_edit_%d" % len(Mock.requests), "type": "function",
                "function": {"name": "edit", "arguments": json.dumps(arguments)}}]}
            finish = "tool_calls"
        if "ABORT_TOOL_BATCH" in newest_user and messages[-1].get("role") == "user":
            delta = {"role": "assistant", "content": None, "tool_calls": [
                {"index": i, "id": call_id, "type": "function",
                 "function": {"name": "bash", "arguments": json.dumps({"command": "echo NEVER_RUN"})}}
                for i, call_id in enumerate(("call_batch_first", "call_batch_second"))
            ]}
            finish = "tool_calls"
        fork = _fork_probe(messages)
        if fork:
            step, text, calls = fork
            delta = {"role": "assistant", "content": text}
            if calls:
                delta["tool_calls"] = [
                    {"index": i, "id": f"fork_call_{step}_{i}", "type": "function",
                     "function": {"name": name, "arguments": "{}"}}
                    for i, name in enumerate(calls)]
            finish = "tool_calls" if calls else "stop"
            usage = {"prompt_tokens": 20 + step, "completion_tokens": 4 + step, "total_tokens": 24 + 2 * step}
        # `SLOW_TURN` answers like a real model: after a pause, its text in two pieces
        # with a gap, so the host's lifecycle and live text spread over the turn.
        held = "HOLD_TURN" in newest_user
        slow = ("SLOW_TURN" in newest_user or "STALL_TURN" in newest_user or held) and isinstance(delta.get("content"), str)
        if slow:
            time.sleep(0.5)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if held and not slow:
            # A tool reply can be held too, so another message can arrive after
            # this request was made without changing the tool the model picked.
            Mock.turn_released.wait(30.0)
            Mock.turn_released.clear()
        if slow:
            text = delta["content"]
            first = {"id": self.answer_id, "object": "chat.completion.chunk", "created": 1, "model": "probe",
                     "choices": [{"index": 0, "delta": {**delta, "content": text[:6]}, "finish_reason": None}]}
            try:
                self.wfile.write(("data: " + json.dumps(first) + "\n\n").encode())
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                return
            gap = 30.0 if "STALL_TURN" in newest_user or held else 0.3
            # A stalled reply keeps the connection visibly alive and stops as soon as the
            # client goes away, as a real provider's stream does.
            waited = 0.0
            while waited < gap:
                if held and Mock.turn_released.is_set():
                    Mock.turn_released.clear()
                    break
                step = min(0.2, gap - waited)
                time.sleep(step)
                waited += step
                if gap > 1.0:
                    try:
                        self.wfile.write(b": waiting\n\n")
                        self.wfile.flush()
                    except (BrokenPipeError, ConnectionResetError):
                        return
            delta = {"content": text[6:]}
        chunk = {"id": self.answer_id, "object": "chat.completion.chunk", "created": 1, "model": "probe",
                 "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
        end = {"id": self.answer_id, "object": "chat.completion.chunk", "created": 1, "model": "probe",
               "choices": [{"index": 0, "delta": {}, "finish_reason": finish}],
               "usage": usage}
        payload = "data: " + json.dumps(chunk) + "\n\ndata: " + json.dumps(end) + "\n\ndata: [DONE]\n\n"
        try:
            self.wfile.write(payload.encode())
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _stop_half_way(self, with_call):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        deltas = [{"role": "assistant", "content": "Half of "}, {"content": "an answer"}]
        if with_call:
            deltas.append({"tool_calls": [{"index": 0, "id": "call_half", "type": "function",
                                           "function": {"name": "bash", "arguments": '{"command":"tr'}}]})
        try:
            for delta in deltas:
                piece = {"id": self.answer_id, "object": "chat.completion.chunk", "created": 1, "model": "probe",
                         "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
                self.wfile.write(("data: " + json.dumps(piece) + "\n\n").encode())
                self.wfile.flush()
                time.sleep(0.1)
            for _ in range(150):
                time.sleep(0.2)
                self.wfile.write(b": waiting\n\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            return

    def _stream_tool_input(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()

        def chunk(delta, finish=None):
            return {"id": self.answer_id, "object": "chat.completion.chunk", "created": 1,
                    "model": "probe", "choices": [{"index": 0, "delta": delta,
                                                    "finish_reason": finish}]}

        try:
            for index, text in enumerate(('{"command":"printf ', 'SAMPLE_', 'TOOL"}')):
                if index == 2:
                    # Let the test take a snapshot of two accumulated chunks before finishing.
                    if not Mock.turn_released.wait(timeout=30):
                        return
                    Mock.turn_released.clear()
                call = {"index": 0, "function": {"arguments": text}}
                if index == 0:
                    call.update({"id": "call_stream_input", "type": "function"})
                    call["function"]["name"] = "bash"
                delta = {"tool_calls": [call]}
                if index == 0:
                    delta["role"] = "assistant"
                self.wfile.write(("data: " + json.dumps(chunk(delta)) + "\n\n").encode())
                self.wfile.flush()
            self.wfile.write(("data: " + json.dumps(chunk({}, "tool_calls")) +
                              "\n\ndata: [DONE]\n\n").encode())
        except (BrokenPipeError, ConnectionResetError):
            return

    def _anthropic(self, body):
        """Answer an Anthropic Messages request as a stream: `PROBE_DONE`, or, when the
        newest user turn holds `THINK_SIGNED:<marker>`, signed reasoning whose text and
        signature carry the marker, then text carrying it."""
        users = [m for m in body.get("messages", []) if m.get("role") == "user"]
        newest_user = _text_of(users[-1]) if users else ""
        signed = re.search(r"THINK_SIGNED:([A-Za-z0-9_]+)", newest_user)
        cut_calls = re.search(r"OUTPUT_LIMIT_CALLS:([13])", json.dumps(body.get("messages", [])))
        repetition_step = None
        if any("REPETITION_GUIDANCE_PROBE" in _text_of(m) for m in users):
            repetition_step = sum(b.get("type") == "tool_result" and str(b.get("tool_use_id", "")).startswith("toolu_repetition_")
                                  for m in users if isinstance(m.get("content"), list) for b in m["content"])
        blocks = []
        fork = _fork_probe(body.get("messages", []))
        stop, input_tokens, output_tokens = "end_turn", 11, 2
        if cut_calls:
            step = sum(b.get("type") == "tool_result" and str(b.get("tool_use_id", "")).startswith("toolu_cut_")
                       for m in users if isinstance(m.get("content"), list) for b in m["content"])
            if step < int(cut_calls.group(1)):
                blocks.append(({"type": "tool_use", "id": f"toolu_cut_{step}", "name": "bash", "input": {}},
                               [{"type": "input_json_delta", "partial_json": '{"command":"true"'}]))
                stop, output_tokens = "max_tokens", 19
            else:
                blocks.append(({"type": "text", "text": ""}, [{"type": "text_delta", "text": "PROBE_DONE"}]))
        elif repetition_step is not None and repetition_step < 3:
            blocks.append(({"type": "tool_use", "id": f"toolu_repetition_{repetition_step + 1}", "name": "bash", "input": {}},
                           [{"type": "input_json_delta", "partial_json": '{"command":"true"}'}]))
            stop = "tool_use"
        elif fork:
            step, text, calls = fork
            blocks.append(({"type": "thinking", "thinking": ""},
                           [{"type": "thinking_delta", "thinking": f"considering-{step}"},
                            {"type": "signature_delta", "signature": f"signature-{step}"}]))
            blocks.append(({"type": "text", "text": ""}, [{"type": "text_delta", "text": text}]))
            for i, name in enumerate(calls):
                blocks.append(({"type": "tool_use", "id": f"fork_call_{step}_{i}", "name": name, "input": {}},
                               [{"type": "input_json_delta", "partial_json": "{}"}]))
            stop = "tool_use" if calls else "end_turn"
            input_tokens, output_tokens = 20 + step, 4 + step
        elif ("NO_PROPERTIES_PROBE" in newest_user or "RESULT_STATUS_PROBE" in newest_user) and not any(
            b.get("type") == "tool_result" for b in users[-1].get("content", []) if isinstance(b, dict)
        ):
            blocks.append(({"type": "tool_use", "id": f"toolu_probe_{len(Mock.requests)}",
                            "name": "probe_no_properties", "input": {}},
                           [{"type": "input_json_delta", "partial_json": "{}"}]))
            stop = "tool_use"
        elif "LIMIT_TOOL_TURN" in newest_user and not any(
            isinstance(m.get("content"), list) and any(b.get("type") == "tool_result" for b in m["content"])
            for m in users[-1:]
        ):
            for i in (1, 2):
                blocks.append(({"type": "tool_use", "id": f"toolu_limit_{i}", "name": "bash", "input": {}},
                               [{"type": "input_json_delta", "partial_json": '{"command":"limit probe"}'}]))
            stop = "tool_use"
        elif "LIMIT_CUT_TURN" in newest_user:
            blocks.append(({"type": "text", "text": ""}, [{"type": "text_delta", "text": "CUT_AT_LIMIT"}]))
            stop, output_tokens = "max_tokens", body["max_tokens"]
        elif signed:
            marker = signed.group(1)
            blocks.append(({"type": "thinking", "thinking": ""},
                           [{"type": "thinking_delta", "thinking": "Thought " + marker},
                            {"type": "signature_delta", "signature": "SIG_" + marker}]))
            blocks.append(({"type": "text", "text": ""}, [{"type": "text_delta", "text": "Said " + marker}]))
        else:
            blocks.append(({"type": "text", "text": ""}, [{"type": "text_delta", "text": "PROBE_DONE"}]))
        events = [("message_start", {"type": "message_start", "message": {
            "id": "msg_probe", "type": "message", "role": "assistant", "model": body.get("model", "probe"),
            "content": [], "stop_reason": None, "stop_sequence": None,
            "usage": {"input_tokens": input_tokens, "output_tokens": 0}}})]
        for index, (block, deltas) in enumerate(blocks):
            events.append(("content_block_start", {"type": "content_block_start", "index": index, "content_block": block}))
            for delta in deltas:
                events.append(("content_block_delta", {"type": "content_block_delta", "index": index, "delta": delta}))
            events.append(("content_block_stop", {"type": "content_block_stop", "index": index}))
        events.append(("message_delta", {"type": "message_delta", "delta": {"stop_reason": stop, "stop_sequence": None},
                                         "usage": {"output_tokens": output_tokens}}))
        events.append(("message_stop", {"type": "message_stop"}))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if "HOLD_ANTHROPIC_REPLY" in newest_user:
            # Deliver message_start's provisional output and the first block, but no final counters.
            events[0][1]["message"]["usage"]["output_tokens"] = 1
            try:
                for name, data in events[:-2]:
                    self.wfile.write(("event: %s\ndata: %s\n\n" % (name, json.dumps(data))).encode())
                self.wfile.flush()
                Mock.turn_released.wait(timeout=30)
                Mock.turn_released.clear()
            except (BrokenPipeError, ConnectionResetError):
                pass
            return
        payload = "".join("event: %s\ndata: %s\n\n" % (name, json.dumps(data)) for name, data in events)
        try:
            self.wfile.write(payload.encode())
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _error(self, status, message, kind="invalid_request_error", **other):
        raw = json.dumps({"error": {"message": message, "type": kind, **other}}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        try:
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError):
            pass


def serve():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


if __name__ == "__main__":
    server = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
    print(server.server_port, flush=True)
    try:
        server.serve_forever()
    finally:
        server.server_close()
