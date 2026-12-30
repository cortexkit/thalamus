#!/usr/bin/env python3
"""Probe a private OpenCode server without reading the operator's sessions.

All host writes and model traffic stay under a temporary HOME and loopback.
The finally block stops both servers and removes their scratch directory.
"""
import argparse
import base64
import json
import re
import os
from pathlib import Path
import secrets
import shutil
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from urllib.parse import urlsplit
from typing import Any, Tuple
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))


def free_port():
    from process_guard import ensure_private_port

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    ensure_private_port(port)
    return port


DEFAULT_PASSWORD = None


def request(base, method, path, body=None, password=None, timeout=20) -> Tuple[int, Any]:
    if urlsplit(base).port == 9999:
        raise ValueError("refusing to contact operator port 9999")
    if password is None:
        password = DEFAULT_PASSWORD
    headers = {"Content-Type": "application/json"}
    if password:
        token = base64.b64encode(("opencode:" + password).encode()).decode()
        headers["Authorization"] = "Basic " + token
    req = urllib.request.Request(base + path, data=None if body is None else json.dumps(body).encode(),
                                 headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read().decode()
            try:
                value = json.loads(raw)
            except json.JSONDecodeError:
                value = raw
            return response.status, value
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def listener_9999():
    result = subprocess.run(["lsof", "-nP", "-iTCP:9999", "-sTCP:LISTEN"], capture_output=True, text=True)
    return result.stdout.strip()


class Mock(BaseHTTPRequestHandler):
    requests = []
    release = threading.Event()
    arrived = threading.Event()
    hold_next = False
    hold_timeout = 15
    fail_next = False
    overloaded_once = False
    incomplete_streams = set()
    incomplete_streams_lock = threading.Lock()
    reset_tool_stream = threading.Event()

    def log_message(self, format, *args):
        pass

    def openai_responses(self, body):
        response_id = "resp_probe"
        item = {"type": "message", "id": "msg_probe", "role": "assistant", "status": "completed",
                "content": [{"type": "output_text", "text": "PROBE_DONE", "annotations": []}]}
        input_items = body.get("input", [])
        if (isinstance(input_items, list)
                and any(entry.get("role") == "user" and "RESPONSES_REPLAY_TOOL" in str(entry.get("content"))
                        for entry in input_items)
                and not any(entry.get("type") == "function_call_output" for entry in input_items)):
            item = {"type": "function_call", "id": "fc_replay", "call_id": "call_replay", "name": "bash",
                    "arguments": '{"command":"printf PROBE_TOOL","description":"Print a probe marker"}'}
        timed = ("reasoning_deadline", "current_time_reminder", "clock_call", "clock_call_output")
        kept = [entry for entry in input_items if isinstance(entry, dict) and entry.get("type") in timed]
        persistent = ((body.get("reasoning") or {}).get("experimental") or {}).get("persistent")
        if persistent is not None or kept:
            self.persistent_response(body, persistent, kept, item)
            return
        events = [
            {"type": "response.created", "response": {"id": response_id}},
            {"type": "response.output_item.added", "output_index": 0,
             "item": {**item, "content": []} if item["type"] == "message" else item},
        ]
        if item["type"] == "message":
            events.append({"type": "response.output_text.delta", "item_id": item["id"], "output_index": 0,
                           "content_index": 0, "delta": "PROBE_DONE"})
        events += [
            {"type": "response.output_item.done", "output_index": 0, "item": item},
            {"type": "response.completed", "response": {"id": response_id, "status": "completed",
             "output": [item], "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}},
        ]
        payload = "".join(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.wfile.write(payload)

    def persistent_response(self, body, persistent, kept, item):
        """Answer as OpenAI's persistent reasoning does: refuse a request it would refuse, start
        with the timing items, and cut the reply at the deadline when the prompt says so."""
        clock = {"type": "clock"} in (body.get("tools") or [])
        effort = (body.get("reasoning") or {}).get("effort")
        # Each clock call needs its output beside it, under the same id.
        calls = [entry.get("call_id") for entry in kept if entry["type"] == "clock_call"]
        outputs = [entry.get("call_id") for entry in kept if entry["type"] == "clock_call_output"]
        whole = all(entry.get("id") for entry in kept) and calls == outputs
        if persistent != {"deadline": "24h"} or not clock or effort is not None or not whole:
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"error":{"message":"invalid persistent request","type":"invalid_request_error"}}')
            return
        turn = len(kept)
        newest = [entry for entry in body["input"] if entry.get("role") == "user"][-1]
        cut = "DEADLINE_CUT" in json.dumps(newest)
        items = [
            {"type": "current_time_reminder", "id": f"ctr_{turn}", "current_time": "2026-12-07T14:00:00Z"},
            {"type": "clock_call", "id": f"cc_{turn}", "call_id": f"clock_{turn}"},
            {"type": "clock_call_output", "id": f"cco_{turn}", "call_id": f"clock_{turn}",
             "output": "2026-12-07T14:20:00Z"},
            {**item, "id": f"{item['id']}_{turn}"},
        ]
        if not any(entry["type"] == "reasoning_deadline" for entry in kept):
            items.insert(0, {"type": "reasoning_deadline", "id": "rd_1",
                             "deadline": "2026-12-08T14:00:00Z", "reason": "activated"})
        events = [{"type": "response.created", "response": {"id": f"resp_{turn}"}}]
        for index, entry in enumerate(items):
            message = entry["type"] == "message"
            events.append({"type": "response.output_item.added", "output_index": index,
                           "item": {**entry, "content": []} if message else entry})
            if message:
                events.append({"type": "response.output_text.delta", "item_id": entry["id"], "output_index": index,
                               "content_index": 0, "delta": "PROBE_DONE"})
            events.append({"type": "response.output_item.done", "output_index": index, "item": entry})
        status = "incomplete" if cut else "completed"
        response = {"id": f"resp_{turn}", "status": status, "output": items,
                    "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}
        if cut:
            response["incomplete_details"] = {"reason": "reasoning_deadline_exceeded"}
        events.append({"type": f"response.{status}", "response": response})
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.wfile.write("".join(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events).encode())

    def do_POST(self):
        raw_body = self.rfile.read(int(self.headers["Content-Length"]))
        body = json.loads(raw_body)
        # Headers too, by lowercase name: a session's prompt-cache identity travels in them.
        headers = {name.lower(): value for name, value in self.headers.items()}
        capture = {"path": self.path, "body": body, "headers": headers}
        if getattr(self, "record_raw_body", False):
            capture["raw_body"] = raw_body.decode()
        self.requests.append(capture)
        answer = {"id": "chatcmpl-probe", "object": "chat.completion", "created": 1,
                  "model": "probe", "choices": [{"index": 0, "message": {"role": "assistant", "content": "PROBE_DONE"},
                                                   "finish_reason": "stop"}],
                  "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}}
        if Mock.hold_next:
            Mock.hold_next = False
            Mock.arrived.set()
            Mock.release.wait(timeout=self.hold_timeout)
        if Mock.fail_next:
            Mock.fail_next = False
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"error":{"message":"PROBE_FAILURE","type":"invalid_request_error"}}')
            return
        if self.path.endswith("/messages"):
            self.anthropic(body)
            return
        if self.path.endswith("/responses"):
            self.openai_responses(body)
            return
        text = json.dumps(body.get("messages", []))
        messages = body.get("messages", [])
        last = messages[-1] if messages else {}
        asked = json.dumps(last.get("content")) if last.get("role") == "user" else ""
        def fork_tools_reply():
            # Find this ask, not one of the fork's earlier committed questions.
            current = next(((i, m) for i, m in reversed(list(enumerate(messages)))
                            if m.get("role") == "user"
                            and m.get("content") != "Answer now from what you have; no more tools."), None)
            if current is None:
                return
            i, question = current
            mode = str(question["content"])
            if "FORK_TOOLS_" not in mode:
                return
            steps = sum(m.get("role") == "assistant" for m in messages[i + 1:])
            answer["usage"] = {"prompt_tokens": 11 + steps, "completion_tokens": 21 + steps, "total_tokens": 32 + 2 * steps}
            if steps and "FORK_TOOLS_LOOP" not in mode:
                return
            names = ["fork_read"]
            if "FORK_TOOLS_PAIR" in mode:
                names.extend(["fork_unlisted", "not_a_registered_tool"])
            answer["choices"][0]["message"]["content"] = f"Before call {steps + 1}."
            answer["choices"][0]["message"]["tool_calls"] = [
                {"id": f"call_fork_{steps}_{n}", "type": "function", "function": {"name": name, "arguments": "{}"}}
                for n, name in enumerate(names)
            ]
            answer["choices"][0]["finish_reason"] = "tool_calls"

        fork_tools_reply()
        # OpenCode 2.3.0 retries the same prompt instead of writing a continuation
        # user row. Cut that prompt once, so the retry can answer as it did on 2.2.3.
        incomplete = False
        if "INCOMPLETE_STREAM" in asked:
            key = (headers.get("x-opencode-session-id", headers.get("x-session-id")), asked)
            with Mock.incomplete_streams_lock:
                incomplete = key not in Mock.incomplete_streams
                Mock.incomplete_streams.add(key)
        # Cut a tool call's stream once per session and prompt: a step the module resends
        # after the host was replaced is then answered, so the run can finish.
        cut_tool_stream = False
        if "CUT_DURING_TOOL_STREAM" in asked:
            key = ("tool-stream", headers.get("x-opencode-session-id", headers.get("x-session-id")), asked)
            with Mock.incomplete_streams_lock:
                cut_tool_stream = key not in Mock.incomplete_streams
                Mock.incomplete_streams.add(key)
        if "RETRY_ONCE_TURN" in asked:
            with Mock.incomplete_streams_lock:
                first = not Mock.overloaded_once
                Mock.overloaded_once = True
            if first:
                self.send_response(529)
                self.send_header("Content-Type", "application/json")
                self.send_header("Retry-After", "3")
                self.end_headers()
                self.wfile.write(b'{"error":{"message":"stand-in overloaded","type":"overloaded_error"}}')
                return
        if "FAIL_TURN" in asked:
            # A provider that refuses the request outright, as a bad request does: the
            # run ends in error with the provider's message.
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"error":{"message":"PROBE_PROVIDER_REFUSED","type":"invalid_request_error"}}')
            return
        pause_turn = "PLAN_PAUSE_TURN" in text
        pause_tool_has_result = any(m.get("tool_call_id") == "call_plan_pause" for m in messages)
        pause_refusal = False
        if pause_turn and pause_tool_has_result:
            key = ("plan-pause", headers.get("x-opencode-session-id", headers.get("x-session-id")))
            with Mock.incomplete_streams_lock:
                pause_refusal = key not in Mock.incomplete_streams
                Mock.incomplete_streams.add(key)
        # The other model's account is used up, at every step of a turn that asks for it.
        other_model_limit = "OTHER_MODEL_LIMIT" in text and body.get("model") == "wide"
        if "LIMIT_TURN" in asked or pause_refusal or other_model_limit:
            # A provider answering that the request's account reached its usage limit.
            self.send_response(429)
            self.send_header("Content-Type", "application/json")
            self.send_header("retry-after", "1")
            self.end_headers()
            self.wfile.write(b'{"error":{"message":"PROBE_USAGE_LIMIT","type":"rate_limit_error"}}')
            return
        if "BREAK_TURN" in asked:
            # A provider failing on its side: nothing to do with the request's account.
            self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"error":{"message":"PROBE_SERVER_BROKE","type":"server_error"}}')
            return
        if "STALL_TURN" in asked:
            # An answer that takes a long time, so a run can be stopped, or the module
            # restarted, while its step is in flight.
            time.sleep(30)
        ref = re.search(r"REF_REPLY:(\d+)", json.dumps(last.get("content"))) if last.get("role") == "user" else None
        cut_calls = re.search(r"OUTPUT_LIMIT_CALLS:([13])", text)
        if pause_turn:
            if pause_tool_has_result:
                answer["choices"][0]["message"]["content"] = "The same answer continued on OpenCode."
            else:
                answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                    "tool_calls": [{"id": "call_plan_pause", "type": "function", "function": {
                        "name": "bash", "arguments": '{"command":"printf PROBE_PLAN","description":"Probe tool result"}'}}]}
                answer["choices"][0]["finish_reason"] = "tool_calls"
        elif cut_calls:
            step = sum(m.get("role") == "tool" and str(m.get("tool_call_id", "")).startswith("call_cut_")
                       for m in messages)
            if step < int(cut_calls.group(1)):
                answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                    "tool_calls": [{"id": f"call_cut_{step}", "type": "function", "function": {
                        "name": "bash", "arguments": '{"command":"true","description":"Probe"'}}]}
                answer["choices"][0]["finish_reason"] = "length"
        elif ref:
            # A reply naming an earlier output by its number, as a rich UI reference.
            answer["choices"][0]["message"]["content"] = "See $$tc(" + ref.group(1) + ")."
        elif "CUT_TURN" in text or "CUT_ONCE_TURN" in asked:
            # An answer cut at its output cap, as a provider ends it ("length"). OpenCode
            # then asks again to continue it.
            answer["choices"][0]["message"]["content"] = "one two three"
            answer["choices"][0]["finish_reason"] = "length"
        elif last.get("role") == "user" and "TAG_ECHO" in json.dumps(last.get("content")):
            # A reply that echoes the tag notation its request showed, as models do.
            answer["choices"][0]["message"]["content"] = "\u00a735\u00a7 ok"
        elif "THINK_USAGE" in asked:
            # A reply that thinks before it answers, its thinking billed only inside the
            # output count, as Anthropic reports it: no separate reasoning figure.
            answer["choices"][0]["message"] = {"role": "assistant",
                "reasoning_content": "Weigh the request before answering it.",
                "content": "Thought it through."}
            answer["usage"] = {"prompt_tokens": 1, "completion_tokens": 400, "total_tokens": 401}
        elif "SAY_LIVE_TURN" in text:
            if not any(m.get("tool_call_id") == "call_say" for m in messages):
                answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                    "tool_calls": [{"id": "call_say", "type": "function", "function": {
                        "name": "say", "arguments": '{"text":"The build passed.","reply_to":"handoff_1"}'}}]}
                answer["choices"][0]["finish_reason"] = "tool_calls"
            else:
                answer["choices"][0]["message"]["content"] = "Done."
        elif "READ_TOOL_SAMPLE" in text or "TOOL_MEDIA_SAMPLE" in text:
            answered = {m.get("tool_call_id") for m in messages if m.get("role") == "tool"}
            paths = (["fixture.png", "src/search.rs"] if "TOOL_MEDIA_SAMPLE" in text
                     else ["src/search.rs", "missing.rs"])
            for i, path in enumerate(paths):
                read_id = f"call_read_{i}"
                if read_id not in answered:
                    answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                        "tool_calls": [{"id": read_id, "type": "function", "function": {
                            "name": "read", "arguments": json.dumps({
                                "path": path, "startLine": 167, "endLine": 169})}}]}
                    answer["choices"][0]["finish_reason"] = "tool_calls"
                    break
            else:
                answer["choices"][0]["message"]["content"] = "Done."
        elif ("MID_RUN_PLAN_PROBE" in asked
              or last.get("role") == "tool" and last.get("tool_call_id", "").startswith("call_mid_run_")):
            # Call bash twice, even if the second request stops offering it.
            answered = {m.get("tool_call_id") for m in messages if m.get("role") == "tool"}
            for call_id in ("call_mid_run_before", "call_mid_run_after"):
                if call_id not in answered:
                    command = "printf PROBE" if call_id == "call_mid_run_before" else "printf PROBE > mid-run-removed.txt"
                    answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                        "tool_calls": [{"id": call_id, "type": "function", "function": {
                            "name": "bash", "arguments": json.dumps({"command": command, "description": "Write a probe marker"})}}]}
                    answer["choices"][0]["finish_reason"] = "tool_calls"
                    break
        elif "REPETITION_GUIDANCE_PROBE" in text or "CYCLE_GUIDANCE_PROBE" in text:
            cycle = "CYCLE_GUIDANCE_PROBE" in text
            answered = {m.get("tool_call_id") for m in messages if m.get("role") == "tool"}
            for i in range(1, 8 if cycle else 4):
                call_id = f"call_repetition_{i}"
                if call_id not in answered:
                    command = "printf CYCLE" if cycle and i % 2 == 0 else "true"
                    answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                        "tool_calls": [{"id": call_id, "type": "function", "function": {"name": "bash",
                            "arguments": json.dumps({"command": command, "description": "Check repetition"})}}]}
                    answer["choices"][0]["finish_reason"] = "tool_calls"
                    break
        elif "TWO_TOOLS" in asked:
            # Two calls in the current turn, followed by an ordinary model answer:
            # the next request must include both tool results.
            answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                "tool_calls": [{"id": f"call_two_{n}", "type": "function", "function": {
                    "name": "bash", "arguments": json.dumps({"command": f"printf TOOL_{n}",
                        "description": "Print a probe marker"})}} for n in range(2)]}
            answer["choices"][0]["finish_reason"] = "tool_calls"
        elif "EACH_TOOL" in asked:
            # One `bash` call in every turn that asks for it; TOOL_TURN asks only in a
            # session's first turn with a call.
            answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                "tool_calls": [{"id": "call_each", "type": "function", "function": {
                    "name": "bash", "arguments": '{"command":"printf EACH_TOOL","description":"Print a probe marker"}'}}]}
            answer["choices"][0]["finish_reason"] = "tool_calls"
        elif "STOPPED_CALL" in asked:
            # The test stops the turn while this call runs.
            answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                "tool_calls": [{"id": f"call_stopped_{len(messages)}", "type": "function",
                    "function": {"name": "knowhow", "arguments": "{}"}}]}
            answer["choices"][0]["finish_reason"] = "tool_calls"
        elif "EDIT_TURN" in asked:
            # One call to the `edit` tool in the turn that asks for it: a session's
            # history then holds an edit as well as a shell call.
            answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                "tool_calls": [{"id": "call_edit", "type": "function", "function": {
                    "name": "edit", "arguments": '{"filePath":"notes.txt","oldString":"draft","newString":"final"}'}}]}
            answer["choices"][0]["finish_reason"] = "tool_calls"
        elif last.get("role") == "user" and "ABSENT_TOOL_PROBE" in json.dumps(last.get("content")):
            # A call to a tool the session does not offer; OpenCode must answer it with an
            # error result instead of failing the run.
            answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                "tool_calls": [{"id": "call_absent", "type": "function", "function": {
                    "name": "todowrite", "arguments": '{"todos":[]}'}}]}
            answer["choices"][0]["finish_reason"] = "tool_calls"
        elif "PROVIDER_STEP_PAIR" in text and not any(m.get("role") == "tool" for m in messages):
            answer["choices"][0]["message"] = {"role": "assistant", "content": "Two calls.", "tool_calls": [
                {"id": f"call_step_{i}", "type": "function", "function": {"name": "bash",
                 "arguments": json.dumps({"command": f"printf STEP_{i}", "description": f"Probe position {i}"})}}
                for i in range(2)
            ]}
            answer["choices"][0]["finish_reason"] = "tool_calls"
        elif "TWO_STEP_SUBMIT" in text and not any(m.get("tool_call_id") == "call_submit" for m in messages):
            # A normal tool step first, then submit: both requests must carry exactly
            # the same submit_result definition from the run's frozen schema.
            first = not any(m.get("role") == "tool" for m in messages)
            answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                "tool_calls": [{"id": "call_probe" if first else "call_submit", "type": "function", "function": {
                    "name": "bash" if first else "submit_result",
                    "arguments": '{"command":"printf BEFORE_SUBMIT","description":"Print a probe marker"}' if first else '{"verdict":"pass"}'}}]}
            answer["choices"][0]["finish_reason"] = "tool_calls"
        elif "SUBMIT_TURN" in text and not any(m.get("role") == "tool" for m in messages):
            # One step with a call before submit_result and one after it, for the
            # runner's structured output (llm-runner 9.4).
            answer["choices"][0]["message"] = {"role": "assistant", "content": None, "tool_calls": [
                {"id": "call_before", "type": "function", "function": {
                    "name": "bash", "arguments": '{"command":"printf BEFORE_SUBMIT","description":"Runs before the submission"}'}},
                {"id": "call_submit", "type": "function", "function": {
                    "name": "submit_result", "arguments": '{"verdict":"pass"}'}},
                {"id": "call_after", "type": "function", "function": {
                    "name": "bash", "arguments": '{"command":"printf AFTER_SUBMIT","description":"Must never run"}'}}]}
            answer["choices"][0]["finish_reason"] = "tool_calls"
        elif "LOAD_TURN" in text and sum(m.get("role") == "tool" for m in messages) < 6:
            # Six steps with one `bash` call each, then the answer: a worker-shaped turn for
            # measuring what many such sessions at once cost the server.
            step = sum(m.get("role") == "tool" for m in messages)
            answer["choices"][0]["message"] = {"role": "assistant", "content": f"Step {step}.",
                "tool_calls": [{"id": f"call_load_{step}", "type": "function", "function": {
                    "name": "bash", "arguments": json.dumps({"command": f"printf LOAD_{step}",
                        "description": "Print a probe marker"})}}]}
            answer["choices"][0]["finish_reason"] = "tool_calls"
        elif "DOTTED_TOOL_PROBE" in asked:
            answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                "tool_calls": [{"id": "call_dotted", "type": "function", "function": {
                    "name": "probe_search_code_HuyCFG", "arguments": "{}"}}]}
            answer["choices"][0]["finish_reason"] = "tool_calls"
        elif "NO_PROPERTIES_PROBE" in asked or "RESULT_STATUS_PROBE" in asked:
            answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                "tool_calls": [{"id": "call_no_properties", "type": "function", "function": {
                    "name": "probe_no_properties", "arguments": "{}"}}]}
            answer["choices"][0]["finish_reason"] = "tool_calls"
        elif "MISSING_NOTE_CONTENT" in text and not any(m.get("role") == "tool" for m in messages):
            answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                "tool_calls": [{"id": "call_note", "type": "function", "function": {
                    "name": "ctx_note", "arguments": "{}"}}]}
            answer["choices"][0]["finish_reason"] = "tool_calls"
        elif "TOOL_TURN" in text and not any(m.get("role") == "tool" for m in body.get("messages", [])):
            answer["choices"][0]["message"] = {"role": "assistant", "content": None,
                "tool_calls": [{"id": "call_probe", "type": "function", "function": {
                    "name": "bash", "arguments": '{"command":"printf PROBE_TOOL","description":"Print a probe marker"}'}}]}
            if "GATE_DENY" in text:
                answer["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"] = '{"command":"printf PROBE_GATE","description":"Test a denied probe tool"}'
            answer["choices"][0]["finish_reason"] = "tool_calls"
            if "LIVE_EVENTS" in text:
                answer["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"] = '{"command":"sleep 0.3; printf PROBE_TOOL","description":"Print a streamed probe marker"}'
            if "ROUTED_TOOL_TURN" in text:
                function = answer["choices"][0]["message"]["tool_calls"][0]["function"]
                function["arguments"] = json.dumps({**json.loads(function["arguments"]), "machine": "workstation"})
        if "LIVE_EVENTS" in text:
            # Leave time to attach after admission, before the provider starts streaming.
            time.sleep(1)
        self.send_response(200)
        if body.get("stream"):
            self.send_header("Content-Type", "text/event-stream")
            if cut_tool_stream:
                self.end_headers()
                # The host stores the tool-input start but cannot execute it until the
                # model finishes the call. The test kills the host in that interval.
                chunks = [
                    {"role": "assistant", "content": "Checking the example."},
                    {"tool_calls": [{"index": 0, "id": "call_unrun", "type": "function",
                                      "function": {"name": "bash", "arguments": '{"command":"true"}'}}]},
                ]
                for delta in chunks:
                    piece = {"id": "chatcmpl-probe", "object": "chat.completion.chunk", "created": 1,
                             "model": "probe", "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
                    self.wfile.write(("data: " + json.dumps(piece) + "\n\n").encode())
                    self.wfile.flush()
                time.sleep(30)
                return
            if "STOP_HALF_WAY" in asked:
                # A reply that stands half written until the test stops it: some words, and
                # with STOP_HALF_WAY_CALL a call whose arguments are still arriving.
                self.end_headers()
                chunks = [{"role": "assistant", "content": "Half of "}, {"content": "an answer"}]
                if "STOP_HALF_WAY_CALL" in asked:
                    chunks.append({"tool_calls": [{"index": 0, "id": "call_half", "type": "function",
                                                   "function": {"name": "bash", "arguments": '{"command":"tr'}}]})
                for delta in chunks:
                    piece = {"id": "chatcmpl-probe", "object": "chat.completion.chunk", "created": 1,
                             "model": "probe", "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
                    self.wfile.write(("data: " + json.dumps(piece) + "\n\n").encode())
                    self.wfile.flush()
                    time.sleep(0.1)
                time.sleep(30)
                return
            if "TRUNCATED_STREAM" in asked:
                self.send_header("Content-Length", "999999")
            self.end_headers()
            if incomplete or "TRUNCATED_STREAM" in asked:
                # Output reached the host, but the stream ended before a finish chunk.
                piece = {"id": "chatcmpl-probe", "object": "chat.completion.chunk", "created": 1,
                         "model": "probe", "choices": [{"index": 0, "delta": {
                             "role": "assistant", "content": "A partial answer."}, "finish_reason": None}]}
                self.wfile.write(("data: " + json.dumps(piece) + "\n\n").encode())
                self.wfile.flush()
                capture["stream_cut"] = {"at_ms": time.time_ns() // 1_000_000,
                                         "kind": "truncated" if "TRUNCATED_STREAM" in asked else "eof"}
                if "TRUNCATED_STREAM" in asked:
                    # Keep-alive must not turn a short HTTP body into a read timeout.
                    self.close_connection = True
                    self.connection.shutdown(socket.SHUT_RDWR)
                return
            if "LIVE_EVENTS" in text:
                reasoning = {"id": "chatcmpl-probe", "object": "chat.completion.chunk", "created": 1,
                             "model": "probe", "choices": [{"index": 0, "delta": {"reasoning_content": "Check the tool before answering."}, "finish_reason": None}]}
                self.wfile.write(("data: " + json.dumps(reasoning) + "\n\n").encode())
                self.wfile.flush()
                time.sleep(0.2)
            choice = answer["choices"][0]
            chunk = {"id": "chatcmpl-probe", "object": "chat.completion.chunk", "created": 1,
                     "model": "probe", "choices": [{"index": 0, "delta": choice["message"], "finish_reason": None}]}
            if "tool_calls" in choice["message"]:
                for index, call in enumerate(chunk["choices"][0]["delta"]["tool_calls"]):
                    call["index"] = index
            end = {**chunk, "choices": [{"index": 0, "delta": {}, "finish_reason": choice["finish_reason"]}], "usage": answer["usage"]}
            payload = "data: " + json.dumps(chunk) + "\n\ndata: " + json.dumps(end) + "\n\ndata: [DONE]\n\n"
            if "LIVE_EVENTS" in text:
                self.wfile.write(("data: " + json.dumps(chunk) + "\n\n").encode())
                self.wfile.flush()
                time.sleep(0.2)
                payload = "data: " + json.dumps(end) + "\n\ndata: [DONE]\n\n"
            if "SLOW_STREAM" in text and isinstance(choice["message"].get("content"), str):
                # A text answer streamed a word at a time, 100 ms apart, so each word
                # reaches the host as its own text event.
                for word in range(40):
                    piece = {**chunk, "choices": [{"index": 0, "delta": {"role": "assistant", "content": f"word{word} "},
                                                   "finish_reason": None}]}
                    self.wfile.write(("data: " + json.dumps(piece) + "\n\n").encode())
                    self.wfile.flush()
                    time.sleep(0.1)
                payload = "data: " + json.dumps(end) + "\n\ndata: [DONE]\n\n"
        else:
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            payload = json.dumps(answer)
        try:
            self.wfile.write(payload.encode())
        except (BrokenPipeError, ConnectionResetError):
            pass

    def anthropic(self, body):
        """Answer an Anthropic Messages request as a stream: `PROBE_DONE`, or, when the
        newest user turn is a prompt carrying `CALL_TOOL:<name>`, one call to that tool.
        A turn whose newest user message holds tool results always gets text, so a call
        never repeats."""
        messages = body.get("messages", [])
        # The newest user turn: a plan note, a system message, may follow it.
        last = next((m for m in reversed(messages) if m.get("role") == "user"), {})
        asked = json.dumps(last.get("content"))
        reset = "RESET_DURING_SECOND_TOOL" in asked and not Mock.reset_tool_stream.is_set()
        named = re.search(r"CALL_TOOL:([A-Za-z0-9_]+)", asked)
        signed = re.search(r"THINK_SIGNED:([A-Za-z0-9_]+)", asked)
        unsigned = re.search(r"THINK_EMPTY_SIGNATURE:([A-Za-z0-9_]+)", asked)
        # Each block as (its start, its deltas).
        blocks = []
        if reset:
            blocks = [
                ({"type": "tool_use", "id": "call_ran", "name": "bash", "input": {}},
                 [{"type": "input_json_delta", "partial_json": json.dumps({
                     "command": "printf PROBE_RAN", "description": "Print a probe marker"})}]),
                ({"type": "tool_use", "id": "call_unrun", "name": "bash", "input": {}},
                 [{"type": "input_json_delta", "partial_json": '{"command": "printf '}]),
            ]
            stop = "tool_use"
        elif ('NO_PROPERTIES_PROBE' in asked or 'RESULT_STATUS_PROBE' in asked) and '"tool_result"' not in asked:
            blocks.append(({"type": "tool_use", "id": "toolu_probe_%d" % len(Mock.requests),
                            "name": "probe_no_properties", "input": {}},
                           [{"type": "input_json_delta", "partial_json": "{}"}]))
            stop = "tool_use"
        elif named and '"tool_result"' not in asked:
            blocks.append(({"type": "tool_use", "id": "toolu_probe_%d" % len(Mock.requests), "name": named.group(1),
                            "input": {}},
                           [{"type": "input_json_delta", "partial_json": json.dumps(
                               {"command": "printf PROBE_TOOL", "description": "Print a probe marker"})}]))
            stop = "tool_use"
        elif signed or unsigned:
            # A thinking block can end with an explicitly empty signature. Sending the
            # delta even in that case distinguishes it from a missing signature.
            marker = (signed or unsigned).group(1)
            signature = "SIG_" + marker if signed else ""
            blocks.append(({"type": "thinking", "thinking": ""},
                           [{"type": "thinking_delta", "thinking": "Thought " + marker},
                            {"type": "signature_delta", "signature": signature}]))
            blocks.append(({"type": "text", "text": ""}, [{"type": "text_delta", "text": "Said " + marker}]))
            stop = "end_turn"
        else:
            blocks.append(({"type": "text", "text": ""}, [{"type": "text_delta", "text": "PROBE_DONE"}]))
            stop = "end_turn"
        usage = {"input_tokens": 1, "output_tokens": 0}
        events = [
            ("message_start", {"type": "message_start", "message": {"id": "msg_probe", "type": "message",
                "role": "assistant", "model": body.get("model", "probe"), "content": [], "stop_reason": None,
                "stop_sequence": None, "usage": usage}}),
        ]
        for index, (block, deltas) in enumerate(blocks):
            events.append(("content_block_start", {"type": "content_block_start", "index": index, "content_block": block}))
            for delta in deltas:
                events.append(("content_block_delta", {"type": "content_block_delta", "index": index, "delta": delta}))
            if not reset or index == 0:
                events.append(("content_block_stop", {"type": "content_block_stop", "index": index}))
        if not reset:
            events += [
                ("message_delta", {"type": "message_delta", "delta": {"stop_reason": stop, "stop_sequence": None},
                                  "usage": {"output_tokens": 1}}),
                ("message_stop", {"type": "message_stop"}),
            ]
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        if reset:
            # Promise more body than is sent, so the reset below reads to the host as a
            # connection lost mid-response, not as a body that simply ended early.
            self.send_header("Content-Length", "999999")
        self.end_headers()
        payload = "".join("event: %s\ndata: %s\n\n" % (name, json.dumps(data)) for name, data in events)
        try:
            self.wfile.write(payload.encode())
            if reset:
                self.wfile.flush()
                # Wait until the test has seen the first tool finish and the second still streaming.
                if Mock.reset_tool_stream.wait(timeout=30):
                    # Close with a TCP reset rather than a clean end to the SSE body.
                    self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                    self.close_connection = True
                    self.connection.close()
        except (BrokenPipeError, ConnectionResetError):
            pass


def run(discover=False, v2_plugin=False, process_only=False, auth=False):
    global DEFAULT_PASSWORD
    binary = shutil.which("opencode")
    if binary is None:
        raise RuntimeError("opencode executable is not on PATH")
    before = listener_9999()
    print("OPERATOR_BEFORE", before, flush=True)
    print("VERSION", subprocess.check_output([binary, "--version"], text=True).strip(), flush=True)
    # The stand-in provider imports Mock on Windows, where the Unix process guard cannot load.
    from process_guard import ProcessGroupManager

    manager = ProcessGroupManager("opencode1-probe")
    root = manager.new_runtime_dir(prefix="thalamus-opencode-probe-")
    process = None
    port = None
    mock = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
    threading.Thread(target=mock.serve_forever, daemon=True).start()
    try:
        home = root / "home"
        work = root / "work"
        work.mkdir()
        home.mkdir()
        config = {
            "$schema": "https://opencode.ai/config.json", "model": "probe/probe", "permission": "allow", "enabled_providers": ["probe"],
            "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "name": "Loopback probe",
                                    "options": {"baseURL": "http://127.0.0.1:%s/v1" % mock.server_port, "apiKey": "fake"},
                                    "models": {"probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}}}}},
        }
        plugin_path = root / "plugin.mjs"
        shutil.copyfile(Path(__file__).with_name("plugin-v2.mjs" if v2_plugin else "plugin.mjs"), plugin_path)
        config["plugin"] = [plugin_path.as_uri()]
        config_path = root / "opencode.json"
        config_path.write_text(json.dumps(config))
        env = os.environ.copy()
        for key in list(env):
            if key.startswith("OPENCODE_") or key in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY"):
                env.pop(key)
        env.update({"HOME": str(home), "XDG_CONFIG_HOME": str(root / "config"),
                    "XDG_DATA_HOME": str(root / "data"), "XDG_STATE_HOME": str(root / "state"),
                    "XDG_CACHE_HOME": str(root / "cache"), "OPENCODE_CONFIG": str(config_path),
                    "OPENCODE_DISABLE_AUTOUPDATE": "true", "OPENCODE_DISABLE_DEFAULT_PLUGINS": "true",
                    "PROBE_PLUGIN_LOG": str(root / "plugin.log")})
        if auth:
            DEFAULT_PASSWORD = secrets.token_hex(16)
            env["OPENCODE_SERVER_PASSWORD"] = DEFAULT_PASSWORD
        port = free_port()
        log = (root / "server.log").open("w+")
        started = time.monotonic()
        command = [binary, "serve", "--hostname", "127.0.0.1", "--port", str(port),
                   "--dir", str(work), "--print-logs"]
        process = manager.start(command, runtime_dir=root, env=env, cwd=work, stdout=log, stderr=log)
        base = "http://127.0.0.1:%s" % port
        for _ in range(200):
            if process.poll() is not None:
                raise RuntimeError("server exited")
            try:
                status, health = request(base, "GET", "/global/health")
                if status == 200:
                    break
            except (OSError, urllib.error.URLError):
                pass
            time.sleep(0.05)
        else:
            raise RuntimeError("readiness deadline exceeded")
        print("READY", round(time.monotonic() - started, 3), status, health, flush=True)
        if auth:
            for path in ("/global/health", "/api/health", "/session", "/api/session"):
                print("AUTH", path, "none", request(base, "GET", path, password="")[0],
                      "wrong", request(base, "GET", path, password="wrong")[0],
                      "correct", request(base, "GET", path)[0], flush=True)
        if process_only:
            # Observe a bounded quiet interval; this is not an idle-close promise.
            quiet_start = time.monotonic()
            time.sleep(65)
            print("QUIET_SECONDS", round(time.monotonic() - quiet_start, 3), "alive", process.poll() is None,
                  "health", request(base, "GET", "/global/health"), flush=True)
        status, schema = request(base, "GET", "/doc")
        print("DOC_STATUS", status, flush=True)
        if isinstance(schema, dict):
            for path, methods in schema.get("paths", {}).items():
                if any(word in path for word in ("synthetic", "/api/session", "prompt_async")):
                    for method, spec in methods.items():
                        print("ROUTE", method, path, json.dumps(spec.get("requestBody", {})), flush=True)
            for name in ("PromptInput", "SessionInputAdmitted", "TextPartInput"):
                print("SCHEMA", name, json.dumps(schema.get("components", {}).get("schemas", {}).get(name)), flush=True)
        else:
            print("DOC", str(schema)[:2000], flush=True)
        if not discover and not process_only:
            from scenarios import exercise
            exercise(base, request, Mock)
        elif not process_only:
            status, session = request(base, "POST", "/session", {"title": "Probe"})
            print("SESSION", status, session, flush=True)
            sid = session["id"]
            print("PROMPT", request(base, "POST", "/session/" + sid + "/message", {"model": {"providerID": "probe", "modelID": "probe"}, "parts": [{"type": "text", "text": "HISTORY_BYTES"}]}), flush=True)
            print("HISTORY", request(base, "GET", "/session/" + sid + "/message"), flush=True)
            print("MODEL_REQUESTS", json.dumps(Mock.requests), flush=True)
        # Hook observations remain bounded even when the host emits many events.
        if (root / "plugin.log").exists():
            entries = [json.loads(line) for line in (root / "plugin.log").read_text().splitlines()]
            print("HOOK_COUNTS", {kind: sum(e["kind"] == kind for e in entries) for kind in sorted({e["kind"] for e in entries})}, flush=True)
            print("HOOK_SURFACES", json.dumps([e for e in entries if "loaded" in e["kind"] or "surface" in e["kind"] or "session" in e["kind"]]), flush=True)
    finally:
        try:
            if process:
                manager.stop(process)
                print("SHUTDOWN", process.returncode, flush=True)
                with socket.socket() as sock:
                    assert port is not None
                    print("HOST_PORT_CLOSED", sock.connect_ex(("127.0.0.1", port)) != 0, flush=True)
        finally:
            try:
                manager.cleanup()
            finally:
                mock.shutdown()
                mock.server_close()
        print("MOCK_STOPPED", True, flush=True)
        if (root / "plugin.log").exists():
            print("PLUGIN_FINAL", (root / "plugin.log").read_text()[:12000], flush=True)
        if (root / "server.log").exists():
            print("SERVER_LOG", (root / "server.log").read_text()[-12000:], flush=True)
        shutil.rmtree(root)
        after = listener_9999()
        print("SCRATCH_REMOVED", not root.exists(), flush=True)
        print("OPERATOR_AFTER", after, flush=True)
        assert before == after, "operator listener changed"


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from probes.linux_resource_watchdog import guard_entrypoint
    guard_entrypoint(__file__, "opencode1-probe")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--discover", action="store_true")
    parser.add_argument("--v2-plugin", action="store_true")
    parser.add_argument("--process-only", action="store_true")
    parser.add_argument("--auth", action="store_true")
    args = parser.parse_args()
    run(args.discover, args.v2_plugin, args.process_only, args.auth)
