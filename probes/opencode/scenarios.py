"""Scenario probes shared by the isolated server driver."""
import json
import threading
import time
import urllib.request


class Events:
    def __init__(self, base, path):
        self.rows = []
        self.ready = threading.Event()
        self.base, self.path = base, path
        self.response = None
        threading.Thread(target=self.read, daemon=True).start()
        assert self.ready.wait(10), "SSE subscription deadline"

    def read(self):
        self.response = urllib.request.urlopen(self.base + self.path, timeout=30)
        self.ready.set()
        frame = {}
        try:
            for line in self.response:
                line = line.decode().strip()
                if not line:
                    if "data" in frame:
                        self.rows.append({"time": time.monotonic(), **frame, "data": json.loads(frame["data"])})
                    frame = {}
                elif ":" in line:
                    key, value = line.split(":", 1)
                    frame[key] = value.strip()
        except (OSError, ValueError):
            pass


def exercise(base, request, Mock):
    events = Events(base, "/event")
    native = Events(base, "/api/event")
    model = {"providerID": "probe", "modelID": "probe"}

    def new():
        status, value = request(base, "POST", "/session", {"title": "Probe"})
        assert status == 200, value
        return value["id"]

    def prompt(sid, text, mid=None, extra=None):
        body = {"model": model, "parts": [{"type": "text", "text": text}]}
        if mid:
            body["messageID"] = mid
        body.update(extra or {})
        return request(base, "POST", "/session/" + sid + "/prompt_async", body)

    def idle(sid):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if any(r["data"].get("type") == "session.status" and
                   r["data"].get("properties", {}).get("sessionID") == sid and
                   r["data"]["properties"]["status"]["type"] == "idle" for r in events.rows):
                return
            time.sleep(0.01)
        raise AssertionError("idle deadline: " + sid)

    def snapshot(label, sid, start):
        rows = [r for r in events.rows[start:] if r["data"].get("properties", {}).get("sessionID") == sid or
                r["data"].get("properties", {}).get("info", {}).get("sessionID") == sid or
                r["data"].get("properties", {}).get("part", {}).get("sessionID") == sid]
        print(label + "_EVENTS", json.dumps(rows), flush=True)
        print(label + "_HISTORY", json.dumps(request(base, "GET", "/session/" + sid + "/message")), flush=True)

    sid = new()
    start = len(events.rows)
    print("NORMAL_ACCEPT", prompt(sid, "HISTORY_BYTES TOOL_TURN", "msg_probe_normal"), flush=True)
    idle(sid)
    snapshot("NORMAL", sid, start)
    count = len(Mock.requests)
    start = len(events.rows)
    print("DUPLICATE_PROMPT", prompt(sid, "HISTORY_BYTES TOOL_TURN", "msg_probe_normal"), flush=True)
    deadline = time.monotonic() + 3
    while len(Mock.requests) == count and time.monotonic() < deadline:
        time.sleep(0.01)
    time.sleep(0.15)
    print("DUPLICATE_MODEL_CALLS", len(Mock.requests) - count, flush=True)
    snapshot("DUPLICATE", sid, start)

    sid = new()
    Mock.release.clear()
    Mock.arrived.clear()
    Mock.hold_next = True
    start = len(events.rows)
    print("BUSY_FIRST", prompt(sid, "TOOL_TURN"), flush=True)
    assert Mock.arrived.wait(10)
    print("BUSY_STEER", prompt(sid, "BUSY_STEER_BYTES"), flush=True)
    print("V1_DELIVERY_FIELD", prompt(sid, "V1_STEER_FIELD_BYTES", extra={"delivery": "steer"}), flush=True)
    print("V1_QUEUE_FIELD", prompt(sid, "V1_QUEUE_BYTES", extra={"delivery": "queue"}), flush=True)
    print("V1_INVALID_FIELD", prompt(sid, "V1_INVALID_FIELD_BYTES", extra={"delivery": "invalid"}), flush=True)
    Mock.release.set()
    idle(sid)
    snapshot("BUSY", sid, start)

    sid = new()
    Mock.release.clear()
    Mock.arrived.clear()
    Mock.hold_next = True
    start = len(events.rows)
    print("INTERRUPT_FIRST", prompt(sid, "INTERRUPT_PROBE"), flush=True)
    assert Mock.arrived.wait(10)
    before = time.monotonic()
    print("ABORT", request(base, "POST", "/session/" + sid + "/abort", {}), flush=True)
    idle(sid)
    print("ABORT_TO_IDLE_MS", round((time.monotonic() - before) * 1000, 2), flush=True)
    Mock.release.set()
    snapshot("INTERRUPT", sid, start)

    sid = new()
    start = len(events.rows)
    Mock.fail_next = True
    print("FAIL_FIRST", prompt(sid, "FAIL_PROBE"), flush=True)
    idle(sid)
    snapshot("FAIL", sid, start)

    sid = new()
    start = len(events.rows)
    count = len(Mock.requests)
    print("REFUSE_TRANSFORM", prompt(sid, "TRANSFORM_DENY"), flush=True)
    idle(sid)
    assert len(Mock.requests) == count, "REFUSE_TRANSFORM_NO_PROVIDER: refused transform reached provider"
    print("ASSERTION REFUSE_TRANSFORM_NO_PROVIDER passed", flush=True)
    snapshot("REFUSE", sid, start)
    sid = new()
    start = len(events.rows)
    print("REFUSE_GATE", prompt(sid, "GATE_DENY TOOL_TURN"), flush=True)
    idle(sid)
    snapshot("GATE", sid, start)
    status, messages = request(base, "GET", "/session/" + sid + "/message")
    assert any(p["type"] == "tool" and p["state"]["status"] == "error" and
               "PROBE_GATE_DENIED" in p["state"]["error"] for m in messages for p in m["parts"]), "GATE_DENIAL_RECORDED: denied command was not refused"
    print("ASSERTION GATE_DENIAL_RECORDED passed", flush=True)

    sid = new()
    notice = "NOTICE_BYTES\nUnicode: café 🧭\n"
    body = {"messageID": "msg_probe_notice", "model": model, "noReply": True,
            "parts": [{"type": "text", "text": notice, "synthetic": True}]}
    print("V1_NOTICE", request(base, "POST", "/session/" + sid + "/message", body), flush=True)
    print("V1_NOTICE_READ", request(base, "GET", "/session/" + sid + "/message/msg_probe_notice"), flush=True)
    print("V1_NOTICE_DUP", request(base, "POST", "/session/" + sid + "/message", body), flush=True)
    print("V1_NOTICE_AFTER_DUP", request(base, "GET", "/session/" + sid + "/message/msg_probe_notice"), flush=True)
    print("NOTICE_WAKE", prompt(sid, "READ_NOTICE"), flush=True)
    idle(sid)
    status, synthetic = request(base, "POST", "/api/session/" + sid + "/synthetic",
                                {"id": "msg_probe_synthetic", "text": notice, "description": "Probe notice", "delivery": "steer", "resume": False})
    print("SYNTHETIC_ROUTE", status, str(synthetic)[:100], flush=True)
    print("SYNTHETIC_READ", request(base, "GET", "/api/session/" + sid + "/message/msg_probe_synthetic"), flush=True)

    sid = new()
    print("EMULATE_FIRST", prompt(sid, "EMULATE_TRIGGER TOOL_TURN"), flush=True)
    idle(sid)
    print("EMULATE_HISTORY_BEFORE", request(base, "GET", "/session/" + sid + "/message/msg_probe_emulated"), flush=True)
    handover = {"messageID": "msg_probe_emulated", "model": model, "noReply": True,
                "parts": [{"id": "prt_probe_emulated", "type": "text", "text": "EMULATED_BYTES", "synthetic": True}]}
    print("EMULATE_HANDOVER", request(base, "POST", "/session/" + sid + "/message", handover), flush=True)
    print("EMULATE_HISTORY_AFTER", request(base, "GET", "/session/" + sid + "/message/msg_probe_emulated"), flush=True)
    print("EMULATE_NEXT", request(base, "POST", "/session/" + sid + "/message", {"model": model, "parts": [{"type": "text", "text": "AFTER_HANDOVER"}]}), flush=True)

    status, value = request(base, "POST", "/api/session", {})
    print("V2_CREATE", status, value, flush=True)
    if status == 200:
        sid = value["data"]["id"]
        print("V2_MODEL", request(base, "POST", "/api/session/" + sid + "/model", {"model": {"id": "probe", "providerID": "probe"}}), flush=True)

        def drain_v2(sid, expected_stops=1):
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                status, value = request(base, "GET", "/api/session/active")
                context_status, context = request(base, "GET", "/api/session/" + sid + "/context")
                stops = sum(m.get("type") == "assistant" and m.get("finish") == "stop" for m in context.get("data", [])) if context_status == 200 else 0
                if status == 200 and sid not in value["data"] and stops >= expected_stops:
                    return
                time.sleep(0.01)
            raise AssertionError("v2 drain deadline")

        body = {"id": "msg_probe_v2", "prompt": {"text": "V2_PROBE"}, "delivery": "steer"}
        print("V2_PROMPT", request(base, "POST", "/api/session/" + sid + "/prompt", body), flush=True)
        time.sleep(0.2)
        drain_v2(sid)
        print("V2_WAIT", request(base, "POST", "/api/session/" + sid + "/wait", {}), flush=True)
        count = len(Mock.requests)
        print("V2_DUP", request(base, "POST", "/api/session/" + sid + "/prompt", body), flush=True)
        time.sleep(0.3)
        drain_v2(sid)
        print("V2_DUP_WAIT", request(base, "POST", "/api/session/" + sid + "/wait", {}), flush=True)
        print("V2_DUP_MODEL_CALLS", len(Mock.requests) - count, flush=True)
        assert len(Mock.requests) == count, "v2 duplicate caused another provider call"
        print("V2_CONFLICT", request(base, "POST", "/api/session/" + sid + "/prompt", {**body, "prompt": {"text": "CHANGED_BYTES"}}), flush=True)
        print("V2_BAD_DELIVERY", request(base, "POST", "/api/session/" + sid + "/prompt", {"prompt": {"text": "BAD"}, "delivery": "invalid"}), flush=True)
        print("V2_HISTORY", request(base, "GET", "/api/session/" + sid + "/history"), flush=True)
        print("V2_CONTEXT", request(base, "GET", "/api/session/" + sid + "/context"), flush=True)
        print("V2_MESSAGES", request(base, "GET", "/api/session/" + sid + "/message?limit=1"), flush=True)
        status, value = request(base, "POST", "/api/session", {"model": {"id": "probe", "providerID": "probe"}})
        sid = value["data"]["id"]
        Mock.release.clear()
        Mock.arrived.clear()
        Mock.hold_next = True
        print("V2_BUSY_FIRST", request(base, "POST", "/api/session/" + sid + "/prompt", {"prompt": {"text": "TOOL_TURN V2_BUSY"}}), flush=True)
        assert Mock.arrived.wait(10)
        print("V2_BUSY_STEER", request(base, "POST", "/api/session/" + sid + "/prompt", {"id": "msg_probe_v2_steer", "prompt": {"text": "V2_STEER_BYTES"}, "delivery": "steer"}), flush=True)
        print("V2_BUSY_QUEUE", request(base, "POST", "/api/session/" + sid + "/prompt", {"id": "msg_probe_v2_queue", "prompt": {"text": "V2_QUEUE_BYTES"}, "delivery": "queue"}), flush=True)
        Mock.release.set()
        time.sleep(0.3)
        drain_v2(sid, expected_stops=2)
        print("V2_QUEUE_HISTORY", request(base, "GET", "/api/session/" + sid + "/history"), flush=True)
        print("V2_QUEUE_CONTEXT", request(base, "GET", "/api/session/" + sid + "/context"), flush=True)
    time.sleep(0.1)
    print("NATIVE_EVENTS", json.dumps(native.rows), flush=True)
    print("WIRE_REQUESTS", json.dumps(Mock.requests), flush=True)
    wire = [entry["body"]["messages"] for entry in Mock.requests]
    def containing(text):
        return [messages for messages in wire if text in json.dumps(messages, ensure_ascii=False)]
    assert containing("WIRE_BYTES TOOL_TURN") and not containing("HISTORY_BYTES")
    assert len(containing("BUSY_STEER_BYTES")) == 1
    assert len(containing("V1_QUEUE_BYTES")) == 1
    assert len(containing("V2_STEER_BYTES")) == 2
    assert len(containing("V2_QUEUE_BYTES")) == 1
    assert len(containing("EMULATED_BYTES")) == 2
    for messages in containing("EMULATED_BYTES"):
        assert sum(m.get("content") == "EMULATED_BYTES" for m in messages) == 1
    print("CHECKS", "8 wire assertions, 1 v2 duplicate assertion, 2 refusal assertions passed", flush=True)
    print("SCENARIOS_COMPLETE", flush=True)
