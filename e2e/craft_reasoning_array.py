#!/usr/bin/env python3
"""Submit a constructed conversation the harness cannot grow on its own.

A driven session reaches a steady state: tool arcs are consumed about as fast as they
arrive, so the tail sits near 22 and an arc cannot both age past the protection floor and
keep the replies either side of it. Measured over 227 passes, the ceiling did not move.
Building the array directly sidesteps that -- the shape arrives already old.

The fixture asserts its OWN validity before submitting, and that guard is the reason this
file exists rather than being a one-off. The first version carried two thinking-bearing
assistant replies back to back, which is precisely the shape being probed, so the gateway
refused the submission and both arms returned an identical 503. A BROKEN FIXTURE AND A
WORKING GATE PRODUCE THE SAME OUTPUT, and the difference is invisible without checking the
fixture against the property it means to test.
"""
import json, sys, urllib.request

def thinking(n):
    return {"type": "thinking", "thinking": f"considering {n}", "signature": f"sig-{n:05d}"}

msgs = [{"role": "user", "content": [{"type": "text", "text": "start"}]}]

# The target: [thinking, text, tool_use] answered by a result, then another
# thinking-bearing reply. Removing the result collapses the two into one turn.
msgs.append({"role": "assistant", "content": [
    thinking(0),
    {"type": "text", "text": "reading the file"},
    {"type": "tool_use", "id": "toolu_target", "name": "Read", "input": {"file_path": "/corpus/a"}},
]})
msgs.append({"role": "user", "content": [
    {"type": "tool_result", "tool_use_id": "toolu_target", "content": "X" * 4000},
]})
msgs.append({"role": "assistant", "content": [thinking(1), {"type": "text", "text": "done"}]})
# A user turn between that reply and the filler below. Without it the array arrives with
# two assistants already adjacent, which is the very shape under test -- so the gateway
# refuses the submission itself and the run says nothing about what the transform does.
msgs.append({"role": "user", "content": [{"type": "text", "text": "continue"}]})

# More call-and-result pairs after the target, so it sits well behind the newest ones and
# stops being protected by recency. Thinking on alternate replies gives the run both cases
# to distinguish: a pair whose neighbours think must keep its result as a placeholder, and
# a pair between plain replies must still be removed outright.
for i in range(2, 30):
    blocks = [{"type": "text", "text": f"step {i}"},
              {"type": "tool_use", "id": f"toolu_{i:03d}", "name": "Read",
               "input": {"file_path": f"/corpus/f{i}"}}]
    if i % 2 == 0:
        blocks.insert(0, thinking(i))
    msgs.append({"role": "assistant", "content": blocks})
    msgs.append({"role": "user", "content": [
        {"type": "tool_result", "tool_use_id": f"toolu_{i:03d}", "content": "Y" * 4000},
    ]})

msgs.append({"role": "user", "content": [{"type": "text", "text": "carry on"}]})

body = {
    "model": "claude-sonnet-5",
    "max_tokens": 64,
    "system": [
        {"type": "text", "text": "You are a Claude agent"},
        {"type": "text", "text": "Primary working directory: /state/work",
         "cache_control": {"type": "ephemeral"}},
    ],
    "messages": msgs,
}

# Refuse to submit a fixture that already carries the shape under test. Without this the
# gateway refuses the submission, both arms return the same 503, and the run reads as a
# result about the transform when it is a result about the fixture.
seams = [
    index
    for index, (before, after) in enumerate(zip(msgs, msgs[1:]), start=1)
    if before["role"] == "assistant" and after["role"] == "assistant"
]
if seams:
    print(f"  REFUSED: fixture carries adjacent assistants at {seams}, which is the shape "
          "under test -- the gateway would refuse the submission itself")
    raise SystemExit(2)

req = urllib.request.Request(
    "http://127.0.0.1:8377/v1/messages",
    data=json.dumps(body).encode(),
    headers={
        "content-type": "application/json",
        "x-api-key": "fake",
        "anthropic-version": "2023-06-01",
        "x-claude-code-session-id": sys.argv[1],
    },
)
try:
    with urllib.request.urlopen(req, timeout=120) as r:
        print(f"  submitted {len(msgs)} messages -> HTTP {r.status}")
except urllib.error.HTTPError as e:
    print(f"  submitted {len(msgs)} messages -> HTTP {e.code}: {e.read()[:160].decode()}")
