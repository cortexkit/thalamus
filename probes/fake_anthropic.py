#!/usr/bin/env python3
"""A fake Anthropic Messages endpoint, enough for a real Claude Code to talk to.

Answers /v1/messages with a streaming SSE reply in the provider's own event shape, and
records every request it receives. Point the harness at it with ANTHROPIC_BASE_URL and
any non-empty ANTHROPIC_API_KEY; no real credential is involved, so a test can run
offline and without spending anything.

WHY THE REPORTED USAGE MATTERS MORE THAN THE REPLY TEXT: the harness counts its own
context against the token usage the provider reports, so a fake upstream can walk a
conversation up to its limit in a handful of short turns rather than by feeding it
megabytes of real text. Measured against a 200k window: the harness begins warning near
94% and refuses to send at 100%, and it refuses rather than compacting when a single
turn's jump carries it across both at once. A step that lands several turns inside the
warning band is what leaves room for a compaction to happen.

WHAT THIS CANNOT DRIVE: automatic compaction never fires in the headless (-p) mode,
which goes straight from sending to refusing. Only the interactive harness compacts on
its own, so an automated test either drives a terminal or issues the compact command
explicitly.
"""
import json, os, re, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# Grows by this much per turn, so the harness's own accounting crosses its limit on a
# predictable turn rather than whenever real text happens to add up.
#
# A step alone cannot drive a conversation THROUGH a compaction, only up to one: it keeps
# climbing after the harness has discarded its history, so the next request is small and
# still reported as over the limit, and the harness compacts again immediately. Set
# FAKE_USAGE_INFLATE instead to report a multiple of what was actually sent, which falls
# when a compaction shortens the conversation the way a real provider's count does.
USAGE_STEP = int(os.environ.get("FAKE_USAGE_STEP", "0"))
INFLATE = float(os.environ.get("FAKE_USAGE_INFLATE", "0"))
# How many bytes of prose each reply carries on top of its ordinary short answer.
#
# Inflating the REPORTED usage makes a session reach high fill in a few turns, but it puts
# no bytes in the conversation -- so every rule reading reported fill fires while every
# rule reading the REAL reclaimable tail sees an almost-empty session. A drive can run
# forty passes at 86% fill with nothing to reclaim and read as "the condition has not
# arrived yet" rather than "this harness cannot produce it".
#
# Tool results cannot substitute: the harness truncates large file reads and skips
# re-reads, capping how fast they grow. A reply's own text is stored whole, so this is the
# lever that moves the real tail.
REPLY_PAD = int(os.environ.get("FAKE_REPLY_PAD", "0"))


def pad_reply(text, turn):
    """Grow a reply to REPLY_PAD bytes with content that differs between turns.

    Distinct per turn on purpose: repeated text invites deduplication somewhere in the
    chain, and the point is to occupy the tail the way a real conversation does.
    """
    if REPLY_PAD <= 0:
        return text
    filler = " ".join("note-%04d-%05d" % (turn, i) for i in range(REPLY_PAD // 16 + 1))
    return "%s\n%s" % (text, filler[:REPLY_PAD])
CEILING = int(os.environ.get("FAKE_USAGE_CEILING", "150000"))

# Bytes per token, measured against a real provider's own counts on this traffic. Used
# only to turn a request's size into a plausible token count.
BYTES_PER_TOKEN = 5.5
LOG = os.environ.get("FAKE_LOG", "/tmp/fake-anthropic/requests.jsonl")
# When set, a reply calls the reduction tool with this argument instead of answering.
# Waiting for a model to choose to reduce makes the path untestable on demand.
#
# FAKE_REDUCE_TURN limits it to one turn, which is what a test of what happens AFTER a
# drop needs: calling on every turn buries the one command under later duplicates and
# leaves nothing whose fate can be followed.
REDUCE_DROP = os.environ.get("FAKE_REDUCE_DROP", "")
REDUCE_TURN = int(os.environ.get("FAKE_REDUCE_TURN", "0"))
# An optional file holding the same two settings, re-read on every request.
#
# The environment is fixed when this process starts, and it is usually started by the
# same script that starts everything else, so a test written later cannot arm the
# reduction without restarting it. Restarting would reset the per-session usage this
# process reports, which is what drives the harness toward compacting, so a test of what
# happens after a reduction would silently also be a test on a rewound conversation.
CONTROL = os.environ.get("FAKE_CONTROL", "")
# Where to write summariser requests verbatim, for working out what the caller asked for.
DUMP = os.environ.get("FAKE_HISTORIAN_DUMP", "")
# How long to hold a reduction reply open after the tool call is fully on the wire.
# Zero everywhere except a test that needs to act between the call and its delivery.
REDUCE_STALL_MS = int(os.environ.get("FAKE_REDUCE_STALL_MS", "0"))
# Emit a signed reasoning block ahead of each reply, the way a thinking-enabled model
# does. Off by default: it changes the shape of every assistant message, so a stage that
# does not need it should not silently get it.
#
# Without this the container cannot express any scenario keyed on reasoning at all. The
# provider refuses a turn whose reasoning blocks it did not produce, and the rules that
# guard against that only fire on assistant messages CARRYING reasoning -- so a stack
# whose model never emits any is structurally unable to reach them, and a drive looks
# clean because nothing it can produce is the shape under test.
REASONING = os.environ.get("FAKE_REASONING", "") not in ("", "0")
# A tool call and the result answering it can be reclaimed in two ways: removed outright,
# or replaced by a small placeholder that keeps the result present. Which one is correct
# depends on the messages either side -- the placeholder exists to stop two thinking-
# bearing replies from ending up adjacent.
#
# If every reply carried thinking, every reclaim would need the placeholder, and a rule
# that used it unconditionally would be indistinguishable from one that chose. Emitting
# thinking on alternate replies puts both cases in one session, so a run can show the
# placeholder appearing where it is needed and outright removal where it is not.
REASONING_ALTERNATE = os.environ.get("FAKE_REASONING_ALTERNATE", "") not in ("", "0")


def reasoning_on(turn):
    """Whether this reply leads with a thinking block."""
    if REASONING_ALTERNATE:
        return turn % 2 == 0
    return REASONING


def reasoning_block(turn):
    """The events for one signed reasoning block, as the real stream carries them.

    The signature is arbitrary here but must be PRESENT and stable per block: the harness
    replays reasoning verbatim on later turns, and the whole point of the shape under test
    is that these blocks cannot be edited or dropped once issued.
    """
    return [
        sse("content_block_start", {
            "type": "content_block_start", "index": 0,
            "content_block": {"type": "thinking", "thinking": "", "signature": ""}}),
        sse("content_block_delta", {
            "type": "content_block_delta", "index": 0,
            "delta": {"type": "thinking_delta",
                      "thinking": f"considering turn {turn}"}}),
        sse("content_block_delta", {
            "type": "content_block_delta", "index": 0,
            "delta": {"type": "signature_delta",
                      "signature": f"sig-fake-{turn:05d}"}}),
        sse("content_block_stop", {"type": "content_block_stop", "index": 0}),
    ]


def refuse_settings():
    """How many of the next replies to refuse, and with what status.

    Read from the control file on every request for the same reason the reduction
    settings are: this process starts before any test runs, so a value exported later
    arms nothing while looking armed.

    Counted in the server's own state rather than by wall clock, so a test asserts on a
    number of refusals rather than on a duration that varies with machine speed. The
    count RESETS whenever the control file changes, which is what makes arming
    repeatable: without it the tally is cumulative across every arming in the process's
    life, so a second test finds the budget already spent, sees fewer refusals than it
    asked for, and reports the client giving up early when nothing refused it.
    """
    if CONTROL and os.path.exists(CONTROL):
        try:
            with open(CONTROL) as handle:
                body = handle.read()
            control = json.loads(body)
            if body != state.get("control_seen"):
                state["control_seen"] = body
                state["refused"] = 0
            return (
                int(control.get("refuse_count", 0)),
                int(control.get("refuse_status", 503)),
                str(control.get("refuse_message", "")),
            )
        except (OSError, ValueError):
            pass
    return 0, 503, ""


def reduce_settings():
    """Drop argument, turn to call on, and reply hold, with the control file winning.

    The hold travels with the other two rather than through the environment for the same
    reason they do: this process is started before any test runs, so its environment is
    fixed by then and a test that exports a value arms nothing while appearing armed.
    """
    if CONTROL and os.path.exists(CONTROL):
        try:
            with open(CONTROL) as handle:
                control = json.load(handle)
            return (
                str(control.get("reduce_drop", "")),
                int(control.get("reduce_turn", 0)),
                int(control.get("reduce_stall_ms", REDUCE_STALL_MS)),
            )
        except (OSError, ValueError):
            # A malformed control file leaves the process as it was started rather than
            # silently disarming it, so a typo cannot look like a reduction that was
            # called and lost.
            pass
    return REDUCE_DROP, REDUCE_TURN, REDUCE_STALL_MS
# The summariser's consumer parses this into compartments and requires the structure
# below: prose is accepted by the transport and then discarded, leaving compartments that
# exist with empty bodies, which reads as the summariser having run and produced nothing.
#
# `{n}` carries the message count the summary was built from, so a test can distinguish a
# summary of one span from a summary of another and a stale one cannot pass as fresh.
# `{end}` closes the covered range, and the marker after it states where unprocessed
# history resumes.
SUMMARY_TEXT = os.environ.get(
    "FAKE_SUMMARY",
    '<output><compartments>'
        '<compartment start="{start}" end="{end}" title="Fake summary of {n} messages" '
    'episode_type="feature" importance="50">'
    "<p1>Fake summary of {n} messages. Deterministic test content, long form.</p1>"
    "<p2>Fake summary of {n} messages, short form.</p2>"
    "<p3>Fake summary of {n} messages.</p3>"
    "<p4 /></compartment>"
    "</compartments><meta><unprocessed_from>{next}</unprocessed_from></meta></output>",
)

# Counted per conversation rather than per process: the harness compares its total
# against a window, so a counter shared across sessions would report a new session as
# already full and it would refuse to send rather than compacting.
state = {"turns": 0, "per_session": {}, "refused": 0, "control_seen": None}


def sse(kind, payload):
    return f"event: {kind}\ndata: {json.dumps(payload)}\n\n".encode()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header("content-type", "application/json")
        body = b'{"ok":true}'
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        n = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(n)
        try:
            req = json.loads(raw)
        except ValueError:
            req = {}

        # The summariser reaches its model through a different wire family than the
        # harness does, so one fake serves both only by answering both shapes: the
        # harness streams events from /v1/messages, the summariser posts and reads one
        # JSON body from /chat/completions.
        if self.path.rstrip("/").endswith("/chat/completions"):
            return self._chat_completion(req)

        msgs = req.get("messages") or []
        state["turns"] += 1
        turn = state["turns"]

        # Refuse the first N replies when a test asks for it, so the harness's own
        # response to a refusal can be observed rather than assumed.
        refuse_count, refuse_status, refuse_message = refuse_settings()
        if refuse_count and state["refused"] < refuse_count:
            state["refused"] += 1
            with open(LOG, "a") as fh:
                fh.write(json.dumps({
                    "turn": turn,
                    "at_ms": int(time.time() * 1000),
                    "refused_with": refuse_status,
                    "refusal_number": state["refused"],
                    "session": self.headers.get("x-claude-code-session-id"),
                }) + "\n")
            body = json.dumps({
                "type": "error",
                "error": {
                    "type": "overloaded_error",
                    "message": refuse_message or "refused by the test provider",
                },
            }).encode()
            self.send_response(refuse_status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        # Record what arrived, so a test can assert on the bytes the gateway forwarded
        # rather than only on what the harness displayed.
        with open(LOG, "a") as fh:
            fh.write(json.dumps({
                "turn": turn,
                "at_ms": int(time.time() * 1000),
                "session": self.headers.get("x-claude-code-session-id"),
                "agent": self.headers.get("x-claude-code-agent-id"),
                "messages": len(msgs),
                "session_turn": state["per_session"].get(
                    self.headers.get("x-claude-code-session-id") or "none", 0) + 1,
                "system_blocks": len(req.get("system") or []),
                "tools": len(req.get("tools") or []),
                "is_compaction": _looks_like_compaction(msgs),
                "bytes": len(raw),
            }) + "\n")

        sid = self.headers.get("x-claude-code-session-id") or "none"
        seen = state["per_session"].get(sid, 0) + 1
        state["per_session"][sid] = seen

        text = _reply_for(msgs)
        if INFLATE:
            used = int(len(raw) / BYTES_PER_TOKEN * INFLATE)
        else:
            used = 1000 + USAGE_STEP * seen
        # Held below the provider's own ceiling: past that the harness stops sending
        # entirely, which looks like a stall rather than the compaction being tested.
        used = min(used, CEILING)

        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("cache-control", "no-cache")
        # Chunked, because the real endpoint streams and a reader cannot know where an
        # unchunked HTTP/1.1 body without a length ends. Without this the client waits
        # for a close that never comes, which presents as the fake server hanging.
        self.send_header("transfer-encoding", "chunked")
        self.end_headers()

        w = _Chunked(self.wfile)
        w.write(sse("message_start", {"type": "message_start", "message": {
            "id": f"msg_fake{turn:05d}", "type": "message", "role": "assistant",
            "model": req.get("model", "fake"), "content": [], "stop_reason": None,
            "usage": {"input_tokens": used, "output_tokens": 1,
                      "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}}}))
        # Calling the reduction tool on request, so a test can exercise the path that
        # queues a drop without waiting for a model to decide to use it. The name has to
        # be exactly the one the request advertises: the gateway authorises that string
        # and treats anything else as a different tool entirely.
        # Once per turn, not once per request. A tool call is answered by the harness with
        # a tool result, which arrives as another request; replying to that with the same
        # call again produces an unbounded loop that looks like a working drive until the
        # ledger is counted.
        reduce_drop, reduce_turn, reduce_stall_ms = reduce_settings()
        reduce_name = None
        if (
            reduce_drop
            and not _newest_is_tool_result(msgs)
            and (not reduce_turn or seen == reduce_turn)
        ):
            reduce_name = _reduce_tool_name(req)
        if reduce_name:
            tool_use_id = f"toolu_red{turn:05d}"
            # Recorded here rather than left to be inferred from the conversation, so a
            # test can tell "the reduction was called and did not arrive" from "no
            # reduction was ever called". Those need opposite reactions and look
            # identical downstream, since both leave the consumer's ledger unchanged.
            with open(LOG, "a") as fh:
                fh.write(json.dumps({
                    "at_ms": int(time.time() * 1000),
                    "kind": "reduce_call",
                    "reduce_tool_use_id": tool_use_id,
                    "drop": reduce_drop,
                }) + "\n")
            w.write(sse("content_block_start", {
                "type": "content_block_start", "index": 0,
                "content_block": {"type": "tool_use", "id": tool_use_id,
                                  "name": reduce_name, "input": {}}}))
            w.write(sse("ping", {"type": "ping"}))
            w.write(sse("content_block_delta", {
                "type": "content_block_delta", "index": 0,
                "delta": {"type": "input_json_delta",
                          "partial_json": json.dumps({"drop": reduce_drop})}}))
            w.write(sse("content_block_stop", {"type": "content_block_stop", "index": 0}))
            w.write(sse("message_delta", {
                "type": "message_delta",
                "delta": {"stop_reason": "tool_use", "stop_sequence": None},
                "usage": {"output_tokens": 1}}))

            # Held before the terminal event, which is what lets a test act between this
            # call and the delivery it produces. The call is collected when the response
            # completes and delivered immediately after, so with a reply this short the
            # two are microseconds apart, and an outage triggered by seeing the call
            # always arrives after the work it was meant to interrupt.
            #
            # Slowing the provider rather than delaying the delivery: the gateway behaves
            # exactly as it would against any slow model, so what a test observes is the
            # real path meeting a real outage.
            if reduce_stall_ms:
                time.sleep(reduce_stall_ms / 1000.0)

            w.write(sse("message_stop", {"type": "message_stop"}))
            w.close()
            return

        # A conversation grows by what tools RETURN. A fake that only ever answers with
        # text produces one that never grows, however many turns are driven, so when the
        # newest message asks for a file the reply is a tool call rather than prose.
        wants = _file_requested(msgs)
        if wants:
            # With reasoning on, this assistant message is [thinking, tool_use], and the
            # tool_result that answers it arrives as the next message. Removing that
            # result leaves this message directly against the following assistant one,
            # both carrying thinking -- which the provider refuses.
            index = 0
            if reasoning_on(turn):
                for event in reasoning_block(turn):
                    w.write(event)
                index = 1
            w.write(sse("content_block_start", {
                "type": "content_block_start", "index": index,
                "content_block": {"type": "tool_use", "id": f"toolu_fake{turn:05d}",
                                  "name": "Read", "input": {}}}))
            w.write(sse("ping", {"type": "ping"}))
            w.write(sse("content_block_delta", {
                "type": "content_block_delta", "index": index,
                "delta": {"type": "input_json_delta",
                          "partial_json": json.dumps({"file_path": wants})}}))
            w.write(sse("content_block_stop", {"type": "content_block_stop", "index": index}))
            w.write(sse("message_delta", {
                "type": "message_delta",
                "delta": {"stop_reason": "tool_use", "stop_sequence": None},
                "usage": {"output_tokens": 1}}))
            w.write(sse("message_stop", {"type": "message_stop"}))
            w.close()
            return

        index = 0
        if reasoning_on(turn):
            for event in reasoning_block(turn):
                w.write(event)
            index = 1
        w.write(sse("content_block_start", {"type": "content_block_start", "index": index,
                                            "content_block": {"type": "text", "text": ""}}))
        w.write(sse("ping", {"type": "ping"}))
        w.write(sse("content_block_delta", {"type": "content_block_delta", "index": index,
                                            "delta": {"type": "text_delta", "text": pad_reply(text, turn)}}))
        w.write(sse("content_block_stop", {"type": "content_block_stop", "index": index}))
        w.write(sse("message_delta", {"type": "message_delta",
                                      "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                                      "usage": {"output_tokens": 1}}))
        w.write(sse("message_stop", {"type": "message_stop"}))
        w.close()


class _Chunked:
    """Writes HTTP chunked-encoding frames, so each event leaves as its own chunk."""

    def __init__(self, raw):
        self.raw = raw

    def write(self, data):
        self.raw.write(f"{len(data):X}\r\n".encode() + data + b"\r\n")
        self.raw.flush()

    def close(self):
        self.raw.write(b"0\r\n\r\n")
        self.raw.flush()


# Ordinals as the summariser's prompt writes them: `[4]` for one message, `[4-5]` for a
# run that shares a turn.
NEW_ORDINAL = re.compile(r"\[(\d+)(?:-(\d+))?\]")


def _span_requested(msgs, fallback):
    """The ordinal range the caller is asking to have summarised.

    The prompt carries already-summarised spans as references and the ones awaiting a
    summary under a heading of their own; only the latter are this call's subject. Reading
    ordinals from the whole prompt instead would restate a span that is already covered,
    which reads downstream as duplicated history rather than as a fake misreading its
    instructions.
    """
    text = "\n".join(str(m.get("content", "")) for m in msgs)
    start = text.find("<new_messages>")
    if start < 0:
        return 0, fallback
    end = text.find("</new_messages>", start)
    found = NEW_ORDINAL.findall(text[start : end if end > 0 else len(text)])
    if not found:
        return 0, fallback
    ordinals = [int(a) for a, _ in found] + [int(b) for _, b in found if b]
    return min(ordinals), max(ordinals)


def _chat_completion(self, req):
    """Answer the summariser in the OpenAI-Chat shape.

    Streamed when the caller asks for it: a client that requested a stream reads the reply
    as a sequence of events and reports an empty result if handed a single JSON body,
    which surfaces as the summariser having produced nothing rather than as a shape
    mismatch.

    The text is derived from the request rather than fixed, so a test can tell which span
    a summary was built from and a stale summary cannot pass as a fresh one.
    """
    msgs = req.get("messages") or []
    marker = f"{len(msgs)}"

    # Kept for inspection: the summariser's prompt states which span it wants covered, and
    # a reply that ignores it produces one compartment spanning everything however many
    # folds occur -- which reads as the system not accumulating history.
    if DUMP:
        os.makedirs(DUMP, exist_ok=True)
        with open(os.path.join(DUMP, f"historian-{int(time.time()*1000)}.json"), "w") as fh:
            json.dump(req, fh, indent=1)

    # The covered range is read from the span the caller asked about, not from the size of
    # the request. Answering `start="0"` every time makes each summary supersede the last,
    # so a session accumulates exactly ONE compartment however many times it folds -- which
    # looks like the system failing to accumulate history rather than the fake refusing to.
    first, covered = _span_requested(msgs, fallback=max(len(msgs) - 1, 0))
    summary = (
        SUMMARY_TEXT.replace("{n}", marker)
        .replace("{start}", str(first))
        .replace("{end}", str(covered))
        .replace("{next}", str(covered + 1))
    )
    body = json.dumps({
        "id": "chatcmpl-fake",
        "object": "chat.completion",
        "model": req.get("model", "fake"),
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": summary,
            },
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120},
    }).encode()

    with open(LOG, "a") as fh:
        fh.write(json.dumps({
            "at_ms": int(time.time() * 1000),
            "kind": "chat_completion",
            "messages": len(msgs),
            "bytes": len(body),
        }) + "\n")

    if req.get("stream"):
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("cache-control", "no-cache")
        self.send_header("transfer-encoding", "chunked")
        self.end_headers()
        w = _Chunked(self.wfile)
        chunk = {
            "id": "chatcmpl-fake",
            "object": "chat.completion.chunk",
            "model": req.get("model", "fake"),
            "choices": [{"index": 0, "delta": {"role": "assistant", "content": summary},
                         "finish_reason": None}],
        }
        w.write(f"data: {json.dumps(chunk)}\n\n".encode())
        done = dict(chunk)
        done["choices"] = [{"index": 0, "delta": {}, "finish_reason": "stop"}]
        w.write(f"data: {json.dumps(done)}\n\n".encode())
        w.write(b"data: [DONE]\n\n")
        w.close()
        return

    self.send_response(200)
    self.send_header("content-type", "application/json")
    self.send_header("content-length", str(len(body)))
    self.end_headers()
    self.wfile.write(body)


Handler._chat_completion = _chat_completion


def _blocks(m):
    c = m.get("content")
    if isinstance(c, str):
        return [c]
    return [b.get("text", "") for b in (c or []) if isinstance(b, dict)]


def _looks_like_compaction(msgs):
    # Each block separately: the harness appends the instruction as a LATER block on an
    # existing message, so a scan that joins them and checks the start misses every one.
    for m in reversed(msgs):
        if m.get("role") == "system":
            continue
        if m.get("role") != "user":
            return False
        return any(b.startswith("CRITICAL: Respond with TEXT ONLY") for b in _blocks(m))
    return False


def _newest_is_tool_result(msgs):
    """Whether the conversation's newest message is a tool result awaiting a reply."""
    if not msgs:
        return False
    content = msgs[-1].get("content")
    blocks = content if isinstance(content, list) else []
    return any(
        isinstance(b, dict) and b.get("type") == "tool_result" for b in blocks
    )


def _reduce_tool_name(req):
    """The advertised name of the reduction tool in this request, if it is offered.

    Read from the request rather than written down here: the gateway authorises one exact
    string, and a fake that guessed it would produce a call the gateway declines to act
    on while every visible signal says the tool was used.
    """
    for tool in req.get("tools") or []:
        name = tool.get("name", "")
        if name.endswith("ctx_reduce"):
            return name
    return None


def _file_requested(msgs):
    """The path the newest message asks to have read, if it asks for one.

    Answered only when the request is the newest thing in the conversation: once the file
    has been read its own text is in the transcript, and matching that would make the fake
    ask for the same file forever.
    """
    if not msgs:
        return None
    last = msgs[-1]
    if last.get("role") != "user":
        return None
    content = last.get("content")
    blocks = content if isinstance(content, list) else [{"type": "text", "text": content}]
    for block in blocks:
        if not isinstance(block, dict) or block.get("type") != "text":
            continue
        match = re.search(r"Read (/\S+) in full", str(block.get("text", "")))
        if match:
            return match.group(1)
    return None


def _reply_for(msgs):
    if _looks_like_compaction(msgs):
        return ("<summary>\nThe conversation so far covered the fake drive: files were read "
                "and summarised, and notes were taken.\n</summary>")
    return "ack"


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8899
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    open(LOG, "w").close()
    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()
