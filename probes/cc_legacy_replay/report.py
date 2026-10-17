"""Pure analysis for the legacy full-array replay probe.

Nothing in here starts a process or opens a socket. It turns what a replay
observed -- the bodies Claude Code sent, the bodies the gateway forwarded, the
gateway's decision rows and its `proxy.status` reply -- into a report made only
of counts, fixed labels and checksums, and it compares two such reports.

The report must never carry conversation content. Every value placed in it is a
number, a boolean, a label from a fixed vocabulary, a sanitized reason class, or
a truncated SHA-256. `assert_content_free` checks the finished report against
the bodies it was built from, so a future field that leaks text fails loudly.
"""

from __future__ import annotations

import collections
import hashlib
import json
import re

REPORT_SCHEMA = 1

# Decision-row outcome labels the production gateway (564b907) writes, plus the
# label this probe uses when a turn left no row at all.
OUTCOMES = ("rewritten", "passthrough", "unavailable", "raw_only_fence", "peer_refused",
            "not_compactable")
NO_ROW = "no_decision_row"

# The gateway runs its outbound validator at two sites and fences a failing
# rewrite with a reason starting with the site's name: right after MC's array is
# encoded (thalamus-module subc_transform.rs, "post-encode outbound gate") and
# after guidance is appended (thalamus-core proxy.rs, "final outbound gate after
# guidance"). Both refuse the turn.
GATEWAY_VALIDATOR_SITES = ("post-encode outbound gate", "final outbound gate after guidance")

# The validator's own error wording (thalamus-core outbound.rs), mapped onto the
# same fixed classes the probe-side port below reports.
GATEWAY_VALIDATOR_CLASSES = (
    ("is not valid JSON", "not_json"),
    ("has no messages array", "no_messages_array"),
    ("has an empty messages array", "empty_messages"),
    ("messages[0].role == system", "first_message_system"),
    ("has no string role", "message_without_role"),
    ("has unsupported role", "unsupported_role"),
    ("system is followed by", "system_not_followed_by_assistant"),
    ("adjacent assistant messages", "merged_reasoning_turns"),
    ("which no tool_use in", "orphan_tool_result"),
    ("which the next message does not answer", "unanswered_tool_use"),
    ("cache_control markers exceed", "cache_markers_over_4"),
)

# An MC Error frame reaches the decision row as "transform error: <code> — <msg>"
# (thalamus-module subc_transform.rs). Only the code is kept.
MC_ERROR_REASON = re.compile(r"^transform error: ([A-Za-z0-9_.-]{1,100})")
# A peer refusal row carries MC's user-facing message, never its code. Exactly one
# code maps to a peer refusal in this gateway build, so it is named here.
PEER_REFUSED_CODE = "protected_tool_results_over_limit"

TOKEN = re.compile(r"[A-Za-z0-9_.-]{1,100}")


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def short(data: bytes) -> str:
    """A 16-hex-digit checksum: enough to join and compare, never to recover text."""
    return digest(data)[:16]


def reason_class(reason):
    """Reduce a free-text degrade reason to a stable, content-free class.

    Reasons carry the step reached before a colon ("decode: ...", "lineage: ...")
    and sometimes provider or store detail after it, which may quote request text.
    Only the leading phrase survives, with digits folded so a deadline in
    milliseconds does not split one cause into many classes.
    """
    if reason is None:
        return None
    if MC_ERROR_REASON.match(reason):
        return "transform error"
    head = reason.split(":", 1)[0].split(" \u2014 ", 1)[0].strip().lower()
    head = re.sub(r"\d+", "N", head)
    if re.fullmatch(r"[a-zN_ .()-]{1,80}", head or "-"):
        return head
    return "non-token-reason"


def gateway_validator_failure(reason):
    """(site, class) when a reason is one of the gateway's outbound-gate fences."""
    for site in GATEWAY_VALIDATOR_SITES:
        if (reason or "").startswith(site + ":"):
            detail = reason[len(site) + 1:]
            for needle, klass in GATEWAY_VALIDATOR_CLASSES:
                if needle in detail:
                    return site, klass
            return site, "unclassified"
    return None


def mc_error_code(reason):
    match = MC_ERROR_REASON.match(reason or "")
    return match.group(1) if match else None


def safe_error_type(body: bytes):
    """The error `type` (or `code`) token of a JSON error body, never its message."""
    try:
        obj = json.loads(body)
        value = obj.get("error", {})
        value = value.get("code") or value.get("type") if isinstance(value, dict) else None
        value = value or obj.get("code") or "unknown"
    except (ValueError, AttributeError):
        return "non-json"
    return value if TOKEN.fullmatch(str(value)) else "non-token-code"


# ---------------------------------------------------------------------------
# Byte-exact JSON spans. json.loads loses the wire spelling (escapes, key order,
# number forms); comparing signed thinking blocks and cache prefixes needs it.


class Span:
    def __init__(self, text, start, end, value, children=None):
        self.text, self.start, self.end, self.value = text, start, end, value
        self.children = children

    def raw(self) -> bytes:
        return self.text[self.start:self.end].encode()


def parse_spans(raw: bytes) -> Span:
    text = raw.decode()
    decoder = json.JSONDecoder()

    def skip(pos):
        while text[pos].isspace():
            pos += 1
        return pos

    def parse(pos):
        pos = skip(pos)
        start = pos
        if text[pos] == "{":
            children = {}
            pos = skip(pos + 1)
            if text[pos] == "}":
                return Span(text, start, pos + 1, {}, children), pos + 1
            while True:
                key, pos = decoder.raw_decode(text, skip(pos))
                pos = skip(pos)
                if text[pos] != ":":
                    raise ValueError("expected ':' at %d" % pos)
                child, pos = parse(pos + 1)
                children[key] = child
                pos = skip(pos)
                if text[pos] == ",":
                    pos += 1
                    continue
                if text[pos] != "}":
                    raise ValueError("expected '}' at %d" % pos)
                pos += 1
                break
            return Span(text, start, pos, {k: v.value for k, v in children.items()}, children), pos
        if text[pos] == "[":
            items = []
            pos = skip(pos + 1)
            if text[pos] == "]":
                return Span(text, start, pos + 1, [], items), pos + 1
            while True:
                child, pos = parse(pos)
                items.append(child)
                pos = skip(pos)
                if text[pos] == ",":
                    pos += 1
                    continue
                if text[pos] != "]":
                    raise ValueError("expected ']' at %d" % pos)
                pos += 1
                break
            return Span(text, start, pos, [v.value for v in items], items), pos
        value, pos = decoder.raw_decode(text, pos)
        return Span(text, start, pos, value), pos

    span, end = parse(0)
    if text[end:].strip():
        raise ValueError("trailing data after JSON value")
    return span


def _children(span, key):
    if span is None or not isinstance(span.children, dict):
        return None
    return span.children.get(key)


def message_spans(root):
    messages = _children(root, "messages")
    return list(messages.children) if messages is not None and isinstance(messages.children, list) else []


def signed_blocks(root):
    """Raw bytes of every thinking / redacted_thinking block, by kind, in order."""
    found = {"thinking": [], "redacted_thinking": []}
    for message in message_spans(root):
        content = _children(message, "content")
        if content is None or not isinstance(content.children, list):
            continue
        for block in content.children:
            if isinstance(block.value, dict) and block.value.get("type") in found:
                found[block.value["type"]].append(block.raw())
    return found


def signed_fidelity(source, forwarded):
    """Count forwarded signed blocks with a byte-identical source block.

    Matching is a multiset: each source block can vouch for one forwarded block,
    so a block duplicated by a rewrite does not ride on a single original.
    """
    counts = {}
    for kind, blocks in forwarded.items():
        pool = collections.Counter(source.get(kind, []))
        matches = 0
        for block in blocks:
            if pool[block] > 0:
                pool[block] -= 1
                matches += 1
        counts[kind] = {"forwarded": len(blocks), "byte_identical": matches,
                        "mismatches": len(blocks) - matches}
    return counts


# ---------------------------------------------------------------------------
# Probe-side outbound validator: an independent port of the production gateway's
# final gate (thalamus-core outbound.rs validate_anthropic_outbound). The gateway
# fences a rewrite that fails its own gate, so a forwarded body failing here means
# either the gate was bypassed or a raw body itself was invalid.


def _block_markers(block):
    if not isinstance(block, dict):
        return 0
    return int("cache_control" in block) + _content_markers(block.get("content"))


def _content_markers(content):
    if isinstance(content, list):
        return sum(_block_markers(block) for block in content)
    if isinstance(content, dict):
        return _block_markers(content)
    return 0


def cache_marker_count(body):
    system = _content_markers(body.get("system"))
    tools = sum(_block_markers(t) for t in body.get("tools") or [] if isinstance(body.get("tools"), list))
    messages = body.get("messages") if isinstance(body.get("messages"), list) else []
    return system + tools + sum(_content_markers(m.get("content")) for m in messages if isinstance(m, dict))


def _ids(message, kind, field):
    content = message.get("content") if isinstance(message, dict) else None
    if not isinstance(content, list):
        return []
    return [b.get(field) for b in content
            if isinstance(b, dict) and b.get("type") == kind and isinstance(b.get(field), str)]


def validate_outbound(raw: bytes):
    """None when the body passes, else a fixed failure class (never request text)."""
    try:
        body = json.loads(raw)
    except ValueError:
        return "not_json"
    messages = body.get("messages") if isinstance(body, dict) else None
    if not isinstance(messages, list):
        return "no_messages_array"
    if not messages:
        return "empty_messages"
    roles = [m.get("role") if isinstance(m, dict) else None for m in messages]
    if roles[0] == "system":
        return "first_message_system"
    for index, role in enumerate(roles):
        if not isinstance(role, str):
            return "message_without_role"
        if role not in ("user", "assistant", "system"):
            return "unsupported_role"
        if role == "system" and index + 1 < len(roles) and roles[index + 1] != "assistant":
            return "system_not_followed_by_assistant"
    run_start, run_reasoning = 0, 0
    for index, message in enumerate(messages):
        if roles[index] != "assistant":
            run_start = index + 1
            continue
        if index == run_start:
            run_reasoning = 0
        content = message.get("content")
        if isinstance(content, list):
            run_reasoning += sum(1 for b in content if isinstance(b, dict)
                                 and b.get("type") in ("thinking", "redacted_thinking"))
        if run_reasoning > 1 and index > run_start:
            return "merged_reasoning_turns"
    invoked = {i for m in messages for i in _ids(m, "tool_use", "id")}
    for index, message in enumerate(messages):
        if any(i not in invoked for i in _ids(message, "tool_result", "tool_use_id")):
            return "orphan_tool_result"
        called = _ids(message, "tool_use", "id")
        if called:
            answered = set(_ids(messages[index + 1], "tool_result", "tool_use_id")) if index + 1 < len(messages) else set()
            if any(c not in answered for c in called):
                return "unanswered_tool_use"
    if cache_marker_count(body) > 4:
        return "cache_markers_over_4"
    return None


# ---------------------------------------------------------------------------
# Prefix stability. Anthropic caches tools, then system, then messages, whatever
# the envelope's key order, so the forwarded prefix is compared in that order with
# each value's exact wire spelling.


def unmarked(span) -> bytes:
    """A value's wire bytes with every `cache_control` member removed.

    Claude Code moves its message breakpoint to the newest message each turn and
    the gateway re-plans breakpoints, so the previous turn's last block loses its
    marker. The provider's cached prefix is the content, not where breakpoints sit,
    so markers are taken out before comparing; everything else keeps its exact
    spelling. Objects and arrays are rebuilt from their children's raw bytes with
    compact separators, the same way on both sides of a comparison.
    """
    if isinstance(span.children, dict):
        if not _has_marker(span):
            return span.raw()
        parts = [json.dumps(key, ensure_ascii=False).encode() + b":" + unmarked(child)
                 for key, child in span.children.items() if key != "cache_control"]
        return b"{" + b",".join(parts) + b"}"
    if isinstance(span.children, list):
        if not _has_marker(span):
            return span.raw()
        return b"[" + b",".join(unmarked(child) for child in span.children) + b"]"
    return span.raw()


def _has_marker(span):
    return b'"cache_control"' in span.raw()


def field_checksums(raw: bytes):
    """Top-level request fields -> short checksum of their exact bytes."""
    root = parse_spans(raw)
    return {key: short(child.raw()) for key, child in (root.children or {}).items()}


def system_blocks(raw: bytes, source: bytes):
    """Describe each forwarded top-level system block without its text.

    `origin` is `source:K` when the block is byte-identical (cache markers aside)
    to the harness's own block K; `source_reencoded:K` when it is the same JSON
    value as block K spelled differently (key order, escapes); and `added`
    otherwise: material the gateway or MC put there, such as guidance, or a
    harness block whose content they changed. With length and checksum, that is
    enough to say which block two builds disagree on.
    """
    def blocks(data):
        system = _children(parse_spans(data), "system")
        if system is None or not isinstance(system.children, list):
            return []
        return [unmarked(block) for block in system.children]
    original = blocks(source)
    values = [json.loads(block) for block in original]
    out = []
    for block in blocks(raw):
        if block in original:
            origin = "source:%d" % original.index(block)
        elif json.loads(block) in values:
            origin = "source_reencoded:%d" % values.index(json.loads(block))
        else:
            origin = "added"
        out.append({"origin": origin, "bytes": len(block), "sha": short(block)})
    return out


def prefix_view(raw: bytes):
    root = parse_spans(raw)
    tools = _children(root, "tools")
    system = _children(root, "system")
    return {
        "tools": digest(unmarked(tools)) if tools is not None else None,
        "system": digest(unmarked(system)) if system is not None else None,
        "messages": [digest(unmarked(m)) for m in message_spans(root)],
    }


def retained(old, new):
    count = 0
    for a, b in zip(old, new):
        if a != b:
            break
        count += 1
    return count


def classify_transition(prev, cur):
    """Say whether the forwarded prefix held from one forwarded turn to the next.

    `prev` and `cur` are per-turn dicts with `source` and `forwarded` prefix views
    and the decision `outcome`. A shrink is any loss of previously forwarded
    prefix: tools or system bytes changing, or a leading message no longer
    byte-identical. A shrink is explained when the harness's own request changed
    the same way, or when the transform removed more history than it had on the
    previous turn (a fold or a ctx_reduce drop), or when the turn changed between
    rewritten and raw forwarding. Anything else is unexplained: the gateway
    changed bytes the provider had cached, with no cause this probe can see.
    """
    fp, fc = prev["forwarded"], cur["forwarded"]
    sp, sc = prev["source"], cur["source"]
    head_same = fp["tools"] == fc["tools"] and fp["system"] == fc["system"]
    kept = retained(fp["messages"], fc["messages"])
    if head_same and kept == len(fp["messages"]):
        return "stable", None
    source_head_same = sp["tools"] == sc["tools"] and sp["system"] == sc["system"]
    if not source_head_same:
        return "shrink", "harness_system_or_tools_changed"
    if retained(sp["messages"], sc["messages"]) < len(sp["messages"]):
        return "shrink", "harness_history_changed"
    removed_prev = len(sp["messages"]) - len(fp["messages"])
    removed_cur = len(sc["messages"]) - len(fc["messages"])
    if cur["outcome"] == "rewritten" and removed_cur > removed_prev:
        return "shrink", "transform_removed_history"
    if (prev["outcome"] == "rewritten") != (cur["outcome"] == "rewritten"):
        return "shrink", "rewrite_raw_transition"
    return "shrink", None


def prefix_stability(turns):
    """Per session, per lineage (session plus subagent id, with unplanned side
    requests in a stream of their own), transitions between
    consecutive FORWARDED turns. Refused turns never reached the provider and so
    cannot move its cache; they are skipped, not counted as breaks."""
    sessions = collections.OrderedDict()
    last = {}
    for turn in turns:
        if not turn.get("forwarded_view"):
            continue
        # A forwarded turn the gateway did not plan (no decision row) is a side
        # request -- a title or one-message probe with its own system and tools --
        # and keeps its own stream so it cannot read as a break in the conversation.
        key = (turn["session"], turn.get("agent"), turn["outcome"] == NO_ROW)
        entry = sessions.setdefault(turn["session"], {
            "lineages": 0, "transitions": 0, "stable": 0,
            "shrinks_explained": {}, "shrinks_unexplained": 0})
        view = {"source": turn["source_view"], "forwarded": turn["forwarded_view"],
                "outcome": turn["outcome"]}
        if key not in last:
            entry["lineages"] += 1
        else:
            kind, why = classify_transition(last[key], view)
            entry["transitions"] += 1
            if kind == "stable":
                entry["stable"] += 1
            elif why is None:
                entry["shrinks_unexplained"] += 1
            else:
                entry["shrinks_explained"][why] = entry["shrinks_explained"].get(why, 0) + 1
        last[key] = view
    totals = {"sessions": len(sessions), "transitions": 0, "stable": 0,
              "shrinks_explained": 0, "shrinks_unexplained": 0,
              "sessions_with_unexplained_shrink": 0}
    for entry in sessions.values():
        totals["transitions"] += entry["transitions"]
        totals["stable"] += entry["stable"]
        totals["shrinks_explained"] += sum(entry["shrinks_explained"].values())
        totals["shrinks_unexplained"] += entry["shrinks_unexplained"]
        totals["sessions_with_unexplained_shrink"] += int(entry["shrinks_unexplained"] > 0)
    return {"totals": totals, "sessions": dict(sessions)}


# ---------------------------------------------------------------------------
# Gateway surfaces: the per-launch decision log and `proxy.status`.


def parse_decision_rows(text: str):
    """JSONL decision rows -> (rows, malformed_line_count). Only the fields the
    report uses are kept, so a row's free text cannot travel further than here."""
    rows, malformed = [], 0
    for line in text.splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
            rows.append({"exchange_id": int(row["exchange_id"]),
                         "outcome": str(row["outcome"]),
                         "reason": row.get("reason"),
                         "agent_class": row.get("agent_class"),
                         "nmsgs": row.get("nmsgs")})
        except (ValueError, KeyError, TypeError):
            malformed += 1
    return rows, malformed


# Every proxy.status counter the report reads. A missing one is reported as
# absent rather than as zero: a renamed counter read with a default would keep
# certifying health about a field nobody publishes.
STATUS_FIELDS = {
    "turns_observed": ("transform", "turns_observed"),
    "rewritten": ("transform", "rewritten"),
    "passthrough": ("transform", "passthrough"),
    "unavailable": ("transform", "unavailable"),
    "raw_only_fence": ("transform", "raw_only_fence"),
    "peer_refused": ("transform", "peer_refused"),
    "refusals": ("transform", "refusals"),
    "raw_retries": ("transform", "raw_retries"),
    "ctx_reduce_armed": ("ctx_reduce", "armed"),
    "ctx_reduce_tool_unauthorized": ("ctx_reduce", "tool_unauthorized"),
    "ctx_reduce_tool_refused_now": ("ctx_reduce", "tool_refused_now"),
    "ctx_reduce_intercepted": ("ctx_reduce", "intercepted"),
    "ctx_reduce_parse_failed": ("ctx_reduce", "parse_failed"),
    "attach_epoch_check": ("attach_epoch_check", "status"),
    "attach_epoch_rechecks": ("attach_epoch_check", "rechecks"),
    "guidance_smoke_enabled": ("guidance_smoke", "enabled"),
    "transform_installed": ("transform_installed",),
    "failure_count": ("current_boot", "failure_count"),
    "decision_log_dropped_rows": ("decision_log_dropped_rows",),
    "decision_log_write_failures": ("decision_log_write_failures",),
}


def status_value(status, path):
    value = status
    for key in path:
        if not isinstance(value, dict) or key not in value:
            return None, False
        value = value[key]
    return value, True


def parse_status(status):
    """Select the content-free counters from a proxy.status reply."""
    picked, absent = {}, []
    for name, path in STATUS_FIELDS.items():
        value, present = status_value(status or {}, path)
        if not present:
            absent.append(name)
            picked[name] = None
            continue
        if isinstance(value, bool) or isinstance(value, int) or value is None:
            picked[name] = value
        else:
            text = str(value)
            picked[name] = text if TOKEN.fullmatch(text) else "non-token-value"
    picked["absent_fields"] = absent
    return picked


# ---------------------------------------------------------------------------
# The report.


def _bump(table, key, by=1):
    table[key] = table.get(key, 0) + by


def build_report(turns, status, startup_status, rows, malformed_rows, inputs):
    """Assemble the content-free report.

    `turns` are the probe's per-turn records in send order; turn i was the
    gateway's exchange i, which the caller has already checked against the
    gateway's own request captures. `rows` are parsed decision rows.
    """
    by_exchange = {}
    duplicate_rows = 0
    for row in rows:
        if row["exchange_id"] in by_exchange:
            duplicate_rows += 1
        by_exchange[row["exchange_id"]] = row
    outcomes, refused_reasons, degrade_reasons, mc_codes = {}, {}, {}, {}
    validator = {"gateway_fenced": 0, "gateway_fenced_by_site": {}, "gateway_failure_classes": {},
                 "probe_failures": 0, "probe_failure_classes": {}}
    signed = {"forwarded": 0, "byte_identical": 0, "mismatches": 0, "by_kind": {}}
    counts = {"sent": len(turns), "forwarded": 0, "refused": 0, "refused_before_planning": 0,
              "forwarded_byte_identical_to_source": 0, "gateway_status": {},
              "refused_error_types": {}}
    per_turn = []
    for turn in turns:
        row = by_exchange.get(turn["index"])
        outcome = row["outcome"] if row else NO_ROW
        turn["outcome"] = outcome
        reason = row.get("reason") if row else None
        klass = reason_class(reason)
        code = mc_error_code(reason)
        if outcome == "peer_refused":
            code = PEER_REFUSED_CODE
        _bump(outcomes, outcome)
        if klass is not None:
            _bump(degrade_reasons, "%s: %s" % (outcome, klass))
        gate = gateway_validator_failure(reason)
        if gate:
            validator["gateway_fenced"] += 1
            _bump(validator["gateway_fenced_by_site"], gate[0])
            _bump(validator["gateway_failure_classes"], gate[1])
        if code:
            _bump(mc_codes, code)
        _bump(counts["gateway_status"], str(turn["status"]))
        if turn["forwarded"]:
            counts["forwarded"] += 1
            counts["forwarded_byte_identical_to_source"] += int(turn["identical"])
            if turn["validator"]:
                validator["probe_failures"] += 1
                _bump(validator["probe_failure_classes"], turn["validator"])
            for kind, c in turn["signed"].items():
                bucket = signed["by_kind"].setdefault(kind, {"forwarded": 0, "byte_identical": 0, "mismatches": 0})
                for field in ("forwarded", "byte_identical", "mismatches"):
                    bucket[field] += c[field]
                    signed[field] += c[field]
        else:
            counts["refused"] += 1
            counts["refused_before_planning"] += int(row is None)
            _bump(refused_reasons, "%s: %s" % (outcome, klass or "none"))
            _bump(counts["refused_error_types"], turn.get("error_type") or "none")
        per_turn.append({"turn": turn["index"], "session": turn["session"], "agent": turn.get("agent"),
                         "outcome": outcome, "reason_class": klass, "mc_error_code": code,
                         "status": turn["status"], "forwarded": turn["forwarded"],
                         "source_sha": turn["source_sha"], "forwarded_sha": turn.get("forwarded_sha"),
                         "source_messages": turn["source_messages"],
                         "forwarded_messages": turn.get("forwarded_messages"),
                         "forwarded_fields": turn.get("forwarded_fields"),
                         "forwarded_system_blocks": turn.get("forwarded_system_blocks")})
    st = parse_status(status)
    start = parse_status(startup_status)
    report = {
        "schema": REPORT_SCHEMA,
        "inputs": inputs,
        "turns": {
            **counts,
            "observed_by_gateway": st["turns_observed"],
            "rewritten": outcomes.get("rewritten", 0),
            "passed_raw": outcomes.get("passthrough", 0),
            "outcomes": outcomes,
            "refused_reasons": refused_reasons,
            "degrade_reasons": degrade_reasons,
            "decision_rows": len(rows),
            "decision_rows_malformed": malformed_rows,
            "decision_rows_duplicate": duplicate_rows,
            "decision_rows_unjoined": len(set(by_exchange) - {t["index"] for t in turns}),
        },
        "outbound_validator": validator,
        "ctx_reduce": {"armed": st["ctx_reduce_armed"], "unauthorized": st["ctx_reduce_tool_unauthorized"],
                       "refused_now": st["ctx_reduce_tool_refused_now"],
                       "intercepted": st["ctx_reduce_intercepted"],
                       "parse_failed": st["ctx_reduce_parse_failed"]},
        "mc": {"epoch_check_startup": start["attach_epoch_check"],
               "epoch_check_final": st["attach_epoch_check"],
               "epoch_rechecks": st["attach_epoch_rechecks"],
               "guidance_smoke_enabled": st["guidance_smoke_enabled"],
               "transform_installed": st["transform_installed"],
               "error_codes": mc_codes},
        "signed_thinking": signed,
        "prefix_stability": prefix_stability(turns),
        "gateway_counters": {k: st[k] for k in ("rewritten", "passthrough", "unavailable", "raw_only_fence",
                                                "peer_refused", "refusals", "raw_retries", "failure_count",
                                                "decision_log_dropped_rows", "decision_log_write_failures")},
        "status_absent_fields": st["absent_fields"],
        "per_turn": per_turn,
    }
    report["health"] = health(report)
    return report


def health(report):
    """Named problems in one report, each a fixed label. Empty means nothing seen."""
    problems = []
    t = report["turns"]
    if t["refused"]:
        problems.append("refused_turns")
    # A forwarded turn without a row is a side request the gateway did not plan
    # (a title request, a one-message probe) and is not a problem by itself. Rows
    # missing for turns the gateway says it planned are.
    if t["observed_by_gateway"] is not None and t["decision_rows"] < t["observed_by_gateway"] - \
            t.get("refused_before_planning", 0):
        problems.append("decision_rows_missing")
    if report["outbound_validator"]["gateway_fenced"] or report["outbound_validator"]["probe_failures"]:
        problems.append("outbound_validator_failures")
    if report["ctx_reduce"]["unauthorized"]:
        problems.append("ctx_reduce_unauthorized")
    if report["mc"]["epoch_check_final"] != "ok":
        problems.append("mc_epoch_check_not_ok")
    if report["mc"]["error_codes"]:
        problems.append("mc_error_codes")
    if report["signed_thinking"]["mismatches"]:
        problems.append("signed_thinking_mismatch")
    if report["prefix_stability"]["totals"]["shrinks_unexplained"]:
        problems.append("unexplained_prefix_shrink")
    if report["status_absent_fields"]:
        problems.append("proxy_status_fields_absent")
    return problems


# ---------------------------------------------------------------------------
# Comparing two reports.

# Leaves where a larger candidate value is worse. Anything else that changed is
# listed as a difference without a verdict.
WORSE_WHEN_HIGHER = (
    "turns.refused", "turns.decision_rows_malformed", "outbound_validator.gateway_fenced",
    "outbound_validator.probe_failures", "ctx_reduce.unauthorized", "ctx_reduce.refused_now",
    "signed_thinking.mismatches", "prefix_stability.totals.shrinks_unexplained",
    "prefix_stability.totals.sessions_with_unexplained_shrink", "gateway_counters.unavailable",
    "gateway_counters.raw_only_fence", "gateway_counters.peer_refused", "gateway_counters.refusals",
    "gateway_counters.raw_retries", "gateway_counters.failure_count",
)
WORSE_WHEN_LOWER = ("turns.forwarded", "signed_thinking.byte_identical", "prefix_stability.totals.stable")


def flatten(value, prefix=""):
    out = {}
    if isinstance(value, dict):
        for key, child in value.items():
            out.update(flatten(child, "%s.%s" % (prefix, key) if prefix else str(key)))
    else:
        out[prefix] = value
    return out


def diff_reports(baseline, candidate):
    """What changed from baseline to candidate on the same captures.

    The inputs block and per-turn list are compared separately: the inputs say
    whether the two runs are comparable at all (same captures, same gateway), and
    the per-turn list names exactly which turns changed outcome or forwarded bytes.
    """
    notes = []
    bi, ci = baseline.get("inputs", {}), candidate.get("inputs", {})
    for key in ("captures_sha256", "gateway_sha256", "daemon_sha256"):
        if bi.get(key) != ci.get(key):
            notes.append("inputs_differ:" + key)
    # Arms are expected to differ in their MC binary and may differ in store; say
    # which, so a reader does not attribute a store difference to the binary.
    arm_inputs_differ = [key for key in ("mc", "context_store", "context_limit_tokens")
                         if bi.get(key) != ci.get(key)]
    skip = ("inputs", "per_turn", "health")
    flat_b = flatten({k: v for k, v in baseline.items() if k not in skip})
    flat_c = flatten({k: v for k, v in candidate.items() if k not in skip})
    changed, regressions, improvements = [], [], []
    for key in sorted(set(flat_b) | set(flat_c)):
        b, c = flat_b.get(key), flat_c.get(key)
        if b == c:
            continue
        changed.append({"field": key, "baseline": b, "candidate": c})
        if isinstance(b, (int, float)) or isinstance(c, (int, float)):
            bn = b if isinstance(b, (int, float)) and not isinstance(b, bool) else 0
            cn = c if isinstance(c, (int, float)) and not isinstance(c, bool) else 0
            if key in WORSE_WHEN_HIGHER or key.startswith("mc.error_codes."):
                (regressions if cn > bn else improvements).append(key)
            elif key in WORSE_WHEN_LOWER:
                (regressions if cn < bn else improvements).append(key)
    if baseline.get("mc", {}).get("epoch_check_final") == "ok" and \
            candidate.get("mc", {}).get("epoch_check_final") != "ok":
        regressions.append("mc.epoch_check_final")
    turns_b = {t["turn"]: t for t in baseline.get("per_turn", [])}
    turns_c = {t["turn"]: t for t in candidate.get("per_turn", [])}
    outcome_changes, forwarded_bytes_differ, differing_fields, system_blocks_differ = [], 0, {}, {}
    for index in sorted(set(turns_b) | set(turns_c)):
        tb, tc = turns_b.get(index, {}), turns_c.get(index, {})
        if tb.get("outcome") != tc.get("outcome") or tb.get("forwarded") != tc.get("forwarded"):
            outcome_changes.append({"turn": index, "session": tc.get("session") or tb.get("session"),
                                    "baseline": tb.get("outcome"), "candidate": tc.get("outcome"),
                                    "baseline_reason_class": tb.get("reason_class"),
                                    "candidate_reason_class": tc.get("reason_class")})
        if tb.get("forwarded_sha") != tc.get("forwarded_sha"):
            forwarded_bytes_differ += 1
            fb, fc = tb.get("forwarded_fields") or {}, tc.get("forwarded_fields") or {}
            for field in sorted(set(fb) | set(fc)):
                if fb.get(field) != fc.get(field):
                    _bump(differing_fields, field)
            _system_block_differences(tb.get("forwarded_system_blocks") or [],
                                      tc.get("forwarded_system_blocks") or [], system_blocks_differ)
    new_problems = sorted(set(candidate.get("health", [])) - set(baseline.get("health", [])))
    return {"comparable": not notes, "notes": notes, "arm_inputs_differ": arm_inputs_differ,
            "verdict": "regression" if regressions or new_problems else (
                "changed" if changed or outcome_changes or forwarded_bytes_differ else "identical"),
            "regressions": regressions, "improvements": improvements,
            "new_problems": new_problems,
            "resolved_problems": sorted(set(baseline.get("health", [])) - set(candidate.get("health", []))),
            "changed": changed, "turn_outcome_changes": outcome_changes,
            "turns_with_different_forwarded_bytes": forwarded_bytes_differ,
            "forwarded_fields_differing": differing_fields,
            "system_blocks_differing": _finish_block_differences(system_blocks_differ)}


def _system_block_differences(baseline, candidate, table):
    """Accumulate, per system block index, how the two builds' blocks differ."""
    for index in range(max(len(baseline), len(candidate))):
        b = baseline[index] if index < len(baseline) else None
        c = candidate[index] if index < len(candidate) else None
        if b == c:
            continue
        entry = table.setdefault(index, {"turns": 0, "baseline": {}, "candidate": {}})
        entry["turns"] += 1
        for side, block in (("baseline", b), ("candidate", c)):
            key = "absent" if block is None else "%s bytes:%d sha:%s" % (block["origin"], block["bytes"], block["sha"])
            _bump(entry[side], key)


def _finish_block_differences(table):
    """Index-ordered list; each side lists its distinct block forms with turn counts."""
    return [{"index": index, **table[index]} for index in sorted(table)]


# ---------------------------------------------------------------------------
# The content guard.


def _strings(value):
    if isinstance(value, dict):
        for key, child in value.items():
            yield str(key)
            yield from _strings(child)
    elif isinstance(value, list):
        for child in value:
            yield from _strings(child)
    elif isinstance(value, str):
        yield value


def _values(value):
    if isinstance(value, dict):
        for child in value.values():
            yield from _values(child)
    elif isinstance(value, list):
        for child in value:
            yield from _values(child)
    elif isinstance(value, str):
        yield value


def _body_strings(value, out):
    if isinstance(value, dict):
        for child in value.values():
            _body_strings(child, out)
    elif isinstance(value, list):
        for child in value:
            _body_strings(child, out)
    elif isinstance(value, str) and len(value) >= 12:
        out.add(value)


# Every string in a report must look like a label or a checksum: short, one
# line, no quotes, slashes or braces. A field that started carrying request text
# would fail this before anything else.
SAFE_STRING = re.compile(r"[A-Za-z0-9_ .:()\-]{0,120}")
HEX = re.compile(r"[0-9a-f]{16,64}")


# Fixed labels this module writes as values.
VOCABULARY = set(OUTCOMES) | {NO_ROW, PEER_REFUSED_CODE} | {
    "harness_system_or_tools_changed", "harness_history_changed", "transform_removed_history",
    "rewrite_raw_transition", "refused_turns", "decision_rows_missing", "decision_rows_not_joinable",
    "outbound_validator_failures", "unclassified", "unsupported_role", "empty_messages", "not_json",
    "ctx_reduce_unauthorized", "mc_epoch_check_not_ok", "mc_error_codes", "signed_thinking_mismatch",
    "unexplained_prefix_shrink", "proxy_status_fields_absent", "first_message_system",
    "system_not_followed_by_assistant", "merged_reasoning_turns", "orphan_tool_result",
    "unanswered_tool_use", "cache_markers_over_4", "message_without_role", "no_messages_array"}


def _gateway_labels(report):
    """Labels derived from the gateway's own reason phrases and MC error codes.

    They are written by gateway and MC code, not taken from request bodies, but a
    conversation about this very gateway can quote them, so the substring check
    below must not count them as leaks.
    """
    labels = set()
    for turn in report.get("per_turn", []):
        labels.update(v for v in (turn.get("reason_class"), turn.get("mc_error_code")) if v)
    turns = report.get("turns", {})
    for table in (turns.get("refused_reasons", {}), turns.get("degrade_reasons", {}),
                  report.get("mc", {}).get("error_codes", {})):
        labels.update(table)
    return labels


def assert_content_free(report, bodies):
    """Refuse a report that could carry conversation content.

    Two checks. Every string must match SAFE_STRING. And no string of twelve or
    more characters may occur inside any string value of the replayed bodies,
    except checksums, this module's fixed labels and gateway-derived labels (see
    `_gateway_labels`); shorter
    strings ("assistant", "ephemeral") are vocabulary shared with the labels.
    Session and agent ids come from headers and are hashed before they get here.
    """
    rendered = set(_strings(report))
    unsafe = [s for s in rendered if not SAFE_STRING.fullmatch(s)]
    if unsafe:
        raise AssertionError("report carries %d string(s) outside the label alphabet" % len(unsafe))
    texts = set()
    for raw in bodies:
        try:
            _body_strings(json.loads(raw), texts)
        except ValueError:
            continue
    haystack = "\x00".join(texts)
    exempt = _gateway_labels(report) | VOCABULARY
    # Keys are the report's own schema; only values can carry something new.
    leaked = [s for s in set(_values(report))
              if len(s) >= 12 and s not in exempt and not HEX.fullmatch(s) and s in haystack]
    if leaked:
        raise AssertionError("report carries %d string(s) found in replayed bodies" % len(leaked))
