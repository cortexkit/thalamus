#!/usr/bin/env python3
"""Check Magic Context's `ccd/v1` session digest against real Claude Code bytes.

The digest joins the messages the gateway sends (each carrying a MID) to the records in
Claude Code's session file. Both sides implement it independently from one written spec
(magic-context `docs/architecture/cc-session-digest.md`). This probe implements it once
more, from the spec, and applies it to a real session file and the gateway's ingress
captures of the same session. It reports the pairs that align and, more usefully, each
wire message that finds no file record, with the reason visible in the block kinds.

The wire side here digests the Anthropic request messages as the gateway received them.
The module digests the CK form the gateway sends it, which is decoded from those same
messages, so a mismatch here is a mismatch there unless decoding changes a block's kind.

Usage:
    probes/ccd_fixture_check.py --vectors
    probes/ccd_fixture_check.py [--proposed] <session.jsonl> <NNN-req-body> [...]

Exit status: 0 when every non-system wire message of every capture aligns to a file
record, 1 when some do not (details printed), 2 on unusable input.
"""

import gzip
import hashlib
import json
import sys

VERSION = "ccd/v1"
MEDIA = {"image", "document", "file", "audio", "video"}
TRAILING = " \t\n\r\x0b\x0c"
REMINDER_OPEN = "<system-reminder>"
REMINDER_CLOSE = "</system-reminder>"


def canonical(role, blocks):
    return json.dumps([VERSION, role, blocks], ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )


def digest(role, blocks):
    return hashlib.sha256(canonical(role, blocks)).hexdigest()


def is_reminder(text):
    return text.startswith(REMINDER_OPEN) and text.rstrip(TRAILING).endswith(REMINDER_CLOSE)


def pairs(content):
    """Canonical [kind, value] pairs for one message's content, in order."""
    if isinstance(content, str):
        content = [{"type": "text", "text": content}]
    if not isinstance(content, list):
        return [["unknown", ""]]
    out = []
    for block in content:
        kind = block.get("type") if isinstance(block, dict) else None
        if kind == "text":
            text = block.get("text", "")
            if not isinstance(text, str):
                out.append(["unknown", "text"])
            elif not is_reminder(text):
                out.append(["text", text.rstrip(TRAILING)])
        elif kind == "tool_use":
            out.append(["tool_use", block.get("id", "")])
        elif kind == "tool_result":
            out.append(["tool_result", block.get("tool_use_id", "")])
        elif kind in ("thinking", "redacted_thinking"):
            continue
        elif kind in MEDIA:
            out.append(["media", kind])
        else:
            out.append(["unknown", kind if isinstance(kind, str) else ""])
    return out


def file_messages(path, merge_user_runs=False, include_meta=False):
    """The spec's deduped logical transcript: [(reader_ordinal, role, pairs, digest)].

    `merge_user_runs` and `include_meta` test a proposed change to the spec rather than
    the spec as written: Claude Code sends physically consecutive user records, including
    `isMeta` ones, as one wire user message with each record's blocks in order.
    """
    if merge_user_runs:
        return _merged_file_messages(path, include_meta)
    records = [json.loads(line) for line in open(path) if line.strip()]
    logical = []
    by_assistant_id = {}
    seen_user_keys = {}  # key -> segment first seen in
    segment = 0
    skip_next_user = False
    for rec in records:
        rtype = rec.get("type")
        if rtype == "system":
            if rec.get("subtype") == "compact_boundary":
                segment += 1
                skip_next_user = True
            else:
                skip_next_user = False
            continue
        if rtype not in ("user", "assistant"):
            skip_next_user = False
            continue
        msg = rec.get("message") or {}
        if msg.get("role") != rtype or rec.get("isSidechain") or rec.get("isMeta"):
            skip_next_user = False
            continue
        if rtype == "user" and skip_next_user:
            skip_next_user = False
            continue
        skip_next_user = False
        blocks = pairs(msg.get("content"))
        if rtype == "assistant" and msg.get("id"):
            mid = msg["id"]
            if mid in by_assistant_id:
                entry = logical[by_assistant_id[mid]]
                # Identical repeated content contributes once; distinct blocks append.
                for b in blocks:
                    if b not in entry["blocks"]:
                        entry["blocks"].append(b)
                continue
            by_assistant_id[mid] = len(logical)
            logical.append({"role": "assistant", "blocks": list(blocks)})
            continue
        if rtype == "user":
            ids = tuple(b[1] for b in blocks if b[0] == "tool_result")
            key = ("tr", ids) if ids else ("c", canonical("user", blocks))
            first = seen_user_keys.get(key)
            if first is not None and first != segment:
                continue  # a replay copy from an earlier compaction segment
            seen_user_keys.setdefault(key, segment)
        logical.append({"role": rtype, "blocks": list(blocks)})
    return [
        (i, m["role"], m["blocks"], digest(m["role"], m["blocks"])) for i, m in enumerate(logical)
    ]


def _merged_file_messages(path, include_meta):
    records = [json.loads(line) for line in open(path) if line.strip()]
    # First assemble wire-shaped messages in physical order within each segment: an
    # assistant provider message per `message.id`, and one user message per run of
    # consecutive user records. Deduplication of compaction replays happens afterwards,
    # on whole messages, so removing a replay copy can never join two runs that were
    # never adjacent.
    messages = []  # dicts: role, blocks, segment, key
    segment = 0
    skip_next_user = False
    last_assistant_id = None
    for rec in records:
        rtype = rec.get("type")
        if rtype == "system":
            if rec.get("subtype") == "compact_boundary":
                segment += 1
                skip_next_user = True
                last_assistant_id = None
                messages.append(None)  # a boundary ends any open run
            continue
        if rtype not in ("user", "assistant"):
            continue
        msg = rec.get("message") or {}
        if msg.get("role") != rtype or rec.get("isSidechain"):
            continue
        if rec.get("isMeta") and not include_meta:
            continue
        if rtype == "user" and skip_next_user:
            skip_next_user = False
            messages.append(None)
            continue
        skip_next_user = False
        blocks = pairs(msg.get("content"))
        prev = messages[-1] if messages else None
        if rtype == "assistant":
            aid = msg.get("id")
            if aid and prev and prev["role"] == "assistant" and aid == last_assistant_id:
                for b in blocks:
                    if b not in prev["blocks"]:
                        prev["blocks"].append(b)
                continue
            last_assistant_id = aid
            messages.append({"role": "assistant", "blocks": list(blocks), "segment": segment, "aid": aid})
            continue
        last_assistant_id = None
        if prev and prev["role"] == "user":
            prev["blocks"].extend(blocks)
            continue
        messages.append({"role": "user", "blocks": list(blocks), "segment": segment, "aid": None})
    logical = []
    first_assistant = {}
    seen_user = {}
    for m in messages:
        if m is None:
            continue
        if m["role"] == "assistant" and m["aid"]:
            # A provider id seen before is the same message: a replay adds nothing, and
            # any block the first occurrence lacks is appended to it, never dropped.
            first = first_assistant.get(m["aid"])
            if first is not None:
                for b in m["blocks"]:
                    if b not in first["blocks"]:
                        first["blocks"].append(b)
                continue
            first_assistant[m["aid"]] = m
        elif m["role"] == "user":
            ids = tuple(b[1] for b in m["blocks"] if b[0] == "tool_result")
            key = ("tr", ids) if ids else ("c", canonical("user", m["blocks"]))
            first = seen_user.get(key)
            if first is not None and first != m["segment"]:
                continue
            seen_user.setdefault(key, m["segment"])
        logical.append(m)
    return [
        (i, m["role"], m["blocks"], digest(m["role"], m["blocks"])) for i, m in enumerate(logical)
    ]


def read_body(path):
    raw = open(path, "rb").read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def wire_messages(path):
    body = read_body(path)
    out = []
    for index, m in enumerate(body.get("messages", [])):
        if m.get("role") == "system":
            continue
        blocks = pairs(m.get("content"))
        out.append((index, m["role"], blocks, digest(m["role"], blocks)))
    return out


def lcs(file_rows, wire_rows):
    """Order-preserving one-to-one matching by digest, earliest pairs on ties."""
    n, m = len(file_rows), len(wire_rows)
    best = [[0] * (m + 1) for _ in range(n + 1)]
    for i in range(n - 1, -1, -1):
        for j in range(m - 1, -1, -1):
            if file_rows[i][3] == wire_rows[j][3]:
                best[i][j] = 1 + best[i + 1][j + 1]
            else:
                best[i][j] = max(best[i + 1][j], best[i][j + 1])
    matched, i, j = [], 0, 0
    while i < n and j < m:
        if file_rows[i][3] == wire_rows[j][3] and best[i][j] == 1 + best[i + 1][j + 1]:
            matched.append((i, j))
            i, j = i + 1, j + 1
        elif best[i + 1][j] >= best[i][j + 1]:
            i += 1
        else:
            j += 1
    return matched


def show(blocks):
    return " ".join(k if k != "text" else f"text({len(v)}:{v[:28]!r})" for k, v in blocks)


VECTORS = [
    ("user", [["text", "Hello"]], "08b3448478c8028377bfb2a4fb58f33fe3a1731957a2262e23aef4ea196f5c70"),
    ("assistant", [["text", "Done"], ["tool_use", "toolu_1"]], "a92f85b2a72b9a5a9e53f0d75d82267d420469394367828dfa41fc6306b5c174"),
    ("user", [["tool_result", "toolu_1"]], "cc2705a34bd251ff52cb944b701ebf6d06205ccc43c39e3f9f02abb33be628fc"),
    ("user", [["media", "image"]], "aa19b0f8207d680c70e49e396705307b7109f7222d9559542a051f45b9412235"),
    ("user", [["text", "Hi"]], "e06f47e40dc691e4163cbd4d970a8741f57ed780ff2be419cbcada210b685e01"),
    ("user", [["text", ""]], "c0d5dd492db53f6b59e0a21542be69a2d51fd0f91c89ca863727d6b09d21a53d"),
    ("assistant", [["unknown", "future_kind"]], "04b1a7e42f156c8cc5d365a45a0e015758a2b65706a140d9b905f0e1402c9f4b"),
    ("user", [["text", "café"]], "0ba210da52029bd0e2b98c62eece8714084e5b93cb032996ba9393223d12908f"),
]


def main(argv):
    if argv[1:] == ["--vectors"]:
        bad = [(r, b) for r, b, h in VECTORS if digest(r, b) != h]
        # The reminder and trailing-whitespace rules are applied by `pairs`, so check them
        # through it rather than through pre-normalised pairs.
        extra = [
            (pairs([{"type": "text", "text": "Hello"}, {"type": "text", "text": "<system-reminder>note</system-reminder>\n"}]), VECTORS[0][2]),
            (pairs([{"type": "text", "text": "Hi \t\n"}]), VECTORS[4][2]),
        ]
        bad += [(p, h) for p, h in extra if digest("user", p) != h]
        print(f"vectors checked {len(VECTORS) + len(extra)}, mismatched {len(bad)}")
        return 1 if bad else 0
    if len(argv) < 3:
        print(__doc__)
        return 2
    proposed = "--proposed" in argv
    argv = [a for a in argv if a != "--proposed"]
    rows = file_messages(argv[1], merge_user_runs=proposed, include_meta=proposed)
    print("reader: " + ("proposed (merge user runs, include isMeta)" if proposed else "spec as written"))
    print(f"file: {len(rows)} logical messages from {argv[1]}")
    unaligned_total = 0
    for body in argv[2:]:
        wire = wire_messages(body)
        matched = lcs(rows, wire)
        got = {j for _, j in matched}
        missing = [w for k, w in enumerate(wire) if k not in got]
        unaligned_total += len(missing)
        print(f"{body.rsplit('/', 1)[-1]}: wire non-system {len(wire)}, aligned {len(matched)}, unaligned {len(missing)}")
        for index, role, blocks, _ in missing:
            print(f"    messages[{index}] {role}: {show(blocks)}")
    return 1 if unaligned_total else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
