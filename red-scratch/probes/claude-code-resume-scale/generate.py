"""Expand observed conversation and compaction rows into a synthetic transcript."""

import copy
import json
import re
import uuid
from collections import Counter
from typing import Any

from loopback import PRE, TAIL


def ident():
    return str(uuid.uuid4())


def blocks(row) -> list[dict[str, Any]]:
    content = row["message"]["content"]
    return [{"type": "text", "text": content}] if isinstance(content, str) else content


def text(row):
    return "\n".join(block["text"] for block in blocks(row) if block["type"] == "text")


def set_text(row, value):
    message = row["message"]
    if isinstance(message["content"], str):
        message["content"] = value
    else:
        [block] = blocks(row)
        assert block["type"] == "text"
        block["text"] = value


def padded(label, length):
    # Keep JSON escaping from changing the intended byte rate.
    units = " synthetic content provides a repeatable body size."
    return (label + units * (max(0, length - len(label)) // len(units) + 1))[:max(length, len(label))]


class Seed:
    def __init__(self, path):
        self.rows = [json.loads(line) for line in path.read_bytes().splitlines()]
        [boundary] = [i for i, row in enumerate(self.rows) if row.get("subtype") == "compact_boundary"]
        self.pre = [row for row in self.rows[:boundary] if row["type"] in ("user", "assistant")]
        conv = [row for row in self.rows[boundary:] if row.get("uuid") and isinstance(row.get("parentUuid"), (str, type(None)))]
        tail_start = next(i for i, row in enumerate(conv) if row["type"] == "user" and text(row) == "SEED-TAIL-1")
        self.bridge = conv[:tail_start]
        self.tail = conv[tail_start:]
        seen = Counter(block["type"] for row in self.pre for block in blocks(row))
        if not all(seen[kind] for kind in ("thinking", "text", "tool_use", "tool_result")):
            raise RuntimeError(f"seed did not record the required block types: {seen}")
        if not any(row.get("isCompactSummary") for row in self.bridge):
            raise RuntimeError("no conversation summary was written after the compact boundary")


class Conversation:
    def __init__(self, seed, session, path=None):
        self.seed = seed
        self.session = session
        self.path = path
        self.parent = None
        self.provider_ids = {}
        self.uuids = {}
        self.tool_ids = {}
        self.prompt_ids = {}
        self.stats = Counter()

    def fresh_group(self):
        self.provider_ids.clear()
        self.uuids.clear()
        self.tool_ids.clear()
        self.prompt_ids.clear()

    def clone(self, source, preserve_parent=False):
        row = copy.deepcopy(source)
        row["sessionId"] = self.session
        row["uuid"] = ident()
        for key in ("logicalParentUuid", "sourceToolAssistantUUID"):
            if row.get(key):
                row[key] = self.uuids[row[key]]
        row["parentUuid"] = (self.uuids.get(source.get("parentUuid"))
                             if preserve_parent else self.parent)
        self.parent = row["uuid"]
        self.uuids[source["uuid"]] = row["uuid"]
        if row.get("turnAttributionKey") == source["uuid"]:
            row["turnAttributionKey"] = row["uuid"]
        # There is no matching request-journal row in a generated conversation.
        row.pop("requestRef", None)
        if row.get("requestId"):
            row["requestId"] = self.provider_ids.setdefault(row["requestId"], "req_scale_" + ident())
        if row.get("promptId"):
            row["promptId"] = self.prompt_ids.setdefault(row["promptId"], ident())
        message = row.get("message", {})
        if message.get("id"):
            message["id"] = self.provider_ids.setdefault(message["id"], "msg_scale_" + ident())
        if isinstance(message.get("content"), list):
            for block in message["content"]:
                if block["type"] == "tool_use":
                    self.tool_ids[block["id"]] = "toolu_scale_" + ident()
                    block["id"] = self.tool_ids[block["id"]]
                elif block["type"] == "tool_result":
                    block["tool_use_id"] = self.tool_ids[block["tool_use_id"]]
        return row

    def before_boundary(self, count, realistic):
        if count % len(self.seed.pre):
            raise ValueError(f"count {count} must be a multiple of the {len(self.seed.pre)}-row observed pattern")
        for group in range(count // len(self.seed.pre)):
            self.fresh_group()
            for index, source in enumerate(self.seed.pre):
                row = self.clone(source)
                label = f"{PRE}{group:06d}-{index}"
                size = 7150 if realistic else 96
                for block in blocks(row):
                    kind = block["type"]
                    self.stats[kind] += 1
                    if kind == "text":
                        if isinstance(row["message"]["content"], str):
                            row["message"]["content"] = padded(label, size)
                        else:
                            block["text"] = padded(label, size)
                    elif kind == "thinking":
                        block["thinking"] = padded(label, size)
                    elif kind == "tool_use":
                        block["input"]["text"] = padded(label, size)
                    elif kind == "tool_result":
                        amount = size
                        if realistic and group % 20 == 0:
                            amount = 1024 * (50 + (group // 20 * 73) % 151)
                            self.stats["long_tool_outputs"] += 1
                        if isinstance(block["content"], str):
                            block["content"] = padded(label, amount)
                        else:
                            [body] = block["content"]
                            assert body["type"] == "text"
                            body["text"] = padded(label, amount)
                self.stats["content_bytes"] += len(json.dumps(row["message"]["content"], ensure_ascii=False,
                                                             separators=(",", ":")).encode())
                yield row

    def after_boundary(self, count):
        for source in self.seed.bridge:
            row = self.clone(source, preserve_parent=True)
            if row.get("subtype") == "compact_boundary":
                # The native capture kept part of its last answer. This fixture
                # tests a full cut, so no old rows are restored into the tail.
                row["compactMetadata"].pop("preservedSegment", None)
                row["compactMetadata"].pop("preservedMessages", None)
            if row.get("isCompactSummary"):
                set_text(row, re.sub(r"(?<=full transcript at: )[^\n]+", lambda _: str(self.path), text(row))
                         .split("\n\nThe messages after this summary are the most recent messages", 1)[0])
            yield row
        yield from self.tail(count)

    def tail(self, count):
        user = next(row for row in self.seed.tail if row.get("type") == "user")
        answer = next(row for row in self.seed.tail if row.get("type") == "assistant"
                      and [block["type"] for block in blocks(row)] == ["text"])
        for i in range(count):
            self.fresh_group()
            row = self.clone(user if i % 2 == 0 else answer)
            set_text(row, f"{TAIL}{i:03d}")
            yield row
