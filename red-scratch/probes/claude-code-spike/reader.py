#!/usr/bin/env python3
"""Rebuild Claude Code 2.1.318 model requests from its session file.

Claude Code 2.1.318 keeps, inside the session file
(`<CLAUDE_CONFIG_DIR>/projects/<encoded cwd>/<session id>.jsonl`), a journal
of the main thread's model requests next to the conversation rows:

  api-request-shape  {shapeHash, shape: {system, tools}}: the system prompt
                     blocks and tool list, written once per distinct shape
  api-request-blob   {hash, message}: a message the conversation rows do not
                     hold as-is (the rendered first prompt with its reminders,
                     the role "system" turns), stored once per content hash
  api-request        {id, base, keep, tail, cacheControl, params, shapeHash,
                     requestDigest}: request `id` sends the first `keep`
                     messages of request `base`, then one message per hash in
                     `tail`; `cacheControl` lists where cache markers sit

A hash in `tail` names either a blob or a run of conversation rows: rows of
one role in a row (all user rows; assistant rows sharing a provider message
id) form one message, and every prefix of a run is addressable. The hash is
sha256 over the message in Claude Code's canonical JSON (keys sorted, no
whitespace, non-ASCII kept, cache_control left out, string content written
as one text block). `requestDigest` is sha256 over the whole request body in
the same canonical form, cache markers included, without `metadata`,
`stream`, `thread`, `diagnostics` and `safeguards`.

This module mirrors that scheme (read from the 2.1.318 binary and checked
against captured requests by analyze.py) so a reader can rebuild a request
without keeping its own copy. It is a probe, not production code.
"""

from __future__ import annotations

import copy
import hashlib
import json
from dataclasses import dataclass, field

DIGEST_EXCLUDED = {"metadata", "stream", "thread", "diagnostics", "safeguards"}


def canon(obj, omit_cache_control: bool = False) -> str:
    """Claude Code's canonical JSON: sorted keys, compact, UTF-8 kept."""
    def strip(o):
        if isinstance(o, list):
            return [strip(x) for x in o]
        if isinstance(o, dict):
            return {k: strip(v) for k, v in o.items() if not (omit_cache_control and k == "cache_control")}
        return o
    return json.dumps(strip(obj), sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", "surrogatepass")).hexdigest()


def as_blocks(message: dict) -> dict:
    c = message.get("content")
    if isinstance(c, str):
        return {**message, "content": [{"type": "text", "text": c}]}
    return message


def message_hash(message: dict) -> str:
    m = as_blocks(message)
    return sha(canon({"content": m.get("content"), "role": m.get("role")}, omit_cache_control=True))


def request_digest(body: dict) -> str:
    """sha256 of a request in the form Claude Code digests it (see module doc)."""
    b = {k: v for k, v in body.items() if k not in DIGEST_EXCLUDED}
    if isinstance(b.get("messages"), list):
        b["messages"] = [as_blocks(m) for m in b["messages"]]
    return sha(canon(b))


BILLING_PREFIX = "x-anthropic-billing-header:"


def is_billing_block(block) -> bool:
    return isinstance(block, dict) and str(block.get("text", "")).startswith(BILLING_PREFIX)


def wire_digest(body: dict, headers: dict) -> str:
    """The digest Claude Code records for a request it sent, computed from the
    bytes on the wire: the system block carrying the billing header is not
    part of it, and the beta list (sent as the anthropic-beta header) is."""
    b = dict(body)
    if isinstance(b.get("system"), list):
        b["system"] = [x for x in b["system"] if not is_billing_block(x)]
    betas = (headers or {}).get("anthropic-beta")
    if betas:
        b["betas"] = betas.split(",")
    return request_digest(b)


def strip_cache(obj):
    if isinstance(obj, list):
        return [strip_cache(x) for x in obj]
    if isinstance(obj, dict):
        return {k: strip_cache(v) for k, v in obj.items() if k != "cache_control"}
    return obj


@dataclass
class Journal:
    lines: list[dict]
    blobs: dict = field(default_factory=dict)       # hash -> message
    rows: dict = field(default_factory=dict)        # hash -> message built from rows
    row_sources: dict = field(default_factory=dict)  # hash -> [row uuid, ...]
    shapes: dict = field(default_factory=dict)      # shapeHash -> {system, tools}
    requests: list = field(default_factory=list)    # api-request entries, file order
    by_id: dict = field(default_factory=dict)
    boundaries: list = field(default_factory=list)  # line indexes of compact boundaries
    _cache: dict = field(default_factory=dict)

    @classmethod
    def parse(cls, text: str) -> "Journal":
        lines = []
        for raw in text.splitlines():
            raw = raw.strip()
            if raw:
                try:
                    lines.append(json.loads(raw))
                except json.JSONDecodeError:
                    lines.append({"type": "_unparsed"})
        j = cls(lines)
        j._index()
        return j

    def _index(self):
        run = None         # {"role", "id", "blocks", "uuids"}
        priming = False    # True right after a compact boundary: skip the first run
        for i, e in enumerate(self.lines):
            t = e.get("type")
            if t == "system" and e.get("subtype") == "compact_boundary":
                self.boundaries.append(i)
                run, priming = None, True
                continue
            if t == "api-request-blob":
                self.blobs[e.get("hash")] = e.get("message")
                continue
            if t == "api-request-shape":
                self.shapes[e.get("shapeHash")] = e.get("shape")
                continue
            if t == "api-request":
                self.requests.append(e)
                self.by_id[e.get("id")] = e
                continue
            if t not in ("user", "assistant"):
                continue
            m = e.get("message") or {}
            if not isinstance(m.get("role"), str) or m.get("content") is None:
                run, priming = None, False
                continue
            mid = m.get("id") if isinstance(m.get("id"), str) else None
            same = run is not None and run["role"] == m["role"] and (m["role"] == "user" or (mid and run["id"] == mid))
            if priming is not False:
                prev = priming
                priming = {"role": m["role"], "id": mid}
                if prev is True or (prev["role"] == m["role"] and (m["role"] == "user" or (mid and prev["id"] == mid))):
                    continue
                priming = False
                same = False
            c = m["content"]
            blocks = [{"type": "text", "text": c}] if isinstance(c, str) else (c if isinstance(c, list) else [c])
            if not same:
                run = {"role": m["role"], "id": mid, "blocks": [], "uuids": []}
            run["blocks"] = run["blocks"] + list(blocks)
            run["uuids"] = run["uuids"] + [e.get("uuid")]
            msg = {"role": run["role"], "content": copy.deepcopy(run["blocks"])}
            h = message_hash(msg)
            self.rows[h] = msg
            self.row_sources[h] = list(run["uuids"])

    def resolve(self, h: str):
        if h in self.blobs:
            return copy.deepcopy(as_blocks(self.blobs[h])), "blob"
        if h in self.rows:
            return copy.deepcopy(self.rows[h]), "rows"
        return None, "missing"

    def messages_of(self, req_id: str) -> tuple[list | None, list]:
        """Messages of a recorded request (no cache markers) and where each came from."""
        if req_id in self._cache:
            return self._cache[req_id]
        req = self.by_id.get(req_id)
        if req is None:
            return None, ["no such request"]
        msgs, src = [], []
        keep = req.get("keep") or 0
        if keep:
            base_msgs, base_src = self.messages_of(req.get("base"))
            if base_msgs is None:
                self._cache[req_id] = (None, base_src + [f"base {req.get('base')} unreadable"])
                return self._cache[req_id]
            msgs, src = base_msgs[:keep], base_src[:keep]
        for h in req.get("tail") or []:
            m, how = self.resolve(h)
            if m is None:
                self._cache[req_id] = (None, src + [f"missing {h[:12]}"])
                return self._cache[req_id]
            msgs.append(m)
            src.append(how)
        self._cache[req_id] = (msgs, src)
        return msgs, src

    def body_of(self, req_id: str) -> dict | None:
        """The request body as recorded: shape + params + messages + cache markers."""
        req = self.by_id.get(req_id)
        msgs, _ = self.messages_of(req_id)
        if req is None or msgs is None:
            return None
        body = dict(req.get("params") or {})  # includes "betas", as the digest does
        shape = self.shapes.get(req.get("shapeHash")) or {}
        body.update(copy.deepcopy(shape))
        body["messages"] = copy.deepcopy(msgs)
        for mark in req.get("cacheControl") or []:
            node = body
            path = mark.get("path") or []
            try:
                for p in path:
                    node = node[p]
                if isinstance(node, dict):
                    node["cache_control"] = mark.get("value")
            except (KeyError, IndexError, TypeError):
                pass
        return body


def rows_only_messages(lines: list[dict]) -> list[dict]:
    """The conversation as the user/assistant rows alone give it (the older way
    of reading a session file): rows after the last compact boundary, not on a
    side chain, consecutive user rows merged, assistant rows merged by their
    provider message id. Attachments, reminders and system turns are absent."""
    start = 0
    for i, e in enumerate(lines):
        if e.get("type") == "system" and e.get("subtype") == "compact_boundary":
            start = i + 1
    out: list[dict] = []
    last_id = None
    for e in lines[start:]:
        if e.get("type") not in ("user", "assistant") or e.get("isSidechain"):
            continue
        m = e.get("message") or {}
        role, c = m.get("role"), m.get("content")
        if role not in ("user", "assistant") or c is None:
            continue
        blocks = [{"type": "text", "text": c}] if isinstance(c, str) else list(c)
        mid = m.get("id")
        if out and out[-1]["role"] == role and (role == "user" or (mid and mid == last_id)):
            out[-1]["content"].extend(copy.deepcopy(blocks))
        else:
            out.append({"role": role, "content": copy.deepcopy(blocks)})
        last_id = mid
    return out


def first_difference(a: list, b: list) -> dict | None:
    """Where two message lists first differ, described briefly."""
    for i in range(max(len(a), len(b))):
        x = a[i] if i < len(a) else None
        y = b[i] if i < len(b) else None
        if x != y:
            def brief(m):
                if m is None:
                    return None
                c = m.get("content")
                if isinstance(c, str):
                    return {"role": m.get("role"), "content": c[:120]}
                return {"role": m.get("role"), "blocks": [
                    {k: (v[:100] if isinstance(v, str) else v) for k, v in blk.items()
                     if k in ("type", "text", "id", "tool_use_id", "name", "signature", "thinking")}
                    for blk in (c or [])]}
            return {"index": i, "left": brief(x), "right": brief(y)}
    return None
