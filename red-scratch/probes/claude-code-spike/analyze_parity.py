#!/usr/bin/env python3
"""Summarise the parity spikes in a probe.py output folder.

  python3 analyze_parity.py RUNS_DIR

Three sections, one per spike:

* `mcp-*` scenarios (MCP tools/list_changed): one timeline per scenario that
  interleaves what the MCP server received and sent (mcp/mcp.log), the model
  requests the stand-in received with the MCP tools each offered, and the
  driver's notes; then each tool result Claude Code reported, and the debug
  log lines about list changes.
* `stepmodel` (a model switch from the mod's turn.step hook): per model
  request, the model and effort on the wire, what the hook received and
  sent, the session file's `api-request` params and the assistant rows'
  `requestedModel`, `message.model` and `effort`; the context usage Claude
  Code computed after each turn; debug log lines about the context window.
* `media*` (image and document blocks on stdin): per case, whether each media
  block reached the stand-in exactly as it was sent, how the session file
  stores it, and whether the request journal's `tail` names the stored row
  by its content hash.

Paths under the scenario folder are shown as `$RUN`.
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import analyze as A  # noqa: E402
import reader as R  # noqa: E402


def say(*parts):
    print(" ".join(str(p) for p in parts))


def scrub(text: str, run_dir: Path) -> str:
    return text.replace(str(run_dir), "$RUN")


def notes(out: Path) -> list[dict]:
    try:
        return json.loads((out / "notes.json").read_text())
    except (OSError, json.JSONDecodeError):
        return []


def stdout_events(out: Path) -> list[tuple[str, float, dict]]:
    evs = []
    for p in sorted(out.glob("*.stdout.jsonl")):
        for line in p.read_text().splitlines():
            rec = json.loads(line)
            evs.append((p.name.split(".")[0], rec["t"], rec["event"]))
    return evs


def debug_lines(out: Path, pattern: str, limit: int = 40) -> list[str]:
    rx = re.compile(pattern)
    lines = []
    for p in sorted(out.glob("*.debug.log")):
        for line in p.read_text(errors="replace").splitlines():
            if rx.search(line):
                lines.append(f"{p.name.split('.')[0]}: {line[:400]}")
    return lines[:limit] + ([f"... {len(lines) - limit} more"] if len(lines) > limit else [])


def marker(body: dict) -> str:
    for m in reversed(body.get("messages") or []):
        if m.get("role") == "user":
            found = re.findall(r"\[\[script:[^\]]+\]\][^\n\"]{0,60}", json.dumps(m.get("content"))[:20000])
            if found:
                return found[-1]
    return ""


# ---------------------------------------------------------------------------
# Spike 1: MCP tools/list_changed
# ---------------------------------------------------------------------------

def mcp_section(run: Path):
    out = run / "out"
    log = [json.loads(x) for x in (out / "mcp" / "mcp.log").read_text().splitlines() if x.strip()] \
        if (out / "mcp" / "mcp.log").exists() else []
    reqs = A.load_requests(out)
    rows = []
    for e in log:
        k = e.get("kind")
        msg = e.get("msg") or {}
        if k == "in":
            what = msg.get("method") or ("response" if "result" in msg or "error" in msg else "?")
            p = msg.get("params") or {}
            if what == "initialize":
                what += f" protocolVersion={p.get('protocolVersion')} capabilities={json.dumps(p.get('capabilities'))}"
            if what == "tools/call":
                what += f" {p.get('name')} {json.dumps(p.get('arguments'))}"
            hdr = e.get("headers") or {}
            proto = hdr.get("mcp-protocol-version")
            rows.append((e["t"], f"mcp <- {e.get('channel')}: {what}" + (f" [mcp-protocol-version {proto}]" if proto else "")))
        elif k == "out":
            if msg.get("method"):
                what = msg["method"]
            elif "error" in msg:
                what = f"error {msg['error']}"
            else:
                res = msg.get("result") or {}
                if "tools" in res:
                    what = "tools/list result " + ",".join(t["name"] for t in res["tools"])
                elif "content" in res:
                    what = f"call result isError={res.get('isError')} {res['content'][0].get('text')!r}"
                elif "protocolVersion" in res:
                    what = f"initialize result protocolVersion={res['protocolVersion']} " \
                           f"capabilities={json.dumps(res.get('capabilities'))}"
                else:
                    what = f"result {json.dumps(res)[:80]}"
            rows.append((e["t"], f"mcp -> {e.get('channel')}: {what}"))
        elif k == "http":
            rows.append((e["t"], f"mcp <- HTTP {e.get('method')} (served: {e.get('allowed', False)})"))
        elif k in ("state", "undeliverable", "get-stream-open", "get-stream-closed", "listening"):
            rest = {x: y for x, y in e.items() if x not in ("t", "kind", "msg")}
            rows.append((e["t"], f"mcp {k} {json.dumps(rest)}"))
    for r in reqs:
        if r.get("kind") not in ("main", "side", "compaction-summary"):
            continue
        body = r["json"]
        tools = [t.get("name") for t in body.get("tools") or [] if str(t.get("name", "")).startswith("mcp__")]
        rows.append((r["t"], f"model request {r['seq']} ({r['kind']}): mcp tools {tools}; turn {marker(body)!r}"))
    for n in notes(out):
        if n.get("what") in ("stream-start",):
            continue
        rest = {x: y for x, y in n.items() if x not in ("t", "what", "args", "env")}
        rows.append((n["t"], f"driver: {n['what']} {json.dumps(rest)[:400]}"))
    rows.sort(key=lambda x: x[0])
    t0 = rows[0][0] if rows else 0
    say("  timeline (seconds from the first record):")
    for t, text in rows:
        if "mcp <- " in text and ("notifications/initialized" in text or "resources/" in text or "prompts/" in text):
            continue
        say(f"    {t - t0:7.3f}  {scrub(text, run)}")
    say("  tool results Claude Code reported (stream-json):")
    for tag, t, ev in stdout_events(out):
        if ev.get("type") == "user":
            for b in (ev.get("message") or {}).get("content") or []:
                if isinstance(b, dict) and b.get("type") == "tool_result":
                    c = b.get("content")
                    text = c if isinstance(c, str) else " ".join(x.get("text", "") for x in c or [])
                    say(f"    {tag} t={t}: {b.get('tool_use_id')} is_error={b.get('is_error')} {text[:200]!r}")
        if ev.get("type") == "system" and ev.get("subtype") == "init":
            say(f"    {tag} t={t}: system/init tools {[x for x in ev.get('tools') or [] if x.startswith('mcp__')]}")
        if ev.get("type") == "result":
            say(f"    {tag} t={t}: result {ev.get('subtype')} denials={json.dumps(ev.get('permission_denials'))[:300]}")
    say("  debug log:")
    for line in debug_lines(out, r"(?i)list_changed|listChanged|refetch|refresh|no such tool|subscriptions/listen|"
                                 r"server/discover|protocol era|\[mcp\]|MCP server \"plan\"", 50):
        say("    " + scrub(line, run))


# ---------------------------------------------------------------------------
# Spike 2: model switch from turn.step
# ---------------------------------------------------------------------------

def step_section(run: Path):
    out = run / "out"
    reqs = A.load_requests(out)

    def effort_paths(node, path=""):
        """Every place a request names an effort, outside output_config."""
        found = []
        if isinstance(node, dict):
            for k, v in node.items():
                p = f"{path}.{k}" if path else k
                if k == "effort" and not p.startswith("output_config"):
                    found.append(f"{p}={json.dumps(v)}")
                found += effort_paths(v, p)
        elif isinstance(node, list):
            for i, v in enumerate(node):
                found += effort_paths(v, f"{path}[{i}]")
        return found

    say("  model requests on the wire:")
    for r in reqs:
        if r.get("kind") not in ("main", "compaction-summary", "side"):
            continue
        b = r["json"]
        say(f"    {r['seq']:3d} {r['kind']:<18} model={b.get('model')} output_config={json.dumps(b.get('output_config'))} "
            f"thinking={json.dumps(b.get('thinking'))} max_tokens={b.get('max_tokens')} "
            f"context_management={json.dumps(b.get('context_management'))} "
            f"other effort fields={effort_paths(b)} "
            f"beta={(r.get('headers') or {}).get('anthropic-beta')} turn={marker(b)[:60]!r}")
    say("  turn.step hook (what it received -> what it sent; the answer's usage model):")
    results = {}
    for ev in A.mod_events(out):
        if ev["file"].endswith("turn.step-result.json"):
            u = ((ev.get("result") or {}).get("usage") or {})
            results[(ev.get("turn"), (ev.get("e") or {}).get("index"))] = u.get("model")
    for ev in A.mod_events(out):
        if ev["file"].endswith("-turn.step.json"):
            e, s = ev.get("e") or {}, ev.get("sent") or {}
            say(f"    turn {ev.get('turn')} index {e.get('index')}: model={e.get('model')} effort={e.get('effort')} -> "
                f"model={s.get('model')} effort={s.get('effort')}; answered by {results.get((ev.get('turn'), e.get('index')))}"
                f"; context window seen by the hook {json.dumps((ev.get('usage') or {}).get('context'))[:200]}")
    for name, text in A.final_sessions(out).items():
        say(f"  session file {name.split('/')[-1]}:")
        for line in text.splitlines():
            e = json.loads(line)
            if e.get("type") == "api-request":
                p = e.get("params") or {}
                say(f"    api-request {e['id'][:8]} model={p.get('model')} output_config={json.dumps(p.get('output_config'))} "
                    f"max_tokens={p.get('max_tokens')} thinking={json.dumps(p.get('thinking'))}")
            elif e.get("type") == "assistant":
                m = e.get("message") or {}
                say(f"    assistant row requestRef={str(e.get('requestRef'))[:8]} requestedModel={e.get('requestedModel')} "
                    f"message.model={m.get('model')} effort={e.get('effort')} message.id={m.get('id')} "
                    f"blocks={[b.get('type') for b in m.get('content') or []]}")
            elif e.get("type") == "system" and e.get("subtype") == "compact_boundary":
                say(f"    compact_boundary {json.dumps(e.get('compactMetadata'))[:300]}")
    say("  stream-json assistant events (provider message id -> message.model):")
    seen = {}
    for tag, t, ev in stdout_events(out):
        if ev.get("type") == "assistant":
            m = ev.get("message") or {}
            seen.setdefault(m.get("id"), m.get("model"))
    say("    " + ", ".join(f"{k}={v}" for k, v in seen.items()))
    say("  results and context usage per turn:")
    for n in notes(out):
        if n.get("what") in ("turn-result", "context-usage"):
            say("    " + json.dumps({k: v for k, v in n.items() if k not in ("t",)})[:600])
    say("  debug log:")
    for line in debug_lines(out, r"(?i)effectiveWindow|autocompact|auto-compact|CCSPIKE turn\.step|context window|"
                                 r"contextWindow|model.*(switch|chang|unknown|fallback)|turn\.step", 80):
        say("    " + scrub(line, run))


# ---------------------------------------------------------------------------
# Spike 3: media blocks on stdin
# ---------------------------------------------------------------------------

def brief_media(b: dict) -> str:
    src = b.get("source") or {}
    data = src.get("data")
    digest = hashlib.sha256(data.encode()).hexdigest()[:12] if isinstance(data, str) else None
    extra = f" url={src.get('url')}" if src.get("url") else ""
    keys = sorted(set(b) - {"type", "source"})
    return (f"{b.get('type')}(source.type={src.get('type')} media_type={src.get('media_type')} "
            f"data={len(data) if isinstance(data, str) else None} chars sha256:{digest}{extra}"
            + (f" other keys {keys}" if keys else "") + ")")


def is_media(b) -> bool:
    return isinstance(b, dict) and b.get("type") not in ("text", "tool_use", "tool_result", "thinking")


def media_section(run: Path):
    out = run / "out"
    try:
        sent = json.loads((out / "media-sent.json").read_text())
    except OSError:
        sent = {}
    sent_blocks = {}
    for label, content in sent.items():
        for b in content if isinstance(content, list) else []:
            if is_media(b):
                sent_blocks[R.canon(b)] = label
    say("  driver notes:")
    for n in notes(out):
        if n.get("what") in ("media-turn", "turn-result", "stream-exit", "config files"):
            say("    " + scrub(json.dumps({k: v for k, v in n.items() if k != "t"}), run)[:700])
    reqs = A.load_requests(out)
    say("  media blocks on the wire (main requests; first request carrying each block):")
    seen = set()
    for r in reqs:
        b = r["json"]
        for i, m in enumerate(b.get("messages") or []):
            c = m.get("content")
            for j, blk in enumerate(c if isinstance(c, list) else []):
                if not is_media(blk):
                    continue
                key = R.canon(blk, omit_cache_control=True)
                if key in seen:
                    continue
                seen.add(key)
                same = sent_blocks.get(key)
                say(f"    request {r['seq']} ({r['kind']}) message {i} block {j}: {brief_media(blk)}; "
                    f"identical to the block sent for: {same or 'none (changed or not sent as such)'}")
                if not same:
                    for sk, label in sent_blocks.items():
                        s = json.loads(sk)
                        if s.get("type") == blk.get("type") or (s.get("source") or {}).get("type") == (blk.get("source") or {}).get("type"):
                            say(f"      closest sent ({label}): {brief_media(s)}")
            if isinstance(c, list) and any(is_media(x) for x in c):
                say(f"      that message's blocks: {[x.get('type') for x in c]}")
    say("  session file rows holding media:")
    sessions = A.final_sessions(out)
    for name, text in sessions.items():
        for line in text.splitlines():
            e = json.loads(line)
            msg = e.get("message") if isinstance(e.get("message"), dict) else None
            blocks = []
            if msg and isinstance(msg.get("content"), list):
                blocks = [b for b in msg["content"] if is_media(b)]
            att = e.get("attachment") if isinstance(e.get("attachment"), dict) else None
            raw_has_media = '"type":"image"' in line or '"type":"document"' in line or "base64" in line
            if blocks or (raw_has_media and e.get("type") not in ("api-request-blob", "api-request-shape")):
                same = [sent_blocks.get(R.canon(b, omit_cache_control=True)) for b in blocks]
                say(f"    {name.split('/')[-1][:8]} {e.get('type')} uuid={str(e.get('uuid'))[:8]} "
                    f"keys={sorted(k for k in e if k not in ('message',))}")
                for b, s in zip(blocks, same):
                    say(f"      {brief_media(b)}; identical to sent: {s}")
                if att:
                    say(f"      attachment {json.dumps(att)[:300]}")
            if e.get("type") == "api-request-blob" and raw_has_media:
                say(f"    blob {e.get('hash', '')[:12]} holds media: "
                    f"{[brief_media(b) for b in (e.get('message') or {}).get('content') or [] if is_media(b)]}")
    say("  journal: which source each media message is rebuilt from, and the hashes:")
    for name, text in sessions.items():
        j = R.Journal.parse(text)
        for a in j.requests:
            msgs, src = j.messages_of(a["id"])
            if msgs is None:
                say(f"    {a['id'][:8]}: unreadable ({src[-1:]})")
                continue
            wire = None
            for r in reqs:
                if r.get("kind") == "main" and R.wire_digest(r["json"], r.get("headers")) == a.get("requestDigest"):
                    wire = r
            eq = None
            if wire is not None:
                eq = [R.as_blocks(m) for m in R.strip_cache(wire["json"].get("messages") or [])] == \
                     [R.as_blocks(m) for m in msgs]
            keep = a.get("keep") or 0
            for idx, m in enumerate(msgs):
                c = m.get("content")
                if not (isinstance(c, list) and any(is_media(x) for x in c)):
                    continue
                h = R.message_hash(m)
                in_tail = idx >= keep and (a.get("tail") or [])[idx - keep] if idx >= keep else None
                rows_src = j.row_sources.get(h)
                say(f"    api-request {a['id'][:8]} (wire request {wire and wire['seq']}, rebuilt equal to wire: {eq}): "
                    f"message {idx} from {src[idx]}; hash of the rebuilt message {h[:16]}; "
                    f"tail entry {str(in_tail)[:16] if in_tail else '(kept from base)'}; "
                    f"rows with that hash: {[u[:8] for u in rows_src] if rows_src else None}")
    say("  stream-json events other than assistant/user text (errors, results):")
    for tag, t, ev in stdout_events(out):
        typ = ev.get("type")
        if typ == "result":
            say(f"    {tag} t={t}: result {ev.get('subtype')} is_error={ev.get('is_error')} {str(ev.get('result'))[:300]!r}")
        elif typ == "user" and ev.get("isReplay"):
            c = (ev.get("message") or {}).get("content")
            say(f"    {tag} t={t}: replayed user line, blocks "
                f"{[brief_media(b) if is_media(b) else b.get('type') for b in c] if isinstance(c, list) else 'string'}")
        elif typ not in ("assistant", "user", "system"):
            say(f"    {tag} t={t}: {typ} {json.dumps(ev)[:300]}")
        elif typ == "system" and ev.get("subtype") not in ("init", "thinking_tokens"):
            say(f"    {tag} t={t}: system/{ev.get('subtype')} {json.dumps(ev)[:300]}")
    for p in sorted(out.glob("*.stderr.txt")):
        t = p.read_text(errors="replace").strip()
        if t:
            say(f"  stderr {p.name}: {scrub(t[-600:], run)!r}")
    say("  debug log:")
    for line in debug_lines(out, r"(?i)image|document|media|pdf|unsupported|invalid|malformed|base64", 40):
        say("    " + scrub(line, run))


def main():
    runs = Path(sys.argv[1])
    for d in sorted(p for p in runs.iterdir() if p.is_dir()):
        name = d.name
        if name.startswith("mcp-"):
            say(f"\n=== {name}")
            mcp_section(d)
        elif name == "stepmodel":
            say(f"\n=== {name}")
            step_section(d)
        elif name.startswith("media"):
            say(f"\n=== {name}")
            media_section(d)


if __name__ == "__main__":
    main()
