#!/usr/bin/env python3
"""Summarise a probe.py output folder: what each scenario measured.

  python3 analyze.py RUNS_DIR            print the findings as text
  python3 analyze.py RUNS_DIR --json F   also write them as JSON

For every scenario it compares each main-loop request the stand-in received
with what the session file says about it (reader.py), with what the old
rows-only reading gives, with the request before it, and with the
conversation the mod saw at the same step; and it summarises the stream-json
events, compactions, tool surfaces and auto-compaction points.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import reader as R  # noqa: E402

OUT: list[str] = []
DATA: dict = {}


def say(*parts):
    line = " ".join(str(p) for p in parts)
    OUT.append(line)


def load_requests(out: Path) -> list[dict]:
    reqs = []
    f = out / "requests.jsonl"
    if not f.exists():
        return reqs
    for line in f.read_text().splitlines():
        e = json.loads(line)
        try:
            e["json"] = json.loads(e["body"]) if e.get("body") else {}
        except json.JSONDecodeError:
            e["json"] = {}
        reqs.append(e)
    return reqs


def final_sessions(out: Path) -> dict[str, str]:
    d = out / "sessions-final"
    res = {}
    if d.is_dir():
        for p in sorted(d.rglob("*.jsonl")):
            res[str(p.relative_to(d))] = p.read_text()
    return res


def session_of(req: dict) -> str | None:
    return (req.get("headers") or {}).get("x-claude-code-session-id")


def brief_block(b) -> str:
    if not isinstance(b, dict):
        return repr(b)[:60]
    t = b.get("type")
    if t == "text":
        return f"text:{b.get('text', '')[:70]!r}"
    if t == "tool_use":
        return f"tool_use:{b.get('id')}:{b.get('name')}"
    if t == "tool_result":
        return f"tool_result:{b.get('tool_use_id')}"
    if t == "thinking":
        return f"thinking(sig={str(b.get('signature'))[:24]})"
    return str(t)


def brief_msg(m) -> str:
    c = m.get("content")
    if isinstance(c, str):
        return f"{m.get('role')}:str:{c[:70]!r}"
    return f"{m.get('role')}:[" + ", ".join(brief_block(b) for b in c or []) + "]"


def mod_events(out: Path) -> list[dict]:
    """The mod's event files, one folder per Claude Code process, in order."""
    d = out / "mod"
    evs = []
    if d.is_dir():
        for p in sorted(d.rglob("*.json")):
            name = str(p.relative_to(d))
            try:
                evs.append({"file": name, **json.loads(p.read_text())})
            except json.JSONDecodeError:
                evs.append({"file": name, "unparsed": True})
    return evs


def string_rule(msgs: list[dict]) -> list[str]:
    """Check: a user or system message is sent as a plain string exactly when
    it has one text block and no cache marker (assistant messages always as a
    list). Returns the messages that break that rule."""
    bad = []
    for i, m in enumerate(msgs):
        c = m.get("content")
        if isinstance(c, str) or m.get("role") == "assistant":
            continue
        if (isinstance(c, list) and len(c) == 1 and isinstance(c[0], dict) and c[0].get("type") == "text"
                and "cache_control" not in c[0]):
            bad.append(f"{i}:{m.get('role')} is a one-text-block list without a marker")
    return bad


def apply_string_rule(msgs: list[dict]) -> list[dict]:
    out = []
    for m in msgs:
        c = m.get("content")
        if (m.get("role") != "assistant" and isinstance(c, list) and len(c) == 1 and isinstance(c[0], dict)
                and c[0].get("type") == "text" and "cache_control" not in c[0]):
            out.append({**m, "content": c[0]["text"]})
        else:
            out.append(m)
    return out


def journal_checks(name: str, reqs: list[dict], sessions: dict[str, str]):
    """Q2: rebuild each main request from the session file."""
    journals = {k: R.Journal.parse(v) for k, v in sessions.items()}
    listing = ", ".join("%s (%d lines)" % (k.split("/")[-1], len(v.splitlines())) for k, v in sessions.items())
    say(f"  session files: {listing}")
    for k, j in journals.items():
        types = Counter(e.get("type") for e in j.lines)
        say(f"  {k.split('/')[-1]}: entry types {dict(types)}; compact boundaries at lines {j.boundaries}")
    rows = []
    for r in reqs:
        if r.get("kind") != "main":
            continue
        body = r["json"]
        d = R.wire_digest(body, r.get("headers"))
        found = None
        # Two sessions can send byte-identical first requests, so look in the
        # request's own session file first.
        sid = session_of(r) or ""
        for k, j in sorted(journals.items(), key=lambda kv: sid not in kv[0]):
            for a in j.requests:
                if a.get("requestDigest") == d and found is None:
                    found = (k, j, a)
        row = {"seq": r["seq"], "session": session_of(r), "messages": len(body.get("messages") or [])}
        if not found:
            row["recorded"] = False
            # Is there a recorded request whose rebuilt messages equal the wire?
            wire_n = [R.as_blocks(m) for m in R.strip_cache(body.get("messages") or [])]
            for k, j in journals.items():
                for a in j.requests:
                    msgs, _ = j.messages_of(a.get("id"))
                    if msgs is not None and [R.as_blocks(m) for m in msgs] == wire_n:
                        row["messages_match_unrecorded_digest"] = a.get("id")
            rows.append(row)
            continue
        k, j, a = found
        msgs, src = j.messages_of(a["id"])
        row.update(recorded=True, file=k.split("/")[-1], request_id=a["id"], base=a.get("base"), keep=a.get("keep"),
                   tail=len(a.get("tail") or []), sources=Counter(src))
        if msgs is None:
            row["rebuilt"] = "unreadable: " + "; ".join(str(s) for s in src[-2:])
            rows.append(row)
            continue
        wire = body.get("messages") or []
        row["equal_normalised"] = [R.as_blocks(m) for m in R.strip_cache(wire)] == [R.as_blocks(m) for m in msgs]
        rb = j.body_of(a["id"])
        row["digest_from_journal_ok"] = R.request_digest(rb) == a["requestDigest"]
        # Byte-for-byte: the journal's messages with its cache markers, system
        # turns written as strings when they carry one unmarked text block,
        # serialised in the wire's key order, against the wire bytes.
        recon_msgs = apply_string_rule(rb["messages"])
        row["messages_bytes_equal"] = (json.dumps(recon_msgs, separators=(",", ":"), ensure_ascii=False)
                                       == json.dumps(wire, separators=(",", ":"), ensure_ascii=False))
        if not row["messages_bytes_equal"]:
            row["first_byte_difference"] = R.first_difference(wire, recon_msgs)
        sysw = [b for b in body.get("system") or [] if not R.is_billing_block(b)]
        row["system_equal_except_billing_block"] = sysw == rb.get("system")
        row["tools_equal"] = body.get("tools") == rb.get("tools")
        whole = dict(rb)
        whole.pop("betas", None)
        whole["messages"] = recon_msgs
        whole["system"] = [b for b in body.get("system") or [] if R.is_billing_block(b)] + list(rb.get("system") or [])
        for key in ("metadata", "stream"):
            if key in body:
                whole[key] = body[key]
        ordered = {k: whole[k] for k in body if k in whole}
        ordered.update({k: v for k, v in whole.items() if k not in ordered})
        row["whole_body_bytes_equal"] = json.dumps(ordered, separators=(",", ":"), ensure_ascii=False) == r["body"]
        row["string_rule_breaks"] = string_rule(wire)
        # At the moment the request arrived: was it (or what it needs) in the file?
        snap = (r.get("sessions") or {}).get("projects/" + k) or (r.get("sessions") or {}).get(k)
        if snap is None:
            for sk, sv in (r.get("sessions") or {}).items():
                if sk.endswith(k.split("/")[-1]):
                    snap = sv
        if snap is None:
            row["at_request_time"] = "session file not written yet"
        else:
            js = R.Journal.parse(snap)
            have_self = a["id"] in js.by_id
            have_base = a.get("base") in js.by_id if a.get("base") else None
            missing = [h[:10] for h in a.get("tail") or [] if js.resolve(h)[0] is None]
            row["at_request_time"] = {"lines": len(js.lines), "own_entry": have_self, "base_entry": have_base,
                                      "tail_unresolvable": missing}
        rows.append(row)
    for row in rows:
        say("   ", json.dumps(row, default=str)[:900])
    DATA.setdefault(name, {})["journal"] = rows
    return journals


def timeline_checks(name: str, reqs: list[dict], journals: dict, out: Path):
    """When did each request's journal entry reach the session file?"""
    f = out / "file-timeline.jsonl"
    if not f.exists():
        return
    first_seen: dict[str, float] = {}
    for line in f.read_text().splitlines():
        e = json.loads(line)
        for i in e.get("api_request_ids") or []:
            first_seen.setdefault(i, e["t"])
    rows = DATA.get(name, {}).get("journal", [])
    by_seq = {r["seq"]: r for r in reqs}
    res = []
    for row in rows:
        rid = row.get("request_id")
        if not rid:
            continue
        t = by_seq[row["seq"]]["t"]
        seen = first_seen.get(rid)
        nxt = [r["t"] for r in reqs if r["seq"] > row["seq"]]
        res.append({"seq": row["seq"], "entry_written_after_request_ms": None if seen is None else round((seen - t) * 1000),
                    "next_request_after_ms": round((nxt[0] - t) * 1000) if nxt else None})
    for o in res:
        say("   ", json.dumps(o))
    DATA.setdefault(name, {})["timeline"] = res


def mod_injection_summary(name: str, evs: list[dict]):
    for e in evs:
        f = e["file"]
        if f.endswith("-prompt.compose.json"):
            secs = (e.get("r") or {}).get("sections") or []
            outs = (e.get("out") or {}).get("sections")
            say(f"   {f}: traits={(e.get('e') or {}).get('traits')} sections="
                f"{[(x.get('id'), x.get('scope'), (x.get('text') or '')[:60]) for x in secs]} -> kept {None if outs is None else len(outs)}")
        elif f.endswith("-prompt.context.json"):
            blocks = (e.get("r") or {}).get("blocks") or []
            say(f"   {f}: blocks={[str(b)[:80] for b in blocks]} -> {len((e.get('out') or {}).get('blocks') or [])}")
        elif f.endswith("-prompt.attachment.json"):
            ein = e.get("e") or {}
            say(f"   {f}: type={ein.get('type')} text={str((e.get('r') or {}).get('text'))[:90]!r} -> "
                f"{'dropped' if (e.get('out') or {}).get('text') is None else 'kept'}")
        elif "plugin-compact" in f:
            say(f"   {f}: {json.dumps({k: v for k, v in e.items() if k != 'file'})[:400]}")


def rows_only_checks(name: str, reqs: list[dict], sessions: dict[str, str]):
    """Q2, the older way: user/assistant rows only."""
    res = []
    for r in reqs:
        if r.get("kind") != "main":
            continue
        snaps = r.get("sessions") or {}
        sid = session_of(r)
        snap = next((v for k, v in snaps.items() if sid and sid in k), None)
        final = next((v for k, v in sessions.items() if sid and sid in k), None)
        wire = [R.as_blocks(m) for m in R.strip_cache(r["json"].get("messages") or [])]
        out = {"seq": r["seq"], "wire_roles": "".join(m["role"][0] for m in wire)}
        for label, text in (("snapshot", snap), ("final", final)):
            if text is None:
                out[label] = "no file"
                continue
            lines = [json.loads(x) for x in text.splitlines() if x.strip()]
            got = rows_only_upto(lines, wire)
            out[label] = {"rows_roles": "".join(m["role"][0] for m in got),
                          "equal": got == wire,
                          "first_difference": R.first_difference(wire, got)}
        res.append(out)
    for o in res:
        say("   ", json.dumps(o, default=str)[:700])
    DATA.setdefault(name, {})["rows_only"] = res


def rows_only_upto(lines, wire):
    msgs = R.rows_only_messages(lines)
    # Cut the rows-only list at the number of non-system wire messages, so a
    # later turn already in the final file does not count as a difference.
    n = sum(1 for m in wire if m["role"] != "system")
    return msgs[:n] if len(msgs) > n else msgs


def stability_checks(name: str, reqs: list[dict]):
    """Q3: is request N's history unchanged in request N+1?"""
    by_sess: dict = {}
    for r in reqs:
        if r.get("kind") == "main":
            by_sess.setdefault(session_of(r), []).append(r)
    res = []
    for sid, rs in by_sess.items():
        for a, b in zip(rs, rs[1:]):
            ma, mb = a["json"].get("messages") or [], b["json"].get("messages") or []
            sa, sb = R.strip_cache(ma), R.strip_cache(mb)
            prefix_norm = [R.as_blocks(m) for m in sa] == [R.as_blocks(m) for m in sb[:len(sa)]]
            prefix_bytes = all(json.dumps(x, separators=(",", ":"), ensure_ascii=False)
                               == json.dumps(y, separators=(",", ":"), ensure_ascii=False)
                               for x, y in zip(sa, sb[:len(sa)])) and len(sb) >= len(sa)
            flips = [i for i, (x, y) in enumerate(zip(sa, sb)) if isinstance(x.get("content"), str)
                     != isinstance(y.get("content"), str)]
            marks_a = [i for i, m in enumerate(ma) if "cache_control" in json.dumps(m)]
            marks_b = [i for i, m in enumerate(mb) if "cache_control" in json.dumps(m)]
            o = {"from": a["seq"], "to": b["seq"], "len": [len(ma), len(mb)], "prefix_normalised": prefix_norm,
                 "prefix_bytes_without_markers": prefix_bytes, "string_list_flips_at": flips,
                 "marked_messages": [marks_a, marks_b],
                 "system_same": a["json"].get("system") == b["json"].get("system"),
                 "tools_same": a["json"].get("tools") == b["json"].get("tools")}
            if not prefix_norm:
                o["first_difference"] = R.first_difference([R.as_blocks(m) for m in sa],
                                                           [R.as_blocks(m) for m in sb[:len(sa)]])
            res.append(o)
    for o in res:
        say("   ", json.dumps(o, default=str)[:700])
    DATA.setdefault(name, {})["stability"] = res


def mod_view_checks(name: str, reqs: list[dict], evs: list[dict]):
    """Does $.session.messages({as:"api"}) at turn.step equal the wire?"""
    # The k-th turn.step the mod saw (processes in start order) is matched
    # with the k-th main request the stand-in received; no subagents run here.
    steps = [e for e in evs if e["file"].endswith("-turn.step.json")]
    mains = [r for r in reqs if r.get("kind") == "main"]
    res = []
    for st, r in zip(steps, mains):
        api = st.get("api") or []
        api_n = [R.as_blocks(m) for m in R.strip_cache(api)]
        wire = [R.as_blocks(m) for m in R.strip_cache(r["json"].get("messages") or [])]
        no_sys = [m for m in wire if m["role"] != "system"]
        o = {"step": st["file"], "seq": r["seq"], "messageCount": (st.get("e") or {}).get("messageCount"),
             "api_len": len(api), "wire_len": len(wire), "wire_len_without_system_turns": len(no_sys),
             "equal_to_wire": api_n == wire, "equal_to_wire_without_system_turns": api_n == no_sys}
        if not o["equal_to_wire_without_system_turns"]:
            o["first_difference_vs_wire_without_system_turns"] = R.first_difference(no_sys, api_n)
        ctx = ((st.get("usage") or {}).get("context") or {})
        o["usage_context"] = {k: v for k, v in ctx.items() if not isinstance(v, (list, dict))}
        res.append(o)
    for o in res:
        say("   ", json.dumps(o, default=str)[:800])
    DATA.setdefault(name, {})["mod_view"] = res


def stream_summary(name: str, out: Path):
    for f in sorted(out.glob("*.stdout.jsonl")):
        seq = []
        for line in f.read_text().splitlines():
            ev = json.loads(line)["event"]
            t = ev.get("type")
            sub = ev.get("subtype") or (ev.get("event") or {}).get("type") or ""
            if t == "assistant":
                sub = ",".join(b.get("type", "?") for b in (ev.get("message") or {}).get("content") or [])
            if t == "user":
                c = (ev.get("message") or {}).get("content")
                sub = "text" if isinstance(c, str) else ",".join(b.get("type", "?") for b in c or [])
                if ev.get("isReplay"):
                    sub += "(replay)"
            seq.append(f"{t}{':' + sub if sub else ''}")
        compact = []
        for s in seq:
            if compact and compact[-1][0] == s:
                compact[-1][1] += 1
            else:
                compact.append([s, 1])
        say(f"  {f.name}: " + " ".join(f"{s}x{n}" if n > 1 else s for s, n in compact)[:1500])


def compaction_summary(name: str, reqs: list[dict], journals: dict, evs: list[dict]):
    kinds = [r.get("kind") for r in reqs]
    say(f"  request kinds in order: {' '.join(k or '?' for k in kinds)}")
    for e in evs:
        if "session.compact" in e["file"]:
            ein = e.get("e") or {}
            res = e.get("result")
            msgs = ein.get("messages") or (res or {}).get("messages") or []
            say(f"   {e['file']}: mode={e.get('mode')} trigger={ein.get('trigger')} cut={e.get('cut')} "
                f"messages={len(msgs)} handles={[str(m.get('handle'))[:14] for m in msgs][:12]}"
                + (f" result_keys={list(res.keys()) if isinstance(res, dict) else res}" if "result" in e else ""))
    for k, j in journals.items():
        if not j.boundaries:
            continue
        b = j.boundaries[-1]
        before = [x for x in j.lines[:b] if x.get("type") in ("user", "assistant")]
        after = [x for x in j.lines[b:] if x.get("type") in ("user", "assistant")]
        bl = j.lines[b]
        say(f"  boundary line {b}: {json.dumps({k2: v for k2, v in bl.items() if k2 not in ('message',)}, default=str)[:500]}")
        before_ids = {x.get("uuid") for x in before}

        def ids(x):
            m = x.get("message") or {}
            c = m.get("content")
            blocks = c if isinstance(c, list) else []
            return {"uuid": (x.get("uuid") or "")[:8], "parent": (x.get("parentUuid") or "")[:8],
                    "msg_id": m.get("id"), "role": m.get("role"),
                    "tool_ids": [b.get("id") or b.get("tool_use_id") for b in blocks
                                 if b.get("type") in ("tool_use", "tool_result")],
                    "isCompactSummary": x.get("isCompactSummary"), "isVisibleInTranscriptOnly":
                        x.get("isVisibleInTranscriptOnly"), "uuid_seen_before": x.get("uuid") in before_ids,
                    "content_hash": R.message_hash({"role": m.get("role"), "content": c})[:10],
                    "text": (c if isinstance(c, str) else " | ".join(brief_block(b) for b in blocks))[:90]}
        say(f"  rows after the boundary ({len(after)}):")
        for x in after[:14]:
            say("    ", json.dumps(ids(x)))
        before_hashes = {R.message_hash({"role": (x.get("message") or {}).get("role"),
                                         "content": (x.get("message") or {}).get("content")}): x for x in before}
        same = [ids(x)["uuid"] for x in after
                if R.message_hash({"role": (x.get("message") or {}).get("role"),
                                   "content": (x.get("message") or {}).get("content")}) in before_hashes]
        say(f"  rows after the boundary whose content equals a row before it: {same}")


def surface_summary(name: str, reqs: list[dict], out: Path):
    for r in reqs:
        if r.get("kind") not in ("main", "side"):
            continue
        b = r["json"]
        tools = [t.get("name") for t in b.get("tools") or []]
        system = [(s.get("text") or "")[:110].replace("\n", "\\n") for s in b.get("system") or []]
        msgs = b.get("messages") or []
        first = msgs[0] if msgs else {}
        fc = first.get("content")
        firsts = [fc[:200]] if isinstance(fc, str) else [brief_block(x) if x.get("type") != "text"
                                                         else (x.get("text") or "")[:200].replace("\n", "\\n")
                                                         for x in fc or []]
        sys_turns = [(m.get("content") if isinstance(m.get("content"), str) else
                      " ".join((x.get("text") or "") for x in m.get("content") or []))[:300].replace("\n", "\\n")
                     for m in msgs if m.get("role") == "system"]
        say(f"  seq {r['seq']} kind={r.get('kind')} tools={tools}")
        say(f"     system blocks: {system}")
        say(f"     first message blocks: {firsts}")
        say(f"     system turns: {sys_turns}")
        say(f"     top-level keys: {list(b.keys())}; metadata={json.dumps(b.get('metadata'))[:200]}")
    mcp = out / "mcp.log"
    if mcp.exists():
        say(f"  mcp methods: {[json.loads(x).get('method') for x in mcp.read_text().splitlines()]}")


def scan_personal(name: str, reqs: list[dict]):
    pats = {"email": re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")}
    found = Counter()
    for r in reqs:
        for k, p in pats.items():
            for m in p.findall(r.get("body", "")):
                found[m] += 1
    say(f"  e-mail-like strings in request bodies: {dict(found)}")


def notes_summary(out: Path):
    f = out / "notes.json"
    if not f.exists():
        return
    for n in json.loads(f.read_text()):
        w = n.pop("what")
        n.pop("t", None)
        if w in ("stream-start", "print-run"):
            continue
        say(f"   note: {w} {json.dumps(n, default=str)[:600]}")


def debug_grep(out: Path, pats: list[str], limit=12):
    for f in sorted(out.glob("*.debug.log")):
        hits = []
        for line in f.read_text(errors="replace").splitlines():
            if any(p in line for p in pats):
                hits.append(line[:400])
        for h in hits[:limit]:
            say(f"   {f.name}: {h}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("runs", type=Path)
    ap.add_argument("--json", type=Path)
    a = ap.parse_args()
    for d in sorted(p for p in a.runs.iterdir() if p.is_dir()):
        out = d / "out"
        name = d.name
        reqs = load_requests(out)
        sessions = final_sessions(out)
        evs = mod_events(out)
        say("=" * 100)
        say(f"SCENARIO {name}: {len(reqs)} requests; kinds {dict(Counter(r.get('kind') for r in reqs))}; "
            f"mod events {len(evs)} ({dict(Counter(e['file'].split('/')[-1][5:-5] for e in evs))})")
        notes_summary(out)
        say(" stream-json event sequence:")
        stream_summary(name, out)
        say(" mod / plugin lines in the debug logs:")
        debug_grep(out, ["spike-mod", "CCSPIKE session.compact", "hooks module", "type root"], limit=8)
        say(" Q2 journal reconstruction (per main request):")
        journals = journal_checks(name, reqs, sessions)
        say(" when the journal entry reached the file (ms after the request arrived):")
        timeline_checks(name, reqs, journals, out)
        say(" Q2 rows-only reconstruction (per main request):")
        rows_only_checks(name, reqs, sessions)
        say(" Q3 request-to-request stability:")
        stability_checks(name, reqs)
        say(" mod's $.session.messages({as:'api'}) at turn.step vs the wire:")
        mod_view_checks(name, reqs, evs)
        say(" what the mod saw injected (prompt.compose / prompt.context / prompt.attachment):")
        mod_injection_summary(name, evs)
        if name.startswith("compact") or name.startswith("auto"):
            say(" compaction:")
            compaction_summary(name, reqs, journals, evs)
            debug_grep(out, ["autocompact:", "Reactive compact", "session.compact (", "hook failed"], limit=10)
        if name in ("surface", "surfacestrip", "print-mode", "stream-basic", "interactive"):
            say(" surface:")
            surface_summary(name, reqs, out)
        scan_personal(name, reqs)
    print("\n".join(OUT))
    if a.json:
        a.json.write_text(json.dumps(DATA, indent=1, default=str))


if __name__ == "__main__":
    main()
