#!/usr/bin/env python3
"""Driver and checker for real-haiku.sh (run on the operator's machine).

Drives one short stream-json Claude Code session against the real model
through recording_proxy.py, then prints what it measured. See real-haiku.sh
for what is checked and why the stand-in server could not check it.

  python3 real_haiku.py --claude CLAUDE --scratch DIR --proxy-port PORT
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import reader as R  # noqa: E402

PROMPTS = [
    "Use the Bash tool to run `echo spike-ok`. Then reply with exactly one word: done",
    "Reply with exactly one word: second",
    "/compact",
    "Reply with exactly one word: after",
]


def drive(claude: str, scratch: Path, port: int) -> dict:
    cwd = scratch / "cwd"
    cwd.mkdir(exist_ok=True)
    modout = scratch / "mod-events"
    modout.mkdir(exist_ok=True)
    env = dict(os.environ)
    env.update({
        "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{port}",
        "CCSPIKE_OUT": str(modout),
        # The mod answers /compact itself, so no summary request is made. Set
        # CCSPIKE_COMPACT=own-built before running to have the mod rebuild the
        # kept messages from their role, text and tool blocks, leaving out the
        # `handle` tokens that name Claude Code's own stored messages.
        "CCSPIKE_COMPACT": os.environ.get("CCSPIKE_COMPACT") or "own",
        "CCSPIKE_KEEP": "2",
    })
    cmd = [claude, "-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
           "--model", "claude-haiku-5-5", "--autocompact", "100k",
           "--plugin-dir", str(scratch / "mod"),
           "--permission-mode", "dontAsk", "--allowedTools", "Bash(echo:*)",
           "--debug-file", str(scratch / "debug.log")]
    events: list[dict] = []
    cond = threading.Condition()
    p = subprocess.Popen(cmd, cwd=cwd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                         stderr=open(scratch / "stderr.txt", "w"), text=True, bufsize=1)
    out_f = open(scratch / "stdout.jsonl", "w")

    def read():
        for line in p.stdout:  # type: ignore[union-attr]
            line = line.strip()
            if not line:
                continue
            out_f.write(line + "\n")
            out_f.flush()
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            with cond:
                events.append(ev)
                cond.notify_all()
        with cond:
            events.append({"type": "_eof"})
            cond.notify_all()

    threading.Thread(target=read, daemon=True).start()
    turns = []
    for prompt in PROMPTS:
        with cond:
            n = sum(1 for e in events if e.get("type") == "result")
        p.stdin.write(json.dumps({"type": "user", "message": {"role": "user", "content": prompt},  # type: ignore
                                  "parent_tool_use_id": None, "session_id": ""}) + "\n")
        p.stdin.flush()  # type: ignore[union-attr]
        deadline = time.time() + 180
        res = None
        with cond:
            while time.time() < deadline:
                rs = [e for e in events if e.get("type") == "result"]
                if len(rs) > n:
                    res = rs[n]
                    break
                if any(e.get("type") == "_eof" for e in events):
                    break
                cond.wait(1)
        turns.append({"prompt": prompt, "subtype": res and res.get("subtype"), "is_error": res and res.get("is_error"),
                      "result": res and str(res.get("result"))[:80], "session_id": res and res.get("session_id")})
        print(f"turn {prompt[:40]!r}: {turns[-1]['subtype']} {turns[-1]['result']!r}", flush=True)
        if res is None:
            break
    p.stdin.close()  # type: ignore[union-attr]
    try:
        p.wait(60)
    except subprocess.TimeoutExpired:
        p.terminate()
    return {"turns": turns, "events": events}


def mask_email(s: str) -> str:
    user, _, dom = s.partition("@")
    return f"{user[:1]}***@{dom}"


def sse_usage(text: str) -> dict:
    usage: dict = {}
    for line in text.splitlines():
        if not line.startswith("data: "):
            continue
        try:
            d = json.loads(line[6:])
        except json.JSONDecodeError:
            continue
        if d.get("type") == "message_start":
            usage.update((d.get("message") or {}).get("usage") or {})
        elif d.get("type") == "message_delta":
            usage.update(d.get("usage") or {})
    return {k: v for k, v in usage.items() if isinstance(v, int)}


def check(scratch: Path, drove: dict, config_dir: Path):
    report: dict = {"turns": drove["turns"]}
    reqs = [json.loads(x) for x in (scratch / "proxy" / "requests.jsonl").read_text().splitlines() if x.strip()]
    print("\n== requests through the proxy (gateway viability, auth kind, cache use)")
    email_re = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
    emails: dict = {}
    rows = []
    for r in reqs:
        try:
            body = json.loads(r["body"]) if r["body"] else {}
        except json.JSONDecodeError:
            body = {}
        msgs = body.get("messages") or []
        last_user = next((m for m in reversed(msgs) if m.get("role") == "user"), None)
        lt = json.dumps(last_user)[:20000] if last_user else ""
        kind = ("compaction-summary" if "create a detailed summary of the conversation" in lt else
                "main" if body.get("tools") else "side" if r["path"].startswith("/v1/messages") else "other")
        auth = {k: v for k, v in r["headers"].items() if k in ("x-api-key", "authorization")}
        u = sse_usage(r.get("response") or "")
        row = {"seq": r["seq"], "path": r["path"].split("?")[0], "status": r["status"], "kind": kind,
               "auth": auth, "messages": len(msgs), "usage": u}
        rows.append(row)
        print("  ", json.dumps(row))
        for part, obj in (("system", body.get("system")), ("messages", msgs), ("metadata", body.get("metadata")),
                          ("tools", body.get("tools"))):
            for m in email_re.findall(json.dumps(obj) if obj is not None else ""):
                if m.endswith("@anthropic.com"):
                    continue
                emails.setdefault(mask_email(m), set()).add(part)
    report["requests"] = rows
    print("\n== account data in request bodies")
    print("   e-mail-like strings (masked; noreply@anthropic.com left out):",
          {k: sorted(v) for k, v in emails.items()} or "none")
    mains = [(r, json.loads(r["body"])) for r in reqs if r["body"] and json.loads(r["body"]).get("tools")]
    if mains:
        r0, b0 = mains[0]
        md = b0.get("metadata") or {}
        try:
            uid = json.loads(md.get("user_id") or "{}")
        except json.JSONDecodeError:
            uid = {"raw": "not JSON"}
        print("   metadata.user_id fields:", {k: ("<set>" if v else "<empty>") for k, v in uid.items()})
        print("   system blocks (first 90 chars each):",
              [(s.get("text") or "")[:90] for s in b0.get("system") or []])
        print("   tools offered:", len(b0.get("tools") or []))
        report["email_like"] = {k: sorted(v) for k, v in emails.items()}
    print("\n== the session file's request journal against the real requests")
    sid = next((t["session_id"] for t in drove["turns"] if t.get("session_id")), None)
    files = glob.glob(str(config_dir / "projects" / "*" / f"{sid}.jsonl")) if sid else []
    print("   session file:", files[0] if files else f"not found for session {sid} under {config_dir}/projects")
    if files:
        j = R.Journal.parse(Path(files[0]).read_text())
        print(f"   api-request entries: {len(j.requests)}, blobs: {len(j.blobs)}, compact boundaries: {len(j.boundaries)}")
        for r, b in mains:
            d = R.wire_digest(b, r["headers"])
            a = next((x for x in j.requests if x.get("requestDigest") == d), None)
            if a is None:
                print(f"   seq {r['seq']}: NOT in the journal")
                continue
            msgs, src = j.messages_of(a["id"])
            same = msgs is not None and [R.as_blocks(m) for m in R.strip_cache(b["messages"])] == \
                [R.as_blocks(m) for m in msgs]
            print(f"   seq {r['seq']}: in the journal (base={str(a.get('base'))[:8]} keep={a.get('keep')} "
                  f"tail={len(a.get('tail') or [])}); messages rebuilt equal: {same}")
        thinking = [blk for _, b in mains for m in b["messages"] if m.get("role") == "assistant"
                    for blk in (m.get("content") if isinstance(m.get("content"), list) else [])
                    if blk.get("type") in ("thinking", "redacted_thinking")]
        print(f"   thinking blocks sent back in later requests: {len(thinking)}"
              f" (with signature: {sum(1 for t in thinking if t.get('signature'))})")
    print("\n== debug log: plugin load, context window, compaction")
    log = (scratch / "debug.log").read_text(errors="replace") if (scratch / "debug.log").exists() else ""
    shown = set()
    for line in log.splitlines():
        if "settled in" in line:
            continue
        if any(p in line for p in ("hooks module spike-mod@inline loaded", "effectiveWindow", "session.compact (",
                                   "spike-mod: ", "not loaded", "allowManagedModsOnly")):
            text = re.sub(r"^\S+ ", "", line)[:220]
            if text not in shown:  # one line per distinct message
                shown.add(text)
                print("  ", text)
    print("\n== what the mod saw at the compaction")
    for f in sorted((scratch / "mod-events").glob("*session.compact*.json")):
        d = json.loads(f.read_text())
        e = d.get("e") or {}
        res = d.get("result") or {}
        print(f"   {f.name}: trigger={e.get('trigger')} messages_in={len(e.get('messages') or [])} "
              f"messages_out={len(res.get('messages') or []) if isinstance(res, dict) else '-'}")
    (scratch / "summary.json").write_text(json.dumps(report, indent=1, default=str))
    print(f"\nfull records stay in {scratch} (they hold what the model was asked and said; do not commit them)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--claude", required=True)
    ap.add_argument("--scratch", required=True, type=Path)
    ap.add_argument("--proxy-port", required=True, type=int)
    ap.add_argument("--config-dir", type=Path,
                    default=Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude"))
    a = ap.parse_args()
    drove = drive(a.claude, a.scratch, a.proxy_port)
    check(a.scratch, drove, a.config_dir)


if __name__ == "__main__":
    main()
