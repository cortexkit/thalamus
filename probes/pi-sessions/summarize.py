#!/usr/bin/env python3
"""Keep compact, labelled evidence from measure.py without repeated tool schemas."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import statistics
import uuid


def text(message):
    content = message.get("content", "")
    return content if isinstance(content, str) else "".join(p.get("text", "") for p in content)


def snapshot(item):
    if not isinstance(item, dict):
        return item
    result = {}
    for key, value in item.items():
        if key == "entries":
            result[key] = [{k: v for k, v in entry.items() if k != "message"} | (
                {"message": {"role": entry["message"]["role"], "text": text(entry["message"])}}
                if "message" in entry else {}) for entry in value]
        elif key == "resume_messages":
            result[key] = {"success": value.get("success"), "messages": [
                {"role": m["role"], "text": text(m)} for m in value.get("data", {}).get("messages", [])]}
        elif isinstance(value, dict):
            result[key] = snapshot(value)
        elif isinstance(value, list):
            result[key] = [snapshot(v) for v in value]
        else:
            result[key] = value
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--chosen-id-supplement", type=Path)
    args = parser.parse_args()
    raw = args.raw.read_bytes()
    data = json.loads(raw)
    if "runner_error" in data:
        raise RuntimeError(data["runner_error"])
    compact = {k: v for k, v in data.items() if k not in ("processes", "requests")}
    compact = snapshot(compact)
    compact["raw_sha256"] = hashlib.sha256(raw).hexdigest()
    compact["processes"] = [{k: v for k, v in p.items() if k not in ("events", "responses", "extension")}
                            for p in data["processes"]]
    compact["explicit_events"] = data["processes"][0]["extension"]
    compact["requests"] = [{"path": r["path"], "body_keys": list(r["body"]),
                            "tools_present": "tools" in r["body"], "tools": r["body"].get("tools"),
                            "user_text": [text(m) for m in r["body"]["messages"] if m["role"] == "user"]}
                           for r in data["requests"]]
    # Keep normal tool names to show declarations arrive when tools are enabled.
    # The no_tools section retains that run's complete model request for comparison.
    for request in compact["requests"]:
        if request["tools"] is not None:
            request["tools"] = [t["function"]["name"] for t in request["tools"]]
    checks = []

    def check(name, condition):
        checks.append({"name": name, "passed": bool(condition)})

    explicit = data["explicit"]
    check("explicit_resume_entries_equal", explicit["after_reply"]["entries"] == explicit["resume"]["entries"])
    check("explicit_resume_id_equal", explicit["before_prompt"]["state"]["data"]["sessionId"] ==
          explicit["resume"]["state"]["data"]["sessionId"])
    compact["generated_uuid_version"] = uuid.UUID(explicit["after_reply"]["entries"][0]["id"]).version
    for chosen in data["chosen_id"]:
        label = chosen["chosen_id"]
        check("chosen_id_preserved_" + label, chosen["ready"]["sessionId"] == label)
        check("chosen_resume_equal_" + label, chosen["after_turn"]["entries"] == chosen["resume"]["entries"])
    shared = data["shared"]["sessions"]
    ids = [s["entries"][0]["id"] for s in shared]
    paths = [s["state"]["data"]["sessionFile"] for s in shared]
    check("four_distinct_shared_ids", len(set(ids)) == 4)
    check("four_distinct_shared_paths", len(set(paths)) == 4)
    for index, session in enumerate(shared):
        rows = session["entries"]
        seen = set()
        whole = rows[0]["type"] == "session" and sum(e["type"] == "session" for e in rows) == 1
        for entry in rows[1:]:
            whole = whole and (entry.get("parentId") is None or entry["parentId"] in seen)
            seen.add(entry["id"])
        users = [text(e["message"]) for e in rows if e.get("message", {}).get("role") == "user"]
        assistants = [e["message"] for e in rows if e.get("message", {}).get("role") == "assistant"]
        check(f"shared_{index}_jsonl_parent_chain_complete", whole)
        check(f"shared_{index}_own_turn_only", users == [f"SHARED_UNIQUE_shared-{index}"] and
              len(assistants) == 1 and text(assistants[0]) == "PROBE_DONE" and assistants[0]["stopReason"] == "stop")
    check("all_40_processes_exit_zero", len(data["processes"]) == 40 and
          all(p["exit_code"] == 0 for p in data["processes"]))
    check("sequential_10_cold_10_warm", Counter(p["label"].split("-")[1] for p in data["timing"]) ==
          {"cold": 10, "warm": 10})
    check("concurrent_4_cold_4_warm", Counter(p["label"].split("-")[1] for p in data["concurrent_timing"]) ==
          {"cold": 4, "warm": 4})
    if args.chosen_id_supplement:
        supplement = json.loads(args.chosen_id_supplement.read_text())
        compact["chosen_id_supplement"] = snapshot({k: v for k, v in supplement.items()
                                                     if k not in ("requests", "processes")})
        compact["chosen_id_supplement"]["processes"] = [
            {k: v for k, v in p.items() if k not in ("events", "responses")} for p in supplement["processes"]]
        check("supplement_4_processes_exit_zero", len(supplement["processes"]) == 4 and
              all(p["exit_code"] == 0 for p in supplement["processes"]))
        for chosen in supplement["chosen_id"]:
            held = chosen["after_turn"]["held_before_reply"]
            check("chosen_file_before_reply_" + chosen["chosen_id"], held["file_exists"] and
                  not any(e.get("message", {}).get("role") == "assistant" for e in held["entries"]))
    compact["integrity_checks"] = checks
    compact["timing_summary"] = {}
    for group, records in (("sequential", data["timing"]), ("concurrent", data["concurrent_timing"])):
        for temperature in ("cold", "warm"):
            selected = [p for p in records if temperature in p["label"]]
            compact["timing_summary"][group + "_" + temperature] = {
                metric: {"min": min(p[metric] for p in selected), "max": max(p[metric] for p in selected),
                         "mean": round(statistics.mean(p[metric] for p in selected), 3)}
                for metric in ("hook_ms", "state_ms")}
            if group == "concurrent":
                starts = [p["started_ns"] for p in selected]
                compact["timing_summary"][group + "_" + temperature]["launch_spread_ms"] = round((max(starts) - min(starts)) / 1e6, 3)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(compact, indent=2) + "\n")
    print(json.dumps({"integrity_checks": Counter("passed" if c["passed"] else "failed" for c in checks),
                      "output_bytes": args.output.stat().st_size, "output": str(args.output),
                      "timing_summary": compact["timing_summary"]}, indent=2))
    return 0 if all(c["passed"] for c in checks) else 1


if __name__ == "__main__":
    raise SystemExit(main())
