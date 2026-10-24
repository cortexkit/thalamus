#!/usr/bin/env python3
"""Turn the scaling benchmark's raw run folders into `report.json` and `report.md`.

    python3 probes/opencode-scaling/report.py <evidence dir>

Each `<mode>-n<N>/` folder written by `drive.py stock` or the module's
`real_opencode1_scaling_step_cost` test is cut into model steps. The fake model saw
every step's request, so step boundaries are its timestamps:

- a turn's first step runs from the prompt being sent to its first model request;
- every later step runs from the previous model answer being fully written to the
  next request. That is OpenCode's own step: storing the answer, running the tool,
  reloading the session, running plugin hooks, and building the next request.

The transform-hook calls and the module's shim-step requests that started inside a
step's window belong to that step. All timestamps are wall-clock times from the same
machine, so the plugin's, the module's and the fake model's clocks agree.

`stock` is OpenCode 1.18.35 with no plugin. Its growth with N is OpenCode's own: it
reads the session's whole history on every step (`MessageV2.stream`,
packages/opencode/src/session/message-v2.ts:482-503), so it is reported as OpenCode's
baseline and never counted against the runner.
"""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

HOOK_TARGET_MS = 10.0
MEDIAN_RATIO_LIMIT = 2.0


def percentile(values: list[float], fraction: float) -> float | None:
    """Linear-interpolated percentile; None for no values."""
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = fraction * (len(ordered) - 1)
    low, high = math.floor(rank), math.ceil(rank)
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def summary(values: list[float]) -> dict:
    return {"count": len(values), "p50": percentile(values, 0.5), "p99": percentile(values, 0.99),
            "max": max(values) if values else None,
            "mean": sum(values) / len(values) if values else None}


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def add(total: dict, counters: dict) -> None:
    for key, value in counters.items():
        if isinstance(value, (int, float)):
            total[key] = total.get(key, 0) + value


def steps_of(folder: Path) -> dict:
    """One run folder cut into measured steps."""
    meta = json.loads((folder / "meta.json").read_text())
    model = read_json(folder / "model.json")
    requests = (model or {}).get("requests") or []
    hooks = read_jsonl(folder / "hooks.jsonl")
    module = read_json(folder / "module.json") or {}
    shim_steps = module.get("steps") or []
    nextest = read_json(folder / "nextest.json")
    steps = []
    for prompt in meta.get("prompts", []):
        label = prompt["label"]
        turn = sorted((r for r in requests if r["kind"] == "turn" and r["label"] == label),
                      key=lambda r: r["arrive_ns"])
        start = prompt["sent_ns"]
        for index, request in enumerate(turn):
            end = request["arrive_ns"]
            inside = [h for h in hooks if start < h["start_ms"] * 1_000_000 <= end]
            shims = [s for s in shim_steps if start < s["start_ns"] <= end]
            counters: dict = {}
            for shim in shims:
                add(counters, shim.get("counters", {}))
                add(counters, {"shim_request_bytes": shim.get("request_bytes", 0),
                               "shim_response_bytes": shim.get("response_bytes", 0)})
            rss = request.get("rss_kb") or {}
            steps.append({
                "label": label, "step": index, "answer": request["answer"],
                "wall_ms": (end - start) / 1e6,
                "hook_ms": sum(h["hook_ms"] for h in inside) if inside else None,
                "hook_calls": len(inside), "hook_failed": sum(1 for h in inside if not h.get("ok")),
                "shim_requests": len(shims),
                "module_ms": sum(s["elapsed_ns"] for s in shims) / 1e6 if shims else None,
                "module": counters if shims else None,
                "request_bytes": request["body_bytes"], "request_messages": request["messages"],
                "opencode_rss_kb": rss.get("opencode"), "module_rss_kb": rss.get("module"),
            })
            start = request["done_ns"]
    failures = [p for p in meta.get("prompts", []) if not prompt_ok(p, meta["mode"])]
    return {"mode": meta["mode"], "n": meta["n"], "meta": meta, "steps": steps, "failures": failures,
            "unwired": len(unwired(shim_steps)), "shim_steps": len(shim_steps), "nextest": nextest}


def read_json(path: Path):
    """The file's JSON value, or None when it is missing or holds nothing."""
    if not path.exists():
        return None
    text = path.read_text().strip()
    return json.loads(text) if text else None


def unwired(shim_steps: list[dict]) -> list[dict]:
    """Model steps the module completed (a final page answered 200) that recorded no runner
    work at all. Today's runner reads the host's history on every step and stores what it
    was sent, so these mean the counters were not connected to the step path. A record
    without a status predates status recording and counts as completed."""
    return [s for s in shim_steps
            if s.get("final") and s.get("status", 200) == 200
            and not any(v for v in (s.get("counters") or {}).values())]


def prompt_ok(prompt: dict, mode: str) -> bool:
    if "state" in prompt:
        return prompt["state"] == "completed"
    return prompt.get("status") == 200 and not prompt.get("error")


def outcome_of(run: dict) -> tuple[str, str]:
    """How the run ended, and why, from its own record and nextest's."""
    meta = run["meta"]
    outcome = meta.get("outcome", "completed" if not run["failures"] else "turn_failed")
    cause = meta.get("cause") or ""
    if outcome == "running":
        exit_code = (run.get("nextest") or {}).get("exit_code")
        outcome = "stopped"
        cause = ("the run was stopped from outside before it ended"
                 + (f" (nextest exit {exit_code})" if exit_code is not None else ""))
    return outcome, cause


def rss_summary(values: list) -> dict | None:
    known = [v for v in values if v is not None]
    if not known:
        return None
    return {"first_kb": known[0], "last_kb": known[-1], "max_kb": max(known),
            "growth_kb": known[-1] - known[0]}


def describe(run: dict) -> dict:
    steps = run["steps"]
    later = [s for s in steps if s["step"] > 0]
    hooks = [s["hook_ms"] for s in steps if s["hook_ms"] is not None]
    module_keys = sorted({k for s in steps if s["module"] for k in s["module"]})
    outcome, cause = outcome_of(run)
    return {
        "mode": run["mode"], "n": run["n"], "steps": len(steps),
        "expected_steps": run["meta"]["k"] * run["meta"]["turns"],
        "outcome": outcome, "cause": cause, "build": run["meta"].get("build"),
        "nextest": run.get("nextest"),
        "shim_steps": run["shim_steps"], "unwired_steps": run["unwired"],
        "failed_prompts": len(run["failures"]),
        "wall_ms": summary([s["wall_ms"] for s in steps]),
        "wall_ms_after_tool": summary([s["wall_ms"] for s in later]),
        "hook_ms": summary(hooks) if run["mode"] == "runner" else None,
        "hook_failures": sum(s["hook_failed"] for s in steps),
        "module_ms": summary([s["module_ms"] for s in steps if s["module_ms"] is not None])
        if run["mode"] == "runner" else None,
        "module_per_step_p50": {k: percentile([s["module"].get(k, 0) for s in steps if s["module"]], 0.5)
                                for k in module_keys} if module_keys else None,
        "module_per_step_max": {k: max(s["module"].get(k, 0) for s in steps if s["module"])
                                for k in module_keys} if module_keys else None,
        "opencode_rss": rss_summary([s["opencode_rss_kb"] for s in steps]),
        "module_rss": rss_summary([s["module_rss_kb"] for s in steps]),
        "adopt": run["meta"].get("adopt"),
    }


def ratio(large, small):
    if large is None or small is None or small == 0:
        return None
    return large / small


def compare(rows: list[dict]) -> list[dict]:
    """For each mode, the largest N against the smallest."""
    out = []
    for mode in ("stock", "runner"):
        runs = sorted((r for r in rows if r["mode"] == mode), key=lambda r: r["n"])
        if len(runs) < 2:
            continue
        small, large = runs[0], runs[-1]
        entry = {"mode": mode, "small_n": small["n"], "large_n": large["n"],
                 "median_step_ratio": ratio(large["wall_ms"]["p50"], small["wall_ms"]["p50"]),
                 "median_step_ratio_after_tool": ratio(large["wall_ms_after_tool"]["p50"],
                                                       small["wall_ms_after_tool"]["p50"])}
        if mode == "stock":
            entry["note"] = ("OpenCode's own baseline: stock 1.18.35 reads the whole session on "
                             "every step (message-v2.ts:482-503); not the runner's cost")
        else:
            entry["hook_p50_ratio"] = ratio(large["hook_ms"]["p50"], small["hook_ms"]["p50"])
            entry["module_rss_growth_kb"] = {r["n"]: (r["module_rss"] or {}).get("growth_kb") for r in runs}
        entry["opencode_rss_growth_kb"] = {r["n"]: (r["opencode_rss"] or {}).get("growth_kb") for r in runs}
        out.append(entry)
    stock = {r["n"]: r for r in rows if r["mode"] == "stock"}
    for row in rows:
        if row["mode"] == "runner" and row["n"] in stock:
            row["added_over_stock_p50_ms"] = row["wall_ms"]["p50"] - stock[row["n"]]["wall_ms"]["p50"] \
                if row["wall_ms"]["p50"] is not None and stock[row["n"]]["wall_ms"]["p50"] is not None else None
    return out


def checks(rows: list[dict], comparisons: list[dict]) -> list[dict]:
    """The targets, each marked pass, fail, or unknown when evidence is missing."""
    out = []
    for row in rows:
        out.append({"check": f"{row['mode']} run at N={row['n']} ran to the end",
                    "value": row["outcome"] + (f": {row['cause']}" if row["cause"] else ""),
                    "result": "pass" if row["outcome"] == "completed" else "fail"})
        if row["mode"] != "runner":
            continue
        survivors = (row.get("nextest") or {}).get("survivors")
        if survivors is not None:
            out.append({"check": f"no OpenCode server outlived the runner run at N={row['n']}",
                        "value": f"{len(survivors)} processes left running (reported, not killed)",
                        "result": "fail" if survivors else "pass"})
        connected = row["unwired_steps"] == 0 and (row["steps"] == 0 or row["shim_steps"] > 0)
        out.append({"check": f"module counters connected to the step path at N={row['n']}",
                    "value": f"{row['shim_steps']} shim step requests, "
                             f"{row['unwired_steps']} completed steps with no runner work",
                    "result": "pass" if connected else "fail"})
        for key in ("p50", "p99"):
            value = row["hook_ms"][key] if row["hook_ms"] else None
            out.append({"check": f"hook {key} <= {HOOK_TARGET_MS:g} ms at N={row['n']}", "value": value,
                        "result": "unknown" if value is None else ("pass" if value <= HOOK_TARGET_MS else "fail")})
        out.append({"check": f"every measured step completed at N={row['n']}",
                    "value": f"{row['steps']}/{row['expected_steps']} steps, {row['failed_prompts']} failed turns",
                    "result": "pass" if row["steps"] == row["expected_steps"] and not row["failed_prompts"] else "fail"})
    for entry in comparisons:
        if entry["mode"] != "runner":
            continue
        for key, label in (("median_step_ratio", "OpenCode step median (includes OpenCode's own baseline)"),
                           ("hook_p50_ratio", "transform hook median")):
            value = entry.get(key)
            out.append({"check": f"{label} N={entry['large_n']} / N={entry['small_n']} <= {MEDIAN_RATIO_LIMIT:g}",
                        "value": value,
                        "result": "unknown" if value is None else ("pass" if value <= MEDIAN_RATIO_LIMIT else "fail")})
    return out


def fmt(value, digits: int = 1) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def mib(kb) -> str:
    return "—" if kb is None else f"{kb / 1024:.0f}"


def markdown(report: dict) -> str:
    lines = ["# OpenCode scaling benchmark", "",
             "Step = OpenCode's work between one model answer and the next model request "
             "(a turn's first step starts at the prompt). `stock` is OpenCode 1.18.35 with no "
             "plugin: **OpenCode's own baseline**, since stock 1.18.35 reads the whole session on "
             "every step (`message-v2.ts:482-503`); that cost is not ours. `runner` adds our plugin "
             "and the module's runner; *hook* is the time inside our transform hook.", "",
             "| mode | N | outcome | build | steps | step p50 ms | step p99 ms | added over stock p50 ms "
             "| hook p50 ms | hook p99 ms | module p50 ms | OpenCode RSS first→last (max) MiB "
             "| module RSS first→last (max) MiB |",
             "|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|"]
    for row in report["runs"]:
        hook = row["hook_ms"] or {}
        module = row["module_ms"] or {}
        oc, mod = row["opencode_rss"] or {}, row["module_rss"] or {}
        mode = "stock (OpenCode baseline)" if row["mode"] == "stock" else "runner + plugin"
        lines.append(
            f"| {mode} | {row['n']:,} | {row['outcome']} | {row['build'] or '—'} "
            f"| {row['steps']}/{row['expected_steps']} | {fmt(row['wall_ms']['p50'])} "
            f"| {fmt(row['wall_ms']['p99'])} | {fmt(row.get('added_over_stock_p50_ms'))} "
            f"| {fmt(hook.get('p50'), 2)} | {fmt(hook.get('p99'), 2)} | {fmt(module.get('p50'), 2)} "
            f"| {mib(oc.get('first_kb'))}→{mib(oc.get('last_kb'))} ({mib(oc.get('max_kb'))}) "
            f"| {mib(mod.get('first_kb'))}→{mib(mod.get('last_kb'))} ({mib(mod.get('max_kb'))}) |")
    stopped = [row for row in report["runs"] if row["outcome"] != "completed"]
    if stopped:
        lines += ["", "## Runs that did not run to the end", ""]
        for row in stopped:
            lines.append(f"- {row['mode']} N={row['n']:,}: **{row['outcome']}**: {row['cause'] or 'no cause recorded'}")
    lines += ["", "## Large N against small N", "",
              "| mode | N | median step ratio | ratio after tool steps | hook median ratio | note |",
              "|---|---|---:|---:|---:|---|"]
    for entry in report["comparisons"]:
        lines.append(f"| {entry['mode']} | {entry['large_n']:,} / {entry['small_n']:,} "
                     f"| {fmt(entry['median_step_ratio'], 2)} | {fmt(entry['median_step_ratio_after_tool'], 2)} "
                     f"| {fmt(entry.get('hook_p50_ratio'), 2)} | {entry.get('note', '')} |")
    keys = sorted({k for row in report["runs"] for k in (row["module_per_step_p50"] or {})})
    if keys:
        lines += ["", "## Module counters per step (p50 / max)", "",
                  "| N | " + " | ".join(keys) + " |", "|---:|" + "---:|" * len(keys)]
        for row in report["runs"]:
            if row["module_per_step_p50"]:
                lines.append(f"| {row['n']:,} | " + " | ".join(
                    f"{fmt(row['module_per_step_p50'].get(k), 0)} / {fmt(row['module_per_step_max'].get(k), 0)}"
                    for k in keys) + " |")
    lines += ["", "## Targets", "", "| check | value | result |", "|---|---|---|"]
    for check in report["checks"]:
        lines.append(f"| {check['check']} | {fmt(check['value'], 2)} | {check['result']} |")
    adopted = [row for row in report["runs"] if row.get("adopt")]
    if adopted:
        lines += ["", "## Seeded history handed to the runner (not measured)", ""]
        for row in adopted:
            lines.append(f"- N={row['n']:,}: {json.dumps(row['adopt'])}")
    return "\n".join(lines) + "\n"


def build(out: Path) -> dict:
    runs = [steps_of(folder) for folder in sorted(out.iterdir())
            if folder.is_dir() and (folder / "meta.json").exists()]
    rows = sorted((describe(run) for run in runs), key=lambda r: (r["mode"] != "stock", r["n"]))
    comparisons = compare(rows)
    return {"runs": rows, "comparisons": comparisons, "checks": checks(rows, comparisons),
            "steps": {f"{run['mode']}-n{run['n']}": run["steps"] for run in runs}}


def write(out: Path) -> dict:
    report = build(out)
    (out / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    (out / "report.md").write_text(markdown(report))
    return {"json": out / "report.json", "markdown": out / "report.md"}


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(__doc__.splitlines()[2].strip(), file=sys.stderr)
        sys.exit(2)
    result = write(Path(sys.argv[1]))
    print(f"wrote {result['json']} and {result['markdown']}")
