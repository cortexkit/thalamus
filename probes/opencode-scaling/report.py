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

The transform-hook calls and the module's requests that started inside a step's window
belong to that step. All timestamps are wall-clock times from the same machine, so the
plugin's, the module's and the fake model's clocks agree.

The acceptance gate compares, on the same scripted model and turns:

1. added cost: the runner at the smallest N against stock OpenCode at that N;
2. no growth: the runner at the largest N (a long session behind the runner's cut,
   leaving a window of W) against the runner at the smallest N (no cut);
3. flat counters: the runner's own per-step counters at both sizes.

`stock` above W is stock OpenCode on a session that ends in a compaction marker its own
import wrote, leaving the same W messages: OpenCode's own cost behind a marker, a
reference that is never counted against the runner.
"""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

HOOK_TARGET_MS = 10.0
# The gate's limits: the runner adds at most this much to stock's median step, and the
# long session's median step is at most this much above the short one's.
ADDED_LIMIT_MS = 10.0
GROWTH_LIMIT_MS = 10.0
# The runner's own cost counters. The gate compares each one's per-step p50 at the smallest
# and largest session lengths; means and maxima are reported alongside.
COST_COUNTERS = ("store_rows_read", "host_history_reads", "store_bytes_written")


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
    return {"count": len(values), "p50": percentile(values, 0.5), "p95": percentile(values, 0.95),
            "p99": percentile(values, 0.99), "max": max(values) if values else None,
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
    test_run = read_json(folder / "run.json")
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
                "hook_messages": max((h.get("messages") or 0 for h in inside), default=None),
                "hook_calls": len(inside), "hook_failed": sum(1 for h in inside if not h.get("ok")),
                "shim_requests": len(shims),
                "module_ms": sum(s["elapsed_ns"] for s in shims) / 1e6 if shims else None,
                "module": counters if shims else None,
                "request_bytes": request["body_bytes"], "request_messages": request["messages"],
                "opencode_rss_kb": rss.get("opencode"), "module_rss_kb": rss.get("module"),
            })
            start = request["done_ns"]
    failures = [p for p in meta.get("prompts", []) if not prompt_ok(p, meta["mode"])]
    # Every module request recorded from the start of measurement, whichever step window
    # it fell in: batches the shim sends after a step still count.
    totals: dict = {}
    for shim in shim_steps:
        add(totals, shim.get("counters", {}))
    return {"mode": meta["mode"], "n": meta["n"], "meta": meta, "steps": steps, "failures": failures,
            "unwired": len(unwired(shim_steps)), "shim_steps": len(shim_steps), "test_run": test_run,
            "totals": totals, "connected": any(any(v for v in (s.get("counters") or {}).values()
                                                   if isinstance(v, (int, float)))
                                               for s in shim_steps)}


def read_json(path: Path):
    """The file's JSON value, or None when it is missing or holds nothing."""
    if not path.exists():
        return None
    text = path.read_text().strip()
    return json.loads(text) if text else None


def unwired(shim_steps: list[dict]) -> list[dict]:
    """Module requests that answered a final page 200 yet recorded no runner work. The
    window runner may do no store work on a step's own request (finished messages arrive
    later as batches), so these are reported; only a run with no work recorded anywhere
    means the counters were not connected. A record without a status counts as 200."""
    return [s for s in shim_steps
            if s.get("final") and s.get("status", 200) == 200
            and not any(v for v in (s.get("counters") or {}).values())]


def prompt_ok(prompt: dict, mode: str) -> bool:
    if "state" in prompt:
        return prompt["state"] == "completed"
    return prompt.get("status") == 200 and not prompt.get("error")


def outcome_of(run: dict) -> tuple[str, str]:
    """How the run ended, and why, from its own record and the driver's."""
    meta = run["meta"]
    outcome = meta.get("outcome", "completed" if not run["failures"] else "turn_failed")
    cause = meta.get("cause") or ""
    if outcome == "running":
        exit_code = (run.get("test_run") or {}).get("exit_code")
        outcome = "stopped"
        cause = ("the run was stopped from outside before it ended"
                 + (f" (test exit {exit_code})" if exit_code is not None else ""))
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
    module_keys = sorted({k for s in steps if s["module"] for k in s["module"]} | set(run["totals"]))
    runner = run["mode"] == "runner"
    # A step with no module request in its window did no recorded work: it counts as zero.
    per_step = {k: [(s["module"] or {}).get(k, 0) for s in steps] for k in module_keys}
    outcome, cause = outcome_of(run)
    return {
        "mode": run["mode"], "n": run["n"], "w": run["meta"].get("w"),
        "history": run["meta"].get("history", "import"), "steps": len(steps),
        "expected_steps": run["meta"]["k"] * run["meta"]["turns"],
        "outcome": outcome, "cause": cause, "build": run["meta"].get("build"),
        "test_run": run.get("test_run"),
        "shim_steps": run["shim_steps"], "unwired_steps": run["unwired"],
        "connected": run["connected"],
        "failed_prompts": len(run["failures"]),
        "wall_ms": summary([s["wall_ms"] for s in steps]),
        "wall_ms_after_tool": summary([s["wall_ms"] for s in later]),
        "hook_ms": summary(hooks) if runner else None,
        "hook_messages": summary([s["hook_messages"] for s in steps if s["hook_messages"] is not None])
        if runner else None,
        "request_messages": summary([s["request_messages"] for s in steps]),
        "hook_failures": sum(s["hook_failed"] for s in steps),
        "module_ms": summary([s["module_ms"] for s in steps if s["module_ms"] is not None])
        if runner else None,
        "module_per_step_p50": {k: percentile(v, 0.5) for k, v in per_step.items()} if steps and module_keys else None,
        "module_per_step_max": {k: max(v) for k, v in per_step.items()} if steps and module_keys else None,
        # Everything recorded during measurement divided by the measured steps.
        "module_per_step_mean": {k: run["totals"].get(k, 0) / len(steps) for k in module_keys}
        if steps and module_keys else None,
        "opencode_rss": rss_summary([s["opencode_rss_kb"] for s in steps]),
        "module_rss": rss_summary([s["module_rss_kb"] for s in steps]),
        "adopt": run["meta"].get("adopt"),
    }


def ratio(large, small):
    if large is None or small is None or small == 0:
        return None
    return large / small


def difference(large, small):
    if large is None or small is None:
        return None
    return large - small


def compare(rows: list[dict]) -> list[dict]:
    """The gate's comparisons: the runner against stock at the smallest N, and the runner
    at its largest N against its smallest. Stock's own large-against-small is a reference."""
    out = []
    stock = {r["n"]: r for r in rows if r["mode"] == "stock"}
    runner = sorted((r for r in rows if r["mode"] == "runner"), key=lambda r: r["n"])
    for row in runner:
        base = stock.get(row["n"])
        row["added_over_stock_p50_ms"] = difference(row["wall_ms"]["p50"], base["wall_ms"]["p50"]) \
            if base else None
    if runner and runner[0]["n"] in stock:
        small, base = runner[0], stock[runner[0]["n"]]
        out.append({"kind": "added", "label": f"runner N={small['n']:,} vs stock N={small['n']:,}",
                    "n": small["n"],
                    "p50_ms": difference(small["wall_ms"]["p50"], base["wall_ms"]["p50"]),
                    "p95_ms": difference(small["wall_ms"]["p95"], base["wall_ms"]["p95"]),
                    "p50_after_tool_ms": difference(small["wall_ms_after_tool"]["p50"],
                                                    base["wall_ms_after_tool"]["p50"])})
    if len(runner) >= 2:
        small, large = runner[0], runner[-1]
        out.append({"kind": "growth", "label": f"runner N={large['n']:,} vs runner N={small['n']:,}",
                    "small_n": small["n"], "large_n": large["n"],
                    "p50_ms": difference(large["wall_ms"]["p50"], small["wall_ms"]["p50"]),
                    "p95_ms": difference(large["wall_ms"]["p95"], small["wall_ms"]["p95"]),
                    "p50_after_tool_ms": difference(large["wall_ms_after_tool"]["p50"],
                                                    small["wall_ms_after_tool"]["p50"]),
                    "median_ratio": ratio(large["wall_ms"]["p50"], small["wall_ms"]["p50"]),
                    "hook_p50_ms": difference((large["hook_ms"] or {}).get("p50"),
                                              (small["hook_ms"] or {}).get("p50")),
                    "counters": {key: {"small": {stat: (small[f"module_per_step_{stat}"] or {}).get(key)
                                                 for stat in ("p50", "mean", "max")},
                                       "large": {stat: (large[f"module_per_step_{stat}"] or {}).get(key)
                                                 for stat in ("p50", "mean", "max")}}
                                 for key in COST_COUNTERS},
                    "module_rss_growth_kb": {r["n"]: (r["module_rss"] or {}).get("growth_kb")
                                             for r in (small, large)}})
    if len(stock) >= 2:
        small, large = stock[min(stock)], stock[max(stock)]
        out.append({"kind": "stock_reference",
                    "label": f"stock N={large['n']:,} behind an imported marker vs stock N={small['n']:,}",
                    "small_n": small["n"], "large_n": large["n"],
                    "p50_ms": difference(large["wall_ms"]["p50"], small["wall_ms"]["p50"]),
                    "p95_ms": difference(large["wall_ms"]["p95"], small["wall_ms"]["p95"]),
                    "note": "OpenCode's own cost; never counted against the runner"})
    return out


def within(value, limit: float) -> str:
    return "unknown" if value is None else ("pass" if value <= limit else "fail")


def checks(rows: list[dict], comparisons: list[dict]) -> list[dict]:
    """The targets, each marked pass, fail, or unknown when evidence is missing."""
    out = []
    for row in rows:
        out.append({"check": f"{row['mode']} run at N={row['n']} ran to the end",
                    "value": row["outcome"] + (f": {row['cause']}" if row["cause"] else ""),
                    "result": "pass" if row["outcome"] == "completed" else "fail"})
        out.append({"check": f"every measured step completed ({row['mode']}, N={row['n']})",
                    "value": f"{row['steps']}/{row['expected_steps']} steps, {row['failed_prompts']} failed turns",
                    "result": "pass" if row["steps"] == row["expected_steps"] and not row["failed_prompts"] else "fail"})
        if row["mode"] != "runner":
            continue
        survivors = (row.get("test_run") or {}).get("survivors")
        if survivors is not None:
            out.append({"check": f"no OpenCode server outlived the runner run at N={row['n']}",
                        "value": f"{len(survivors)} processes left running",
                        "result": "fail" if survivors else "pass"})
        out.append({"check": f"module counters connected to the step path at N={row['n']}",
                    "value": f"{row['shim_steps']} module requests, {row['unwired_steps']} with no runner work",
                    "result": "pass" if row["connected"] or row["steps"] == 0 else "fail"})
        for key in ("p50", "p99"):
            value = row["hook_ms"][key] if row["hook_ms"] else None
            out.append({"check": f"hook {key} <= {HOOK_TARGET_MS:g} ms at N={row['n']}", "value": value,
                        "result": within(value, HOOK_TARGET_MS)})
        intake = (row.get("adopt") or {}).get("intake")
        if intake:
            # Not part of the gate: whether the runner took in the history OpenCode's import
            # wrote while the host was parked completely, and in OpenCode's order (the
            # first turn's two messages, then the seeded history).
            seeded = intake.get("seeded") or []
            out.append({"check": f"intake: every seeded message numbered at N={row['n']}",
                        "value": f"{sum(1 for _, o in seeded if o is None)} of {len(seeded)} sampled seeded messages unnumbered",
                        "result": "pass" if intake.get("complete") else "fail"})
            first = seeded[0][1] if seeded else None
            out.append({"check": f"intake: seeded history numbered in OpenCode's order at N={row['n']}",
                        "value": f"first seeded message at ordinal {first}",
                        "result": "unknown" if first is None else ("pass" if first == 2 else "fail")})
    for entry in comparisons:
        if entry["kind"] == "added":
            out.append({"check": f"added cost: {entry['label']}, step p50 difference <= {ADDED_LIMIT_MS:g} ms",
                        "value": entry["p50_ms"], "result": within(entry["p50_ms"], ADDED_LIMIT_MS)})
        elif entry["kind"] == "growth":
            for key in ("p50_ms", "p95_ms"):
                out.append({"check": f"no growth: {entry['label']}, step {key[:3]} difference <= {GROWTH_LIMIT_MS:g} ms",
                            "value": entry[key], "result": within(entry[key], GROWTH_LIMIT_MS)})
            for key, values in entry["counters"].items():
                small, large = values["small"], values["large"]
                same = small["p50"] is not None and small["p50"] == large["p50"]
                out.append({"check": f"flat counters: {key} per step, p50 at N={entry['large_n']:,} "
                                     f"equals p50 at N={entry['small_n']:,}",
                            "value": f"p50 {fmt(small['p50'], 0)} vs {fmt(large['p50'], 0)}; "
                                     f"mean {fmt(small['mean'], 1)} vs {fmt(large['mean'], 1)}; "
                                     f"max {fmt(small['max'], 0)} vs {fmt(large['max'], 0)}",
                            "result": "unknown" if small["p50"] is None else ("pass" if same else "fail")})
    return out


def fmt(value, digits: int = 1) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def mib(kb) -> str:
    return "—" if kb is None else f"{kb / 1024:.0f}"


def label_of(row: dict) -> str:
    turns = ", history from real turns" if row.get("history") == "turns" else ""
    if row["mode"] == "runner":
        cut = (row.get("adopt") or {}).get("cut")
        return ("ours, behind the runner's cut" if cut else "ours, no cut") + turns
    if row["n"] > (row.get("w") or row["n"]):
        return "stock, behind an imported marker (reference)"
    return "stock" + turns


def markdown(report: dict) -> str:
    lines = ["# OpenCode scaling gate", "",
             "Step = OpenCode's work between one model answer and the next model request "
             "(a turn's first step starts at the prompt). `stock` is OpenCode 1.18.35 with no "
             "plugin; `ours` adds our plugin and the module's runner. *hook* is the time inside "
             "our transform hook and *hook msgs* the messages OpenCode handed it.", "",
             "| run | N | outcome | build | steps | step p50 ms | step p95 ms | step p99 ms "
             "| p50 after tool ms | hook p50 ms | hook p99 ms | hook msgs p50 "
             "| OpenCode RSS first→last (max) MiB | module RSS first→last (max) MiB |",
             "|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|"]
    for row in report["runs"]:
        hook = row["hook_ms"] or {}
        msgs = row["hook_messages"] or {}
        oc, mod = row["opencode_rss"] or {}, row["module_rss"] or {}
        lines.append(
            f"| {label_of(row)} | {row['n']:,} | {row['outcome']} | {row['build'] or '—'} "
            f"| {row['steps']}/{row['expected_steps']} | {fmt(row['wall_ms']['p50'])} "
            f"| {fmt(row['wall_ms']['p95'])} | {fmt(row['wall_ms']['p99'])} "
            f"| {fmt(row['wall_ms_after_tool']['p50'])} "
            f"| {fmt(hook.get('p50'), 2)} | {fmt(hook.get('p99'), 2)} | {fmt(msgs.get('p50'), 0)} "
            f"| {mib(oc.get('first_kb'))}→{mib(oc.get('last_kb'))} ({mib(oc.get('max_kb'))}) "
            f"| {mib(mod.get('first_kb'))}→{mib(mod.get('last_kb'))} ({mib(mod.get('max_kb'))}) |")
    stopped = [row for row in report["runs"] if row["outcome"] != "completed"]
    if stopped:
        lines += ["", "## Runs that did not run to the end", ""]
        for row in stopped:
            lines.append(f"- {row['mode']} N={row['n']:,}: **{row['outcome']}**: {row['cause'] or 'no cause recorded'}")
    lines += ["", "## Comparisons", "",
              "| comparison | step p50 diff ms | step p95 diff ms | p50 after tool diff ms | note |",
              "|---|---:|---:|---:|---|"]
    for entry in report["comparisons"]:
        lines.append(f"| {entry['label']} | {fmt(entry['p50_ms'])} | {fmt(entry['p95_ms'])} "
                     f"| {fmt(entry.get('p50_after_tool_ms'))} | {entry.get('note', '')} |")
    keys = sorted({k for row in report["runs"] for k in (row["module_per_step_p50"] or {})})
    if keys:
        lines += ["", "## Module counters per step (p50 / mean / max)", "",
                  "| run | N | " + " | ".join(keys) + " |", "|---|---:|" + "---:|" * len(keys)]
        for row in report["runs"]:
            if row["module_per_step_p50"]:
                lines.append(f"| {label_of(row)} | {row['n']:,} | " + " | ".join(
                    f"{fmt(row['module_per_step_p50'].get(k), 0)} / {fmt(row['module_per_step_mean'].get(k), 1)}"
                    f" / {fmt(row['module_per_step_max'].get(k), 0)}" for k in keys) + " |")
    lines += ["", "## Targets", "", "| check | value | result |", "|---|---|---|"]
    for check in report["checks"]:
        lines.append(f"| {check['check']} | {fmt(check['value'], 2)} | {check['result']} |")
    adopted = [row for row in report["runs"] if row.get("adopt")]
    if adopted:
        lines += ["", "## Seeding and cut (not measured)", ""]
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
