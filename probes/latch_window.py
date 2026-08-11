"""Count the passes that ran in the class carrying a defect, before reading any cost figure.

The compaction module's emergency arm is selected by a LATCH, not by the fill on the pass:
it arms at 85% and stays armed until fill drops below 55% or thirty minutes elapse. So a
window can sit at high fill and never enter the class, or sit at moderate fill and be
inside it for half an hour. Neither is visible in a fill average, which is why a window
that certified this lane clean measured nothing about it.

Run this BEFORE reading a bust figure. A window with few latched passes is inconclusive
however good its numbers look.
"""
import datetime, glob, json, os, sys

ARM_AT, EXIT_BELOW, MAX_LATCH_MS = 85.0, 55.0, 30 * 60 * 1000
DECISIONS = os.path.expanduser(
    "~/.local/share/cortexkit/thalamus/aiproxy-state/decisions")


def passes_since(cut_ms):
    rows = {}
    for path in sorted(glob.glob(os.path.join(DECISIONS, "*.jsonl")),
                       key=os.path.getmtime):
        with open(path) as handle:
            for line in handle:
                if not line.strip():
                    continue
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                if row.get("fill_pct") is None or row.get("exchange_id") is None:
                    continue
                if row.get("ts_ms", 0) >= cut_ms:
                    rows[row["exchange_id"]] = (row["ts_ms"], row["fill_pct"])
    return [(ex, *rows[ex]) for ex in sorted(rows)]


def latched(rows):
    """Which passes ran with the emergency latch active."""
    armed_ts = None
    for exchange, ts, fill in rows:
        if armed_ts is not None and (fill < EXIT_BELOW
                                     or ts - armed_ts > MAX_LATCH_MS):
            armed_ts = None
        if fill >= ARM_AT and armed_ts is None:
            armed_ts = ts
        yield exchange, fill, armed_ts is not None


def main():
    minutes = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    cut = (datetime.datetime.now()
           - datetime.timedelta(minutes=minutes)).timestamp() * 1000
    rows = passes_since(cut)
    if not rows:
        print(f"  no passes in the last {minutes} minutes")
        return 2

    marks = list(latched(rows))
    inside = sum(1 for _, _, on in marks if on)
    print(f"  {len(marks)} passes in the last {minutes} minutes")
    print(f"  {inside} ran with the emergency latch ACTIVE ({100*inside/len(marks):.0f}%)")
    print(f"  {len(marks)-inside} ran outside it")
    # The negative arm is what makes a later clean result meaningful: without
    # passes on both sides, a bust count cannot distinguish a working gate from
    # a window that never entered the class the gate guards.
    if inside < 20:
        print("\n  INCONCLUSIVE: too few latched passes to say anything about that arm.")
        return 3
    if inside == len(marks):
        print("\n  NO NEGATIVE ARM: every pass was latched, so a clean result cannot be")
        print("  attributed to the fix rather than to the workload.")
        return 3
    print("\n  QUALIFIED: both arms present, so a bust figure is readable.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
