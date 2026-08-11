"""Count the passes that ran in the class carrying a defect, before reading any cost figure.

The compaction module's emergency arm is selected by a LATCH, not by the fill on the pass:
it arms at 85% and stays armed until fill drops below 55% or thirty minutes elapse. So a
window can sit at high fill and never enter the class, or sit at moderate fill and be
inside it for half an hour. Neither is visible in a fill average, which is why a window
that certified this lane clean measured nothing about it.

Run this BEFORE reading a bust figure. A window with few latched passes is inconclusive
however good its numbers look.
"""
import datetime, glob, json, os, re, sys

# The latch bounds are DERIVED from the compaction module's per-model execute
# threshold, not fixed: it arms at max(85, threshold + 2) and releases below
# threshold - 10. Only these two offsets and the lifetime are constants on that
# side, so they are the only numbers copied here.
ARM_FLOOR, ARM_MARGIN, EXIT_MARGIN = 85.0, 2.0, 10.0
MAX_LATCH_MS = 30 * 60 * 1000

DECISIONS = os.path.expanduser(
    "~/.local/share/cortexkit/thalamus/aiproxy-state/decisions")
MODULE_CONFIG = os.path.expanduser("~/.config/cortexkit/magic-context.jsonc")
CAPTURES = os.path.expanduser("~/.local/share/cortexkit/thalamus/aiproxy-dump")
MODEL_PROVIDER = "anthropic"


def driven_model(captures=CAPTURES):
    """Which model the recent passes were actually sent to.

    The threshold this window is judged against is per-model, so naming the model in
    advance would make every verdict conditional on the session being the one expected.
    The forwarded requests say which model they carried, so read it from them: a drive
    on a different model then gets judged against that model's boundaries rather than
    silently against another's.
    """
    newest = sorted(glob.glob(os.path.join(captures, "*-fwd-body")),
                    key=os.path.getmtime, reverse=True)
    for path in newest[:40]:
        try:
            with open(path) as handle:
                body = json.load(handle)
        except (OSError, ValueError):
            continue
        named = body.get("model")
        if named:
            return "{}/{}".format(MODEL_PROVIDER, named)
    return None


def latch_bounds(config_path=MODULE_CONFIG, model=None):
    """Where the latch arms and releases, read from the module's own configuration.

    Hardcoding the resulting percentages would make this agree with the module only
    while the threshold keeps its current value. That value is per-model, editable,
    and under active discussion, so a copied number would go quietly wrong on the day
    someone changes it -- and the failure would be silent, since a window would still
    be classified, just against the wrong boundaries.
    """
    if model is None:
        model = driven_model()
    if model is None:
        return None, None, None
    threshold = None
    try:
        with open(config_path) as handle:
            # The file allows comments, which json cannot parse; the two fields needed
            # here are simple enough to read directly.
            body = re.sub(r"//[^\n]*", "", handle.read())
        block = re.search(r'"execute_threshold_percentage"\s*:\s*\{([^}]*)\}', body)
        if block:
            entry = re.search(r'"{}"\s*:\s*([0-9.]+)'.format(re.escape(model)),
                              block.group(1))
            fallback = re.search(r'"default"\s*:\s*([0-9.]+)', block.group(1))
            picked = entry or fallback
            if picked:
                threshold = float(picked.group(1))
    except OSError:
        threshold = None
    if threshold is None:
        return None, None, None
    return (max(ARM_FLOOR, threshold + ARM_MARGIN),
            max(0.0, threshold - EXIT_MARGIN),
            threshold)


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


def latched(rows, arm_at=None, exit_below=None):
    """Which passes ran with the emergency latch active."""
    if arm_at is None or exit_below is None:
        arm_at, exit_below, _ = latch_bounds()
    if arm_at is None:
        raise ValueError("the module's execute threshold could not be read")
    armed_ts = None
    for exchange, ts, fill in rows:
        if armed_ts is not None and (fill < exit_below
                                     or ts - armed_ts > MAX_LATCH_MS):
            armed_ts = None
        if fill >= arm_at and armed_ts is None:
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
