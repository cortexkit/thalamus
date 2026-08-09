#!/usr/bin/env python3
"""Assertion harness for the tail_reclaim joint drive.

Magic Context owns every induction in this drive (deploying the flip binary,
stopping its own module to force a transport fence, and serving a corrupted
response to force an integrity fence). Thalamus owns every assertion, and this
script is that half: it reads only Thalamus-side evidence that already exists on
disk, so nothing here can perturb the run it is measuring.

Evidence sources, all written by the gateway during normal operation:
  - the per-turn decision log (JSONL), for each pass's recorded outcome;
  - the capture directory, for the exact bytes received and forwarded;
  - proxy.status over the management surface, for the attach-time epoch belt.

Subcommands map onto the agreed drive card:
  skew       precondition for assertion 1: the belt must SEE Magic Context's
             profile-epoch bump and must NOT disable the transform over it.
  control    staging step 3.5: prove the drive-fault build with its fault arm
             unset is wire-identical to the deploy candidate, so a later
             byte-identity failure can only mean recovery is broken.
  arc        the fence/recover assertions: classify each pass, require fenced
             passes to forward the conversation unmodified, and require the
             recovery pass to reproduce the pre-fence projection byte for byte.
  skeletons  assertion 2 support: locate reduction placeholders in forwarded
             bytes to confirm they survive the encoder.

Read-only. Every check prints PASS/FAIL/INFO and the exit status is non-zero if
any assertion failed, so this can gate a drive step directly.
"""

import argparse
import gzip
import glob
import json
import os
import re
import subprocess
import sys
import time

RIG_ROOT = os.path.expanduser("~/.local/share/cortexkit/ckdev-rig")

# The rig lays its module data out XDG-style under `data/`, so the gateway's
# capture and state directories are nested rather than sitting directly beneath
# the rig root. `data/cortexkit/thalamus` is a different directory holding the
# SQLite store and its lease, and is deliberately not read here.
# How old a summary request may be and still plausibly belong to the run being
# asserted. Generous, because the cost of being wrong is asymmetric: too tight and a
# slow drive is reported as unverifiable, too loose and a previous run's compaction is
# mistaken for this one. Minutes rather than hours puts it well clear of any single run
# while excluding anything from a previous sitting.
STALE_COMPACTION_MS = 90 * 60 * 1000
# What the harness prefixes a harvested summary with, and the sentence it opens a
# continued session with. Both are harness vocabulary rather than ours, so they are
# recognition hints and never the basis of an assertion.
HARVESTED_PREFIX = "Summary:"
CONTINUED_MARKER = "This session is being continued from a previous"

RIG_DATA_SUBDIR = os.path.join("data", "thalamus")

# A fenced pass forwards the conversation Claude Code just sent. It is NOT a
# byte-identical copy of the received request: foundational guidance is appended
# to the top-level `system` array on every forward, including degraded ones, so
# the wire never oscillates on transform health. The invariant that actually
# holds on a fenced pass is therefore about `messages` alone.
PLACEHOLDER = "[dropped "
# The overlay's tag marker. Non-ASCII on purpose: it is the canary for the escaping
# hazard below, since a scanner that cannot see this cannot see a real marker either.
TAG_MARKER_SAMPLE = "\u00a71\u00a7"
# A leading tag marker on a text block, e.g. "§12§ some text".
LEADING_MARKER = re.compile(r"^\u00a7(\d+)\u00a7 ")


def leading_marker(text):
    """The leading tag marker and the remaining text, if the text carries one."""
    match = LEADING_MARKER.match(text or "")
    return (match.group(1), text[match.end() :]) if match else (None, text)


def model_authored_text(captures, exchange):
    """Reassemble what the model itself wrote in an exchange's response.

    This is the independent second source for judging a marker change. A request
    body alone cannot distinguish a marker the overlay applied from marker-shaped
    text the model typed, because by then both are just characters in the content.
    The model's own streamed output can: whatever appears here was authored, not
    applied.
    """
    path = os.path.join(captures, f"{exchange}-resp-body")
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        return None
    raw = open(path, "rb").read()
    if raw[:2] == b"\x1f\x8b":
        try:
            raw = gzip.decompress(raw)
        except OSError:
            return None
    stream = raw.decode("utf-8", "replace")
    pieces = []
    for encoded in re.findall(r'"type":"text_delta","text":"((?:[^"\\]|\\.)*)"', stream):
        try:
            pieces.append(json.loads('"' + encoded + '"'))
        except ValueError:
            return None
    return "".join(pieces) if pieces else None


def marker_was_model_authored(captures, exchange, marker, text):
    """Whether `marker` on this text was written by the model rather than applied.

    Answered from the model's own response for the exchange that produced the
    message. Absent evidence the answer is False: a marker change is only
    dismissible with positive proof that the old marker was never a real tag,
    because the alternative — a minted tag silently changing value — is a defect.
    """
    authored = model_authored_text(captures, exchange)
    if authored is None:
        return False
    prefix = f"\u00a7{marker}\u00a7 "
    return authored.lstrip().startswith(prefix)


def classify_marker_transition(before, after):
    """Describe how a text block's leading tag marker changed between two passes.

    Three transitions are benign, and each corresponds to a known step in a tag's
    life. A block is first served with whatever the model wrote; once a tag is
    minted for it the official marker is applied, replacing any marker-shaped text
    the model had written itself.

      unchanged  the block did not move.
      arrival    an unmarked block gained a marker, remainder unchanged.
      replaced   a marked block's marker VALUE changed, remainder unchanged. Benign
                 only when the previous marker was model-authored rather than a real
                 minted tag; the caller must establish that from the model's own
                 response, since the two are indistinguishable in the request alone.

    Anything else is `altered`: the block's text changed beyond its marker, which no
    step in the tag lifecycle produces.
    """
    if before == after:
        return "unchanged", None, None
    old, old_rest = leading_marker(before)
    new, new_rest = leading_marker(after)
    if old_rest != new_rest:
        return "altered", old, new
    if old is None and new is not None:
        return "arrival", None, new
    if old is not None and new is not None:
        return "replaced", old, new
    return "altered", old, new


def _assert_scanner_can_see_non_ascii():
    """Fail loudly if this script's own JSON scanning would miss a non-ASCII needle.

    Searching serialized JSON for a literal is only sound when the serializer emits
    that literal rather than an escape for it. The default escapes non-ASCII, so a
    search for a marker silently matches nothing and reports a clean result that is
    indistinguishable from the marker genuinely being absent. Proving the scanner can
    find a known-present needle before trusting it to report an absence removes that
    failure mode from every check below.
    """
    probe = [{"content": f"x {TAG_MARKER_SAMPLE} y"}]
    if TAG_MARKER_SAMPLE not in json.dumps(probe, ensure_ascii=False):
        raise SystemExit(
            "scanner self-check failed: this script cannot see a non-ASCII marker in "
            "serialized JSON, so every absence it reports would be meaningless"
        )

failures = []
skips = 0
checks = 0


def check(ok, label, detail=""):
    global checks
    checks += 1
    if ok:
        print(f"  PASS  {label}")
    else:
        print(f"  FAIL  {label}")
        if detail:
            print(f"        {detail}")
        failures.append(label)
    return ok


def skipped(label, reason):
    """Record a check that could not be attempted.

    Distinct from a passing check and from commentary: the evidence it needed was not
    there, so it neither holds nor fails. Counted, because a run that quietly drops a
    check reports success over a smaller denominator -- and an operator reading "all
    checks passed" cannot tell which checks those were.
    """
    global skips
    skips += 1
    print(f"  SKIP  {label}")
    print(f"        {reason}")


def info(label, detail=""):
    print(f"  INFO  {label}")
    if detail:
        print(f"        {detail}")


def load_json(path):
    with open(path, "rb") as handle:
        return json.load(handle)


def messages_of(path):
    """The `messages` array of a captured body, or None if unparseable.

    Capture directories also hold non-JSON bodies (liveness probes, and any
    request forwarded verbatim on a non-/v1/messages path), so callers must
    tolerate a miss rather than treating it as evidence.
    """
    try:
        return load_json(path).get("messages")
    except Exception:
        return None


def system_of(path):
    try:
        return load_json(path).get("system")
    except Exception:
        return None


def decision_rows(state_dir, boot=None):
    """Every decision row for one boot, oldest first.

    Each boot writes its own file, so the newest file is the live boot unless a
    specific one is named.
    """
    directory = os.path.join(state_dir, "decisions")
    files = sorted(
        (os.path.join(directory, name) for name in os.listdir(directory)),
        key=os.path.getmtime,
    )
    if boot:
        files = [path for path in files if boot in path]
    elif files:
        files = files[-1:]
    rows = []
    for path in files:
        with open(path, "r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
    return rows


def query_status(connection, module):
    out = subprocess.run(
        [
            "./target/release/examples/subc-query",
            connection,
            "management",
            module,
            '{"method":"proxy.status"}',
        ],
        capture_output=True,
        text=True,
        timeout=120,
    )
    if out.returncode != 0:
        raise RuntimeError(f"subc-query failed: {out.stderr.strip() or out.stdout.strip()}")
    parsed = json.loads(out.stdout)
    return parsed.get("result", parsed)


def cmd_shape_fences(args):
    """Post-deploy signal for the provider-shape fixes: are we still emitting bad arrays?

    Reads two counters as a PAIR, which is the whole point. raw_retries alone cannot
    distinguish "nothing has been refused" from "nothing has been served" -- and it resets
    with the process, so a deploy leaves it reading zero exactly as an untested surface
    does. rewritten is the denominator that separates the two.

    Non-vacuous by construction: a run with no traffic REFUSES rather than reporting the
    zero as a pass, because that zero is what a clean fleet and a dead one both look like.
    """
    status = query_status(args.connection, args.module)
    transform = status.get("transform", status)

    absent = [k for k in ("rewritten", "raw_retries") if transform.get(k) is None]
    if absent:
        skipped(
            "provider-shape refusals since this process started",
            f"proxy.status does not carry {', '.join(absent)}; a renamed counter reads "
            "exactly like a clean one",
        )
        return

    rewritten = transform["rewritten"]
    retries = transform["raw_retries"]
    fences = transform.get("raw_only_fence", 0)
    print(f"  rewritten     {rewritten}")
    print(f"  raw_retries   {retries}   last={transform.get('last_raw_retry_status')}")
    print(f"  fences        {fences}")

    if rewritten == 0:
        skipped(
            "provider-shape refusals since this process started",
            "no rewritten pass yet, so a zero here means the path was never exercised "
            "rather than that it held",
        )
        return

    check(
        retries == 0,
        f"no rewritten body was refused by the provider, over {rewritten} served passes",
        f"{retries} raw retries, last status {transform.get('last_raw_retry_status')}",
    )
    check(
        fences == 0,
        f"no pass fenced to raw on an integrity failure, over {rewritten} served passes",
        f"{fences} fences",
    )


def cmd_skew(args):
    """Assertion 1 precondition.

    Two things must be true at once, and only together do they prove the belt is
    working: it must report the epoch difference (so we know it observed the
    bump) while keeping the transform installed (so we know a pure value skew
    does not take the value leg down).
    """
    print("== assertion 1 precondition: attach-epoch belt ==")
    status = query_status(args.connection, args.module)
    attach = status.get("attach_epoch_check") or {}
    detail = attach.get("detail") or ""

    check(
        attach.get("status") == "value_skew",
        "attach_epoch_check reports value_skew",
        f"got status={attach.get('status')!r} detail={detail!r}",
    )
    check(
        "profile_epoch" in detail,
        "skew names profile_epoch",
        f"detail={detail!r}",
    )
    check(
        status.get("value_leg") == "installed",
        "value leg stayed installed through the skew",
        f"value_leg={status.get('value_leg')!r}",
    )
    check(
        status.get("transform_installed") is True,
        "transform still installed",
        f"transform_installed={status.get('transform_installed')!r}",
    )
    info("full attach detail", detail)


def cmd_control(args):
    """Staging step 3.5.

    Compares the exact bytes forwarded for the same logical pass under the two
    builds. This is deliberately an observation of the artifacts rather than a
    restatement of Magic Context's pinning test: the test proves the source
    property, this proves the wire the later assertions are written against.
    """
    print("== staging 3.5: build control (deploy candidate vs drive-fault, fault unset) ==")
    # One exchange was produced by one build, so comparing it with itself asserts nothing
    # about the other -- and every check below would pass, including the one claiming the
    # two builds agree. Refused rather than checked: there is no correct answer to give,
    # and a tautological pass here is worse than no run at all.
    if args.deploy_exchange == args.fault_exchange:
        print(f"CANNOT VERIFY: both builds given as exchange {args.deploy_exchange}.")
        print("A capture compared with itself is identical whatever the builds did.")
        raise SystemExit(2)
    deploy = os.path.join(args.captures, f"{args.deploy_exchange}-fwd-body")
    fault = os.path.join(args.captures, f"{args.fault_exchange}-fwd-body")

    for path in (deploy, fault):
        if not os.path.exists(path):
            check(False, f"capture present: {os.path.basename(path)}", f"missing {path}")
            return

    deploy_messages = messages_of(deploy)
    fault_messages = messages_of(fault)
    if deploy_messages is None or fault_messages is None:
        check(False, "both control captures parse as JSON")
        return
    check(True, "both control captures parse as JSON")

    if args.prefix:
        # A driven turn cannot be replayed with identical input, so the two builds
        # cannot produce equal arrays. What they must agree on is the REPLAYED
        # PREFIX: every message carried over from before the swap has to render
        # identically, because only the build changed. A divergence anywhere in
        # that shared region exposes the build variable, which is exactly what a
        # later byte-identity assertion needs excluded.
        shared = min(len(deploy_messages), len(fault_messages))
        identical = 0
        first_difference = None
        for index in range(shared):
            left = json.dumps(deploy_messages[index], sort_keys=True, ensure_ascii=False)
            right = json.dumps(fault_messages[index], sort_keys=True, ensure_ascii=False)
            if left == right:
                identical += 1
            elif first_difference is None:
                first_difference = index
        info(
            "shared prefix",
            f"{identical}/{shared} messages identical"
            + (
                f", first difference at index {first_difference}"
                if first_difference is not None
                else ""
            ),
        )
        # Guard against a comparison that passes because it compared almost nothing.
        # A handful of matching messages is satisfied by any two conversations that
        # share an opening, and would report success while proving nothing.
        check(
            shared >= args.min_prefix,
            f"shared prefix is long enough to be meaningful (>= {args.min_prefix})",
            f"only {shared} overlapping messages; this comparison would pass "
            "trivially and cannot exclude the build variable",
        )
        check(
            first_difference is None,
            "replayed prefix identical across builds",
            "the drive-fault build renders a carried-over message differently with "
            "its fault arm unset; a later byte-identity failure would be ambiguous "
            "between a broken recovery and a differing build",
        )
    else:
        check(
            deploy_messages == fault_messages,
            "forwarded messages identical across builds",
            "the drive-fault build diverges from the deploy candidate with its fault "
            "arm unset; a later byte-identity failure would be ambiguous until fixed",
        )
    check(
        system_of(deploy) == system_of(fault),
        "forwarded system array identical across builds",
    )


def applied_drops(messages):
    """The tag numbers whose content has been replaced by a placeholder.

    This is the durable, comparable part of a projection. Two passes of the same
    conversation differ constantly — turns arrive, tags mint, the cache marker moves —
    so the projections themselves cannot be compared across time. Which reductions
    have been applied is stable, and it is what surviving an outage actually means.
    """
    if not messages:
        return set()
    return {
        int(tag)
        for tag in re.findall(
            r"\[dropped \u00a7(\d+)\u00a7\]", json.dumps(messages, ensure_ascii=False)
        )
    }


def cmd_arc(args):
    """The fence/recover assertions, over one contiguous run of exchanges.

    Fenced passes are identified from the decision log rather than inferred from
    the bytes, so a pass that merely looks unmodified cannot be mistaken for a
    fence. Three properties are asserted: fenced passes forward the current
    conversation unmodified, at least one fence actually occurred (otherwise the
    induction silently failed and the whole arc is vacuous), and the recovery
    pass reproduces the pre-fence projection exactly.
    """
    print("== fence arc: raw forward, honest attribution, byte-identical reapply ==")
    rows = decision_rows(args.state_dir, args.boot)
    if not rows:
        check(False, "decision rows present for this boot")
        return

    window = [
        row
        for row in rows
        if args.first <= row.get("exchange_id", -1) <= args.last
    ]
    if not window:
        check(False, f"decision rows in exchange range {args.first}..{args.last}")
        return

    # The rows are whatever the log happens to hold, so a pass that was served but never
    # logged is silent here -- and the more passes go unlogged, the fewer checks run and
    # the quieter the result. The captures are an independent record of what was served,
    # so they can say whether the log covers the range being asserted over.
    served = set()
    if os.path.isdir(args.captures):
        for name in os.listdir(args.captures):
            head = name.split("-", 1)[0]
            if head.isdigit() and args.first <= int(head) <= args.last:
                served.add(int(head))
    logged = {row.get("exchange_id") for row in window}
    unlogged = sorted(served - logged)
    if unlogged:
        skipped(
            f"every pass served in {args.first}..{args.last} was examined",
            f"ex{unlogged} left captures but no decision row, so their outcome is "
            "unknown and the assertions below cover only the rest",
        )

    info(f"{len(window)} passes in range {args.first}..{args.last}")
    for row in window:
        info(
            f"  ex{row.get('exchange_id')} outcome={row.get('outcome')}",
            f"reason={row.get('reason')!r} fill={row.get('fill_pct'):.1f}%"
            if isinstance(row.get("fill_pct"), (int, float))
            else f"reason={row.get('reason')!r}",
        )

    fenced = [row for row in window if row.get("outcome") != "rewritten"]
    healthy = [row for row in window if row.get("outcome") == "rewritten"]

    # Without this the arc proves nothing: an induction that never landed would
    # leave every pass healthy and every downstream assertion trivially true.
    check(
        len(fenced) >= 1,
        "at least one pass actually fenced (induction landed)",
        "no non-rewritten outcome in range; the fence never occurred",
    )
    if args.expect_fenced:
        check(
            len(fenced) == args.expect_fenced,
            f"exactly {args.expect_fenced} fenced pass(es)",
            f"found {len(fenced)}: {[row.get('exchange_id') for row in fenced]}",
        )

    for row in fenced:
        exchange = row.get("exchange_id")
        check(
            row.get("outcome") in ("raw_only_fence", "passthrough", "unavailable"),
            f"ex{exchange} attributed as a fence, not a transform success",
            f"outcome={row.get('outcome')!r}",
        )
        received = os.path.join(args.captures, f"{exchange}-req-body")
        forwarded = os.path.join(args.captures, f"{exchange}-fwd-body")
        if not (os.path.exists(received) and os.path.exists(forwarded)):
            check(False, f"ex{exchange} captures present")
            continue
        received_messages = messages_of(received)
        forwarded_messages = messages_of(forwarded)
        check(
            received_messages is not None and forwarded_messages is not None,
            f"ex{exchange} bodies parse",
        )
        # The conversation must reach the provider exactly as Claude Code sent
        # it. Guidance rides in `system`, so `messages` is the honest comparison.
        #
        # This is the load-bearing check of the two, and not only for the reason above:
        # it names the property, while the placeholder check below names one way the
        # property is usually broken. A mutation rendered with any other marker -- a
        # renamed placeholder, a form this file has not been taught -- passes the second
        # and fails this one. Do not collapse them into the cheaper string search.
        check(
            received_messages == forwarded_messages,
            f"ex{exchange} forwarded the current conversation unmodified",
            "fenced pass altered `messages`; it must forward what Claude Code sent",
        )
        # ensure_ascii=False is load-bearing whenever the needle may contain non-ASCII:
        # the default escapes such characters into \uXXXX sequences, so a search for the
        # literal silently finds nothing and reports a clean result rather than an error.
        forwarded_text = json.dumps(forwarded_messages, ensure_ascii=False)
        # Names the expected marker, so it reports a recognised mutation in terms a
        # reader acts on immediately. It cannot stand alone: the marker belongs to
        # another crate, and a rename there would leave this passing on the literal's
        # absence while the equality check above still catches the mutation itself.
        check(
            PLACEHOLDER not in forwarded_text,
            f"ex{exchange} carries no reduction placeholder",
            "a fenced pass showed a mutation; Claude Code rebuilds from its own "
            "array, so mutations must exist only in the applied projection",
        )

    if args.reapply_baseline:
        # The recovery pass is a healthy pass that came AFTER the fence. Taking the last
        # healthy pass in the window instead finds the pre-fence baseline itself when
        # recovery never happened, and the comparison below then reads one file twice and
        # reports that every reduction survived -- a pass asserting recovery from a drive
        # in which recovery is exactly what failed.
        last_fence = max(
            (row.get("exchange_id") for row in fenced if row.get("exchange_id") is not None),
            default=None,
        )
        recovered = [
            row
            for row in healthy
            if last_fence is not None
            and row.get("exchange_id") is not None
            and row.get("exchange_id") > last_fence
        ]
        if not recovered:
            skipped(
                "the recovery pass still applies every pre-fence reduction",
                "no healthy pass follows the last fence, so the transform never recovered "
                "in this window and there is no recovery pass to compare against",
            )
            recovery = None
        else:
            recovery = recovered[-1]
    else:
        recovery = None
    if recovery is not None:
        exchange = recovery.get("exchange_id")
        baseline = os.path.join(args.captures, f"{args.reapply_baseline}-fwd-body")
        after = os.path.join(args.captures, f"{exchange}-fwd-body")
        if not (os.path.exists(baseline) and os.path.exists(after)):
            check(False, "reapply baseline and recovery captures present")
        else:
            # The claim is that durable state survived the outage, which shows up as the
            # applied reductions still being applied afterwards. It is NOT that the two
            # projections match: between them the fenced turn's content arrives, further
            # turns arrive, tags mint, and the cache marker relocates, so two healthy
            # passes are never byte-identical even with no fence between them. Comparing
            # whole arrays would fail on correct behaviour and say nothing about
            # durability.
            before_drops = applied_drops(messages_of(baseline))
            after_drops = applied_drops(messages_of(after))
            info(
                "applied reductions",
                f"before the fence: {sorted(before_drops) or 'none'}; "
                f"after recovery: {sorted(after_drops) or 'none'}",
            )
            check(
                bool(before_drops),
                "the pre-fence pass had reductions applied",
                "no reduction was applied before the fence, so persistence across it "
                "cannot be demonstrated and the check below would pass vacuously",
            )
            if before_drops:
                lost = sorted(before_drops - after_drops)
                check(
                    not lost,
                    f"recovery ex{exchange} still applies every pre-fence reduction",
                    f"reductions {lost} were applied before the fence and are absent "
                    "after it; durable state did not survive the outage",
                )


# The exact tool name the gateway authorizes for reduction calls. Anything else is
# ignored by the interceptor, so scanning for this name applies the same filter the
# gateway itself does.
REDUCE_TOOL_NAME = "mcp__subc__magic-context_ctx_reduce"
COMPACT_PROMPT_PREFIX = "CRITICAL: Respond with TEXT ONLY. Do NOT call any tools."
SUMMARY_OPEN = "<summary>"
SUMMARY_CLOSE = "</summary>"
SUMMARY_SOURCE = os.path.join("crates", "thalamus-core", "src", "compaction_response.rs")


def reduce_call_identities(captures):
    """Every reduction call found in captured traffic, as (exchange, id, arguments).

    The call identity is the provider's tool-use id, which the gateway forwards
    verbatim as the delivery command id. Reading it from captured bytes yields an
    identity derived independently of the delivery counters and of anything the
    compaction module reports, so the two sides can be compared rather than assumed
    to refer to the same call.

    A call appears in a later request than the one that triggered it: the model
    emits it in a response, and the harness replays that response as an assistant
    message on the following turn. Scanning requests therefore finds each call once
    it has been echoed back, and again on every subsequent turn, so only the
    earliest appearance is kept.
    """
    seen = {}
    for name in sorted(os.listdir(captures)):
        if not name.endswith("-req-body"):
            continue
        exchange = name.split("-")[0]
        try:
            body = load_json(os.path.join(captures, name))
        except Exception:
            continue
        for message in body.get("messages", []):
            content = message.get("content")
            if not isinstance(content, list):
                continue
            for block in content:
                if not isinstance(block, dict):
                    continue
                if block.get("type") != "tool_use":
                    continue
                if block.get("name") != REDUCE_TOOL_NAME:
                    continue
                identity = block.get("id")
                if identity and identity not in seen:
                    seen[identity] = (exchange, identity, block.get("input"))
    return sorted(seen.values(), key=lambda row: int(row[0]))


def cmd_reduce(args):
    """Reduction-delivery outcome, read from the gateway's own counters.

    Delivery to the compaction module is asynchronous and at-most-once: the tee
    intercepts a reduction call, hands it to a bounded in-memory queue, and a
    worker retries a fixed number of times before giving up. Whether a call
    survived that path is therefore not visible in the request bytes at all, only
    in these counters, which is why this check exists separately from the byte
    assertions.

    Counters are cumulative for the process, so a run that shares a gateway with
    earlier traffic must compare against a baseline rather than absolute values:
    save one before the arc, compare after.

    The two outcomes are distinguished by which counter moved:
      delivered  intercepted -> queued -> accepted by the module. The call is
                 durable downstream, so a later outage cannot lose it.
      lost       intercepted and queued, but the worker exhausted its retries and
                 nothing was accepted. The call is gone with no durable trace,
                 while the tool surface has already told the model it was queued.
    """
    print("== reduction delivery counters ==")
    # Refused before anything is measured, because the arguments alone settle it. These
    # counters are lifetime totals for the process, so with no baseline the movement
    # computed below is the absolute total: every expectation is satisfied by any earlier
    # drive against the same process. The claim silently degrades from "this drive did X"
    # to "this process has ever done X", the output is identical either way, and the
    # longer the process has been up the more certainly it passes.
    if args.expect and not args.since:
        print("CANNOT VERIFY: an expectation was given with no baseline to measure from.")
        print("These counters are lifetime totals, so movement cannot be attributed to")
        print("this drive. Record one with --save before the drive, then pass --since.")
        raise SystemExit(2)
    if args.identities:
        # Reported rather than asserted: the identity is evidence to compare against
        # what the compaction module recorded, and only the comparison is meaningful.
        if not os.path.isdir(args.captures):
            check(False, f"capture directory present: {args.captures}")
            return
        rows = reduce_call_identities(args.captures)
        if rows:
            for exchange, identity, arguments in rows:
                info(f"ex{exchange} call {identity}", json.dumps(arguments))
        else:
            info("no reduction calls found in captured traffic")

    status = query_status(args.connection, args.module)
    current = status.get("ctx_reduce")
    if current is None:
        check(False, "proxy.status exposes ctx_reduce counters")
        return

    if args.save:
        with open(args.save, "w", encoding="utf-8") as handle:
            json.dump(current, handle, indent=2, sort_keys=True)
        info(f"baseline saved to {args.save}", json.dumps(current, sort_keys=True))
        return

    baseline = {}
    if args.since:
        if not os.path.exists(args.since):
            check(False, f"baseline present: {args.since}")
            return
        baseline = load_json(args.since)


    delta = {
        key: current.get(key, 0) - baseline.get(key, 0)
        for key in current
        if isinstance(current.get(key), int)
    }
    for key in sorted(delta):
        if delta[key]:
            info(f"{key}: +{delta[key]}")
    if not any(delta.values()):
        info("no counter movement since the baseline")
    if current.get("last_parse_error"):
        info("last_parse_error", str(current["last_parse_error"]))

    # A negative assertion over a counter the surface does not carry is satisfied by its
    # absence: `.get(name, 0) == 0` cannot tell "nothing failed" from "nothing is
    # reporting failures". So a rename or removal upstream turns these into checks that
    # pass whatever happens, and the run gets quieter rather than louder. The status
    # surface is the authority on which counters exist; require the named ones.
    expected = {
        "delivered": ("intercepted", "queued", "server_queued", "enqueue_failed", "queue_dropped"),
        "lost": ("intercepted", "enqueue_failed", "server_queued"),
    }.get(args.expect, ())
    absent = [name for name in expected if name not in current]
    if absent:
        print(f"CANNOT VERIFY: proxy.status does not carry {', '.join(absent)}.")
        print("Assertions naming those counters would pass on their absence rather than")
        print("on the property. The names have changed; update them before asserting.")
        raise SystemExit(2)

    if args.expect == "delivered":
        check(delta.get("intercepted", 0) > 0, "a reduction call was intercepted")
        check(delta.get("queued", 0) > 0, "the call was handed to the delivery worker")
        check(
            delta.get("server_queued", 0) > 0 or delta.get("server_duplicate", 0) > 0,
            "the module accepted the call (durable downstream)",
            "without this the call is not durable, so any later outage assertion "
            "would be testing a call that was never stored",
        )
        check(
            delta.get("enqueue_failed", 0) == 0,
            "no delivery failure",
            f"enqueue_failed moved by {delta.get('enqueue_failed', 0)}",
        )
        check(
            delta.get("queue_dropped", 0) == 0,
            "nothing dropped for queue pressure",
        )
    elif args.expect == "lost":
        # Observation, not a pass/fail on the gateway: at-most-once delivery is the
        # documented behavior. The checks confirm the scenario was actually
        # reproduced, so the recorded evidence is not mistaken for a clean run.
        reproduced = check(
            delta.get("intercepted", 0) > 0, "a reduction call was intercepted"
        )
        reproduced &= check(
            delta.get("enqueue_failed", 0) > 0,
            "delivery failed after exhausting retries (the loss being measured)",
            "no delivery failure recorded, so this run did not reproduce the "
            "scenario and proves nothing about it",
        )
        reproduced &= check(
            delta.get("server_queued", 0) == 0,
            "the module accepted nothing",
            "something was accepted, so this was a partial rather than total loss "
            "and the blast radius differs from what is being recorded",
        )
        # Only claim the observation once the scenario is confirmed reproduced.
        # Printing it unconditionally would put a finding into the record that the
        # counters do not support.
        if reproduced:
            info(
                "RECORDED: the call was lost with no durable trace",
                "the tool surface has already acknowledged it to the model, so "
                "nothing downstream will retry or report it",
            )


def tool_blocks(messages):
    """Every tool invocation and result in an array, as (message index, block)."""
    uses, results = [], []
    for index, message in enumerate(messages or []):
        content = message.get("content")
        if not isinstance(content, list):
            continue
        for block in content:
            if not isinstance(block, dict):
                continue
            if block.get("type") == "tool_use":
                uses.append((index, block))
            elif block.get("type") == "tool_result":
                results.append((index, block))
    return uses, results


def cmd_skeleton_shape(args):
    """Assertion 2: skeletonization replaces old tool output and preserves the arcs.

    Counting placeholders shows only that something was replaced, not that the right
    things were. Two properties are checkable from the wire alone:

      - every tool invocation still has its result present in some form, because a
        result that vanished entirely would leave an arc the provider rejects;
      - the replaced results are not among the newest, since recent output is what the
        model is still working from.

    Protection is expressed in tags, so the second is checked in tag units: the marker
    on a replaced result must not be one of the newest tag numbers on the wire. Doing
    it in tool-result units instead silently changes the claim, and in a short array
    every result falls inside a twenty-wide window, which yields a check that cannot
    pass rather than one that cannot fail.

    Deliberately NOT checked here: that nothing outside tool results changed. Folding
    rewrites the array by design, so that comparison fails on healthy passes.
    """
    print("== skeletonization shape: arcs intact, newest output preserved ==")
    _assert_scanner_can_see_non_ascii()
    received = messages_of(os.path.join(args.captures, f"{args.exchange}-req-body"))
    forwarded = messages_of(os.path.join(args.captures, f"{args.exchange}-fwd-body"))
    if received is None or forwarded is None:
        check(False, f"ex{args.exchange} has both a received and a forwarded body")
        return

    received_uses, _ = tool_blocks(received)
    forwarded_uses, forwarded_results = tool_blocks(forwarded)

    check(
        len(forwarded_uses) == len(received_uses),
        f"every tool invocation survives ({len(received_uses)} sent)",
        f"{len(received_uses)} sent but {len(forwarded_uses)} forwarded; a dropped "
        "invocation leaves an arc the provider will reject",
    )

    forwarded_ids = {
        block.get("tool_use_id") for _, block in forwarded_results if block.get("tool_use_id")
    }
    orphans = [
        block.get("id")
        for _, block in forwarded_uses
        if block.get("id") and block.get("id") not in forwarded_ids
    ]
    check(
        not orphans,
        "every forwarded invocation still has a result",
        f"invocations {orphans[:6]} have no result; skeletonization must replace "
        "result content, never remove the result",
    )

    skeletonized = [
        (index, block)
        for index, block in forwarded_results
        if PLACEHOLDER in json.dumps(block.get("content"), ensure_ascii=False)
    ]
    check(
        bool(skeletonized),
        "at least one tool result was replaced",
        "nothing was replaced, so this pass does not exercise skeletonization and the "
        "checks below would pass vacuously",
    )
    if not skeletonized:
        return
    info(
        "replaced results",
        f"{len(skeletonized)} of {len(forwarded_results)}, at message indices "
        f"{[index for index, _ in skeletonized][:12]}",
    )

    all_markers = sorted(
        {
            int(marker)
            for marker in re.findall(
                r"\u00a7(\d+)\u00a7", json.dumps(forwarded, ensure_ascii=False)
            )
        }
    )
    if len(all_markers) <= args.protect:
        skipped(
            "no replaced result is among the newest on the wire",
            f"only {len(all_markers)} tags present, so every one of them is inside the "
            f"newest {args.protect} and nothing is eligible to be replaced; the property "
            "holds vacuously here rather than being demonstrated",
        )
        return

    protected = set(all_markers[-args.protect :])
    violations = sorted(
        {
            int(marker)
            for _, block in skeletonized
            for marker in re.findall(
                r"\u00a7(\d+)\u00a7", json.dumps(block, ensure_ascii=False)
            )
        }
        & protected
    )
    check(
        not violations,
        f"replaced results are outside the newest {args.protect} tags",
        f"tags {violations} are inside the protected window but their results were "
        "replaced",
    )


def cmd_skeletons(args):
    """Locate reduction placeholders and say which mechanism produced each.

    Two different reductions leave the same marker text, and conflating them makes
    either one look like evidence for the other:

      whole-message  the message's entire content becomes the placeholder. This is an
                     agent-directed drop of a tagged message.
      tool-output    a tool result's content is replaced while its invocation and the
                     surrounding message survive. This is reclaim skeletonizing older
                     output under pressure.

    A bare count cannot tell them apart, so a run exercising only the first would
    report success for an assertion about the second.
    """
    print("== reduction placeholders in forwarded bytes, by mechanism ==")
    _assert_scanner_can_see_non_ascii()
    # A capture directory holds every exchange the instance has ever served, so an
    # expectation over all of it is satisfied by any earlier run that once produced the
    # mechanism. Nothing need be wrong for that: the directory simply accumulates, so the
    # claim degrades from "this run did X" to "this instance has ever done X" and the
    # output is identical either way. Requiring a lower bound binds the census to the run.
    if args.expect and args.first is None:
        print("CANNOT VERIFY: an expectation was given over every capture on disk.")
        print("These accumulate across runs, so a placeholder from an earlier one would")
        print("satisfy it. Pass --first with the lowest exchange of this run.")
        raise SystemExit(2)
    whole_message, tool_output = [], []
    for name in sorted(os.listdir(args.captures)):
        if not name.endswith("-fwd-body"):
            continue
        head = name.split("-", 1)[0]
        if args.first is not None and (not head.isdigit() or int(head) < args.first):
            continue
        messages = messages_of(os.path.join(args.captures, name))
        if messages is None:
            continue
        exchange = name.split("-")[0]
        for index, message in enumerate(messages):
            content = message.get("content")
            if isinstance(content, str):
                if PLACEHOLDER in content:
                    whole_message.append((exchange, index))
                continue
            if not isinstance(content, list):
                continue
            for block in content:
                if not isinstance(block, dict):
                    continue
                serialized = json.dumps(block, ensure_ascii=False)
                if PLACEHOLDER not in serialized:
                    continue
                if block.get("type") == "tool_result":
                    tool_output.append((exchange, index))
                elif block.get("type") == "text" and PLACEHOLDER in (block.get("text") or ""):
                    whole_message.append((exchange, index))

    for label, hits in (("whole-message drops", whole_message), ("tool-output skeletons", tool_output)):
        if hits:
            shown = ", ".join(f"ex{exchange}[{index}]" for exchange, index in hits[:8])
            info(f"{label}: {len(hits)}", shown)
        else:
            info(f"{label}: none")

    # Name the range every claim covers. Unscoped it is every exchange the instance has
    # served, and a reader seeing "a tool result was skeletonized" would take it for the
    # run they just did rather than for anything in the directory's history.
    scope = f"at or after ex{args.first}" if args.first is not None else "in any capture on disk"
    if args.expect == "tool-output":
        check(
            bool(tool_output),
            f"a tool result was skeletonized {scope}",
            "only whole-message drops were found; those are a different mechanism and "
            "do not evidence reclaim skeletonizing tool output",
        )
    elif args.expect == "whole-message":
        check(bool(whole_message), f"a message was dropped whole {scope}")
    else:
        check(
            bool(whole_message or tool_output),
            f"a forwarded body carries a reduction placeholder {scope}",
        )


def served_summary_text(repo):
    """The reply text the build serves, read from its source.

    Read rather than duplicated: a copy kept here would drift out of agreement with
    the build silently, and comparing it against this probe's own expectations would
    pass whatever the build actually sends.
    """
    path = os.path.join(repo, SUMMARY_SOURCE)
    try:
        with open(path, "r", encoding="utf-8") as handle:
            source = handle.read()
    except OSError:
        return None
    match = re.search(r"PLACEHOLDER_SUMMARY[^=]*=\s*(.+?);", source, re.S)
    if not match:
        return None
    # The literal spans lines with backslash continuations, so the escape alternative
    # has to be able to match a backslash-newline pair -- without DOTALL it cannot,
    # and the search silently finds no text at all.
    return "".join(re.findall(r'"((?:[^"\\]|\\.)*)"', match.group(1), re.S))


def cmd_compaction(args):
    """Assert a summary request was answered here rather than by the provider.

    The harness asks for a summary when its own local history nears the limit it
    enforces on itself. Answering it here is what lets that history be truncated,
    so the assertions are: the request was recognised, it never went upstream, the
    reply carried the summary form the harness looks for, and the conversation's
    stored identities did not move (a summary request is not a turn).

    Reads the exchange from the capture directory, so it runs after the drive
    rather than during it.
    """
    captures = args.captures
    if not os.path.isdir(captures):
        raise SystemExit(f"no capture directory at {captures}")

    seen = {name.split("-", 1)[0] for name in os.listdir(captures) if "-" in name}
    numbered = sorted((int(e) for e in seen if e.isdigit()), reverse=True)
    if args.exchange:
        exchanges = [args.exchange]
    else:
        # Newest first: the drive's compaction is normally the last thing that ran.
        exchanges = [str(e) for e in numbered[:40]]

    found = None
    for exchange in exchanges:
        body = os.path.join(captures, f"{exchange}-req-body")
        if not os.path.exists(body):
            continue
        try:
            request = load_json(body)
        except (ValueError, OSError):
            continue
        if is_compaction_body(request):
            found = exchange
            break

    if not check(found is not None, "a summary request is present in the captures",
                 f"looked at {len(exchanges)} exchange(s) under {captures}"):
        return

    # Scanning finds ANY compaction in the directory, including one a previous run
    # answered correctly, and every assertion below then passes about THAT exchange while
    # reporting success for a run in which no compaction occurred. Two things could make
    # the match stale -- newer traffic sitting after it, or simply enough time having
    # passed -- so compare against the CLOCK rather than against the ordering, which
    # covers a run that produced no captures at all as well as one that produced some.
    if not args.exchange:
        age_ms = None
        meta_path = os.path.join(captures, f"{found}-req-meta.json")
        meta = load_json(meta_path) if os.path.exists(meta_path) else None
        received = (meta or {}).get("received_at_ms")
        if isinstance(received, int):
            age_ms = int(time.time() * 1000) - received
        if age_ms is None:
            skipped(
                "the summary request came from the run being asserted",
                f"ex{found} carries no receive time, so it cannot be told from one an "
                "earlier run produced; pass --exchange to assert about a specific one",
            )
        elif age_ms > STALE_COMPACTION_MS:
            skipped(
                "the summary request came from the run being asserted",
                f"ex{found} was received {age_ms // 60000} minutes ago, so it predates "
                "this run; pass --exchange to assert about a specific one",
            )

    info(f"summary request at exchange {found}")

    # It must not have been forwarded. The request capture is written before the
    # decision to answer locally, so the request is always present; a forward body
    # or an upstream response is what would show it went to the provider anyway.
    forwarded = os.path.exists(os.path.join(captures, f"{found}-fwd-body"))
    check(not forwarded, "the summary request was not forwarded upstream",
          "a fwd-body capture exists, so the provider answered this, not us")

    response_meta = os.path.join(captures, f"{found}-resp-meta.json")
    check(not os.path.exists(response_meta),
          "no upstream response was recorded for the summary request",
          "an upstream response capture exists for this exchange")

    # And the reply must carry the form the harness looks for, read from the source
    # that serves it rather than from a copy here -- comparing two of this probe's own
    # constants would assert a property of the probe and pass in every build.
    served = served_summary_text(args.repo)
    if served is None:
        skipped("the reply carries the summary form the harness extracts",
                f"could not read the served text from {SUMMARY_SOURCE}")
    else:
        check(SUMMARY_OPEN in served and SUMMARY_CLOSE in served,
              "the reply carries the summary form the harness extracts",
              f"the served text does not carry {SUMMARY_OPEN}/{SUMMARY_CLOSE}: {served[:80]}")

    # A summary request is not a turn, so it must leave no decision row behind. Rows
    # carry the exchange they describe, which identifies them exactly -- a time window
    # would also have to guess which boot's log to read.
    directory = os.path.join(args.state_dir, "decisions")
    if not os.path.isdir(directory):
        skipped("the summary request produced no decision row",
                f"no decision log at {directory} to read")
        return
    rows = []
    for name in os.listdir(directory):
        try:
            with open(os.path.join(directory, name), "r", encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if line:
                        rows.append(json.loads(line))
        except (OSError, ValueError):
            continue

    # A search that could not have found anything proves nothing about this exchange,
    # so require the log to describe some exchange before reading absence from it.
    identified = [r for r in rows if r.get("exchange_id") is not None]
    if not check(identified,
                 "the decision log covers exchanges, so absence in it means something",
                 f"{len(rows)} row(s) across every boot, none carrying an exchange"):
        return

    target = int(found)
    matching = [r for r in identified if r.get("exchange_id") == target]
    check(not matching, "the summary request produced no decision row",
          f"{len(matching)} row(s) name exchange {target}, so it was processed as a turn: "
          f"{[r.get('outcome') for r in matching][:3]}")


def cmd_harvested(args):
    """Report what the harness stored after a summary was answered here.

    The request that follows a compaction is the only place the harvested form can
    be read: the reply is transformed before it is stored, so what the model goes
    on to see is not what was served. This reports the array shape and those exact
    bytes, and asserts the one property the re-anchor contract depends on, that
    nothing in the stored text can be mistaken for a join key. The join is made
    from lineage state, so a second weaker key in prose would be a silent hazard.
    """
    captures = args.captures
    if not os.path.isdir(captures):
        raise SystemExit(f"no capture directory at {captures}")

    after = int(args.after)
    seen = {name.split("-", 1)[0] for name in os.listdir(captures) if "-" in name}
    later = sorted(int(e) for e in seen if e.isdigit() and int(e) > after)

    if not check(later, "a request followed the summary request",
                 f"no exchange after {after} under {captures}; the session ended "
                 "before the harness sent anything else, so nothing stored it"):
        return

    found = None
    stored = None
    for exchange in later:
        body = os.path.join(captures, f"{exchange}-req-body")
        if not os.path.exists(body):
            continue
        try:
            request = load_json(body)
        except (ValueError, OSError):
            continue
        text = stored_summary_form(request)
        if text is not None:
            found, stored = exchange, text
            break

    if not check(found is not None, "the harness stored a summary it can be read from",
                 f"looked at {len(later)} exchange(s) after {after} and none opens with "
                 "a harvested summary; the harness may have discarded the reply"):
        return

    info(f"harvested summary in exchange {found}")

    request = load_json(os.path.join(captures, f"{found}-req-body"))
    for index, message in enumerate(request.get("messages", [])):
        content = message.get("content")
        kinds = (
            [b.get("type") for b in content if isinstance(b, dict)]
            if isinstance(content, list)
            else ["scalar"]
        )
        info(f"  [{index}] {message.get('role')} {kinds}")
    info(f"stored bytes: {stored!r}")

    # The negative control runs first. Asserting that no token is present proves
    # nothing unless this same search is shown to find one, and the search is the
    # part most likely to be wrong.
    planted = token_shaped("msg_ck0123456789abcdef01234567")
    if not check(planted, "the token search can find a token",
                 "a planted identifier was not matched, so finding none below would "
                 "say nothing about the stored text"):
        return

    present = token_shaped(stored)
    check(not present, "the stored summary carries nothing token-shaped",
          f"found {present[:4]}, which a reader could mistake for a join key")


DESCENT_FIELDS = (
    "lineage_switched",
    "descent_edge_id",
    "prior_conversation_key",
    "prior_epoch",
    "new_epoch",
    "constituents",
    "compaction_observed",
)


def sent_requests(state_dir):
    """Every request this gateway sent to the context service, oldest first.

    Read from the dump directory rather than the capture directory: captures hold
    what the harness sent US, which cannot answer what we then claimed. Each entry is
    (path, body). Keyed by array fingerprint on disk, so ordering comes from write
    time rather than from any number in the name.
    """
    # A sibling of the state directory, not a child of it: the gateway writes its three
    # directories side by side under one data root.
    root = os.path.join(os.path.dirname(os.path.abspath(state_dir)), "aiproxy-response-dump")
    if not os.path.isdir(root):
        return []
    out = []
    for path in sorted(
        glob.glob(os.path.join(root, "*.request.json")), key=os.path.getmtime
    ):
        try:
            with open(path) as handle:
                out.append((path, json.load(handle)))
        except (OSError, ValueError):
            continue
    return out


def compaction_exchanges_since(captures, since_epoch):
    """The exchanges in `captures` that carry a summary request, written since `since_epoch`.

    Used to tell "no descent because nothing was replaced" apart from "no descent
    because the replacement went unreported". Those need opposite reactions, and the
    wire alone cannot distinguish them.
    """
    if not os.path.isdir(captures):
        return []
    found = []
    seen = {name.split("-", 1)[0] for name in os.listdir(captures) if "-" in name}
    for exchange in sorted(int(e) for e in seen if e.isdigit()):
        path = os.path.join(captures, f"{exchange}-req-body")
        if not os.path.exists(path) or os.path.getmtime(path) < since_epoch:
            continue
        try:
            with open(path) as handle:
                request = json.load(handle)
        except (OSError, ValueError):
            continue
        if is_compaction_body(request):
            found.append(exchange)
    return found


def cmd_descent(args):
    """Assert what the gateway told the context service about a replaced conversation.

    Reads the module requests the gateway actually sent, so this measures the wire
    rather than the gateway's own account of it. The two fail differently: a bug in how
    the descent is composed shows here, while a bug in how it is reported would not.
    """
    sent = sent_requests(args.state_dir)
    following = [
        (path, body)
        for path, body in sent
        if os.path.getmtime(path) >= float(args.since)
    ]

    # A conversation the run is not driving can still send: an unacknowledged descent
    # stays outstanding and re-offers itself on any pass of the conversation it belongs
    # to. Selecting by time alone excludes those only for as long as nobody touches that
    # conversation, which is a circumstance rather than a property, and the reading it
    # produces is true about the wrong subject.
    if args.session:
        following = [
            (path, body)
            for path, body in following
            if str(body.get("session_id", "")).split("\u241f")[0] == args.session
        ]

    if not sent:
        skipped(
            "the gateway recorded what it sent",
            "no request dumps on disk. Either the dump directory is unset on the "
            "running gateway or this build predates the request record, and without "
            "it every claim below would rest on the far side's account of what we "
            "sent rather than on the bytes we sent",
        )
        return
    if not following:
        skipped(
            "a request followed the summary request",
            f"{len(sent)} request(s) on disk, none written since the marker; the turn "
            "carrying the descent never reached the transform",
        )
        return

    carrying = [
        (path, body) for path, body in following if body.get("lineage_switched") is True
    ]

    # Absent descent only means something once a summary request has been seen. A run
    # where the harness never compacted has nothing to descend from, so calling that a
    # failure would send a reader hunting a defect that cannot exist, and would do it on
    # exactly the quiet runs where nothing went wrong.
    if not carrying:
        compactions = compaction_exchanges_since(args.captures, float(args.since))
        if not compactions:
            skipped(
                "a request reported replacing an earlier conversation",
                f"{len(following)} request(s) were sent and none of them was a summary "
                "request, so no history was replaced and there is nothing to report; "
                "drive a compaction before asserting a descent",
            )
            return
        print(
            f"  INFO  {len(compactions)} summary request(s) in range: {compactions}"
        )

    if not check(
        bool(carrying),
        "a request reported replacing an earlier conversation",
        f"{len(following)} request(s) were sent and none carried lineage_switched, "
        "though the harness did ask for a summary; the replacement went unreported",
    ):
        return

    path, body = carrying[0]
    print(f"  INFO  descent reported in {os.path.basename(path)}")

    missing = [field for field in DESCENT_FIELDS if field not in body]
    check(
        not missing,
        "the descent carries every field the far side reads",
        f"absent: {missing}. A field the reader defaults rather than requires is "
        "indistinguishable from one deliberately set to that default",
    )

    prior = body.get("prior_conversation_key")
    check(
        isinstance(prior, str) and bool(prior),
        "the replaced conversation is named",
        f"prior_conversation_key was {prior!r}; without it the earlier conversation's "
        "history cannot be found again",
    )
    check(
        prior != body.get("session_id"),
        "the replaced conversation differs from the current one",
        "a descent whose two ends are the same conversation would have the far side "
        "copy history onto itself",
    )

    hops = body.get("constituents")
    check(
        isinstance(hops, list) and bool(hops),
        "the hops travel with the descent",
        f"constituents was {hops!r}; without them the far side cannot resume from work "
        "it already holds and must copy from the beginning",
    )
    if isinstance(hops, list) and hops:
        check(
            len(hops) <= 5,
            "the hop list stays within its bound",
            f"{len(hops)} hops travelled; the bound exists so an unanswered run cannot "
            "grow the request without limit",
        )
        shaped = all(
            isinstance(hop, list) and len(hop) == 3 and isinstance(hop[2], int)
            for hop in hops
        )
        check(
            shaped,
            "each hop is a positional triple",
            f"first hop was {hops[0]!r}; the reader indexes these rather than looking "
            "up names, so the shape is the contract",
        )
        # The consumer walks this list from the declared origin and refuses the whole
        # descent if it cannot follow it, so matching endpoints are not enough: the
        # chain has to be continuous at every position.
        check(
            hops[0][0] == prior,
            "the chain starts at the declared origin",
            f"declared {prior!r} but the first hop starts at {hops[0][0]!r}; the origin "
            "is unreachable from the list meant to lead to it",
        )
        gaps = [(one, two) for one, two in zip(hops, hops[1:]) if one[1] != two[0]]
        check(
            not gaps,
            "the chain has no gap between hops",
            f"{gaps[0][0]!r} does not continue into {gaps[0][1]!r}" if gaps else "",
        )
        rising = [(one, two) for one, two in zip(hops, hops[1:]) if not two[2] > one[2]]
        check(
            not rising,
            "each hop advances past the last",
            f"{rising[0][0]!r} then {rising[0][1]!r}" if rising else "",
        )
        check(
            hops[-1][1] == body.get("session_id"),
            "the newest hop ends at the conversation in use",
            f"last hop ended at {hops[-1][1]!r} but the request is for "
            f"{body.get('session_id')!r}; a descent that does not reach the current "
            "conversation can never be answered",
        )

    observed = body.get("compaction_observed")
    if args.expect_observed:
        check(
            observed is True,
            "the replacement is reported as explained by a summary request",
            f"compaction_observed was {observed!r}; the far side reads anything but "
            "true as a refusal to carry the history forward",
        )
    else:
        check(
            observed is False,
            "the replacement is reported as unexplained",
            f"compaction_observed was {observed!r}; on this leg the history must NOT "
            "be carried across, and only an explicit false says so",
        )

    ordinary = [
        os.path.basename(other_path)
        for other_path, other in following
        if other is not body
        and any(field in other for field in DESCENT_FIELDS)
        and other.get("lineage_switched") is not True
    ]
    check(
        not ordinary,
        "ordinary turns carry no descent fields",
        f"{ordinary} carried descent fields without reporting a replacement; an absent "
        "group and an explicit denial must stay distinguishable",
    )


def stored_summary_form(request):
    """The harvested summary the harness stored, if this request carries one.

    The harness does not store the reply as sent. It unwraps the summary tags and
    prefixes the result, then carries that forward as the whole prior conversation,
    so the bytes that appear in the next request are the harvested form and not the
    form served. Returns the text of the first message when it looks harvested.
    """
    messages = request.get("messages")
    if not isinstance(messages, list) or not messages:
        return None
    first = messages[0]
    if not isinstance(first, dict):
        return None
    content = first.get("content")
    blocks = content if isinstance(content, list) else [{"type": "text", "text": content}]
    text = "".join(
        block.get("text", "")
        for block in blocks
        if isinstance(block, dict) and block.get("type") == "text"
    )
    if not text:
        return None
    harvested = text.lstrip()
    if not (harvested.startswith(HARVESTED_PREFIX) or CONTINUED_MARKER in harvested):
        return None
    # The harness wraps the served text in boilerplate of its own, including a path to
    # the transcript it wrote. That path contains the session id, so judging the whole
    # stored message would report identifiers the reply never carried. Narrow to the
    # served text: everything after the prefix, up to the harness's next paragraph.
    body = re.search(
        rf"{re.escape(HARVESTED_PREFIX)}\s*\n?(.*?)(?:\n\n|$)", harvested, re.S
    )
    return body.group(1).strip() if body else harvested


def token_shaped(text):
    """Runs in `text` that could be mistaken for an identifier.

    The re-anchor contract on the other side reads lineage state rather than
    anything in this text, so a token here would be a second, weaker join key that
    a reword could silently break. This reports what is present rather than judging
    it, so the caller can assert absence against a demonstrated positive.

    An eight-letter word spelled from the letters a-f matches too, which is worth
    knowing before rewording perfectly good prose to satisfy it: the match is shown
    in the failure, so a reader can see it is a word. Kept deliberately wide, since
    missing a real identifier costs more than reading one false match.
    """
    return [
        match.group(0)
        for match in re.finditer(r"\b[0-9a-f]{8,}\b|\bmsg_[A-Za-z0-9]{4,}\b", text)
    ]


def is_compaction_body(request):
    """Whether a captured request body is a summary request.

    Mirrors the recogniser: the prompt arrives as a text block on the newest message
    the conversation authored, and is not necessarily the first block on it. The
    harness appends its own reminders after that message on some turns, so the
    request is not always the array's final element.
    """
    messages = request.get("messages")
    if not isinstance(messages, list) or not messages:
        return False
    authored = [
        message
        for message in messages
        if isinstance(message, dict) and message.get("role") != "system"
    ]
    if not authored:
        return False
    last = authored[-1]
    if last.get("role") != "user":
        return False
    content = last.get("content")
    blocks = content if isinstance(content, list) else [{"type": "text", "text": content}]
    for block in blocks:
        if not isinstance(block, dict):
            continue
        text = block.get("text")
        if isinstance(text, str) and text.startswith(COMPACT_PROMPT_PREFIX):
            return True
    return False


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rig-root", default=RIG_ROOT)
    parser.add_argument(
        "--repo",
        default=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        help="the checkout whose source serves the reply",
    )
    parser.add_argument("--captures", default=None)
    parser.add_argument("--state-dir", default=None)
    parser.add_argument("--connection", default=None)
    parser.add_argument("--module", default="thalamus")
    sub = parser.add_subparsers(dest="command", required=True)

    # Only the checks that read recorded evidence need the directories to exist;
    # the status-backed ones work against a gateway that has served no traffic yet.
    sub.add_parser("skew").set_defaults(func=cmd_skew, needs_disk=False)
    sub.add_parser("shape-fences").set_defaults(func=cmd_shape_fences, needs_disk=False)

    control = sub.add_parser("control")
    control.add_argument("--deploy-exchange", required=True)
    control.add_argument("--fault-exchange", required=True)
    control.add_argument(
        "--prefix",
        action="store_true",
        help="compare only the shared leading messages, for when the two captures "
        "are different turns and so cannot have equal arrays",
    )
    control.add_argument(
        "--min-prefix",
        type=int,
        default=10,
        help="reject a prefix comparison shorter than this, since a short overlap "
        "would pass trivially without excluding the build variable",
    )
    control.set_defaults(func=cmd_control, needs_disk=True)

    arc = sub.add_parser("arc")
    arc.add_argument("--first", type=int, required=True)
    arc.add_argument("--last", type=int, required=True)
    arc.add_argument("--boot", default=None)
    arc.add_argument("--expect-fenced", type=int, default=None)
    arc.add_argument(
        "--reapply-baseline",
        default=None,
        help="exchange id of the healthy pass before the fence, compared against "
        "the last healthy pass in range",
    )
    arc.set_defaults(func=cmd_arc, needs_disk=True)

    skeletons = sub.add_parser("skeletons")
    skeletons.add_argument(
        "--expect",
        choices=("whole-message", "tool-output"),
        default=None,
        help="require placeholders from a specific mechanism rather than either",
    )
    skeletons.add_argument(
        "--first",
        type=int,
        default=None,
        help="lowest exchange to consider, so an expectation is about this run's traffic",
    )
    skeletons.set_defaults(func=cmd_skeletons, needs_disk=True)

    shape = sub.add_parser("skeleton-shape")
    shape.add_argument("--exchange", required=True)
    shape.add_argument(
        "--protect",
        type=int,
        default=20,
        help="how many of the newest tool results are expected to be left intact",
    )
    shape.set_defaults(func=cmd_skeleton_shape, needs_disk=True)

    compaction = sub.add_parser("compaction")
    compaction.add_argument(
        "--exchange",
        default=None,
        help="the exchange to inspect; omit to search the newest captures",
    )
    compaction.set_defaults(func=cmd_compaction, needs_disk=True)

    harvested = sub.add_parser("harvested")
    harvested.add_argument(
        "--after",
        required=True,
        help="the exchange carrying the summary request; the harvested form is "
        "looked for in the requests that follow it",
    )
    harvested.set_defaults(func=cmd_harvested, needs_disk=True)

    descent = sub.add_parser("descent")
    descent.add_argument(
        "--since",
        required=True,
        help="unix timestamp marking the start of this run; requests written before it "
        "belong to earlier runs and cannot satisfy assertions about this one",
    )
    descent.add_argument(
        "--expect-observed",
        action="store_true",
        help="require the descent to report that a summary request explained it; omit "
        "for the rewind and restart-window legs, where it must NOT",
    )
    descent.add_argument(
        "--session",
        help="the conversation being driven. An earlier conversation's descent can "
        "still be outstanding and re-offer itself at any time, so without this the "
        "run reports on whichever descent it happens to find",
    )
    descent.set_defaults(func=cmd_descent, needs_disk=True)

    reduce = sub.add_parser("reduce")
    reduce.add_argument("--save", default=None, help="write the current counters as a baseline")
    reduce.add_argument("--since", default=None, help="compare against a saved baseline")
    reduce.add_argument(
        "--expect",
        choices=("delivered", "lost"),
        default=None,
        help="assert the delivery outcome; omit to only report movement",
    )
    reduce.add_argument(
        "--identities",
        action="store_true",
        help="also report each reduction call's id and arguments from captured "
        "traffic, for comparison against what the compaction module recorded",
    )
    reduce.set_defaults(func=cmd_reduce, needs_disk=False)

    args = parser.parse_args()
    # Two layouts are in use: a rig keeps its data under <root>/data/thalamus, while a
    # plain instance keeps it directly under <root>. Accept either, so pointing --rig-root
    # at an instance works rather than reporting a missing directory.
    data_root = os.path.join(args.rig_root, RIG_DATA_SUBDIR)
    if not os.path.isdir(data_root) and os.path.isdir(os.path.join(args.rig_root, "aiproxy-dump")):
        data_root = args.rig_root
    args.captures = args.captures or os.path.join(data_root, "aiproxy-dump")
    args.state_dir = args.state_dir or os.path.join(data_root, "aiproxy-state")
    args.connection = args.connection or os.path.join(args.rig_root, "run", "subc-connection.json")

    # Captures and the decision log must describe the same instance. Exchange numbers
    # are a per-instance counter, so any two instances hold the same numbers for
    # unrelated conversations -- reading one instance's captures against another's log
    # silently compares the wrong things, and an assertion that something is absent
    # would pass by looking somewhere it was never going to appear.
    if os.path.dirname(os.path.abspath(args.captures)) != os.path.dirname(
        os.path.abspath(args.state_dir)
    ):
        print(
            "error: captures and state directory belong to different instances:\n"
            f"  captures:  {args.captures}\n"
            f"  state dir: {args.state_dir}\n"
            "exchange numbers are per-instance, so these cannot be compared",
            file=sys.stderr,
        )
        return 2

    # Fail loudly on a bad path rather than reporting an empty but passing run:
    # a mistyped root would otherwise look indistinguishable from a drive step
    # that legitimately produced no evidence.
    if getattr(args, "needs_disk", True):
        for label, path in (
            ("capture directory", args.captures),
            ("state directory", args.state_dir),
        ):
            if not os.path.isdir(path):
                print(f"error: {label} not found: {path}", file=sys.stderr)
                return 2

    args.func(args)

    print()
    if failures:
        print(f"RESULT: {len(failures)} of {checks} checks FAILED")
        for label in failures:
            print(f"  - {label}")
        return 1
    # A run that asserted nothing is not a run that passed. Reporting success here
    # would make every unasserted path indistinguishable from a verified one, which
    # is the failure this harness exists to catch elsewhere. Recording a baseline is
    # the exception: it asserts nothing because its job is to capture state for a
    # later comparison, and it has done that job or raised.
    if checks == 0 and not getattr(args, "save", None):
        print("RESULT: NO CHECKS RAN \u2014 this proves nothing")
        print("  a subcommand that asserts nothing must not report success; pass the")
        print("  option that selects an expectation, or use a subcommand that asserts")
        return 2
    if skips:
        print(f"RESULT: {checks} checks passed, {skips} COULD NOT BE CHECKED")
        print("  the evidence those needed was absent, so they neither hold nor fail;")
        print("  treat this as an incomplete run rather than a verified one")
        return 3
    print(f"RESULT: all {checks} checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
