#!/usr/bin/env python3
"""Find prompt-cache busts and say what changed in the bytes that caused them.

The provider caches a PREFIX of the request, so a bust is always the same fact: some
byte early in the body differs from the previous request, and everything from there on
had to be re-read. The cost is visible in `cache_creation_input_tokens`; the CAUSE is
only visible by diffing the exact bytes forwarded on the two passes, which is why this
reads the capture directory rather than any counter.

    probes/cache_bust.py list                 # recent passes, busts marked
    probes/cache_bust.py explain 6105         # why that pass busted, against its predecessor
    probes/cache_bust.py diff 6104 6105       # first divergence between any two passes
    probes/cache_bust.py survey               # do the busts share a cause?

A bust is not automatically a defect, but neither is it excused by a reclaim being
visible in the diff. There are several reclaim lanes and they do NOT share one rule:
folding rewrites the prefix on purpose and pays for itself; agent drops are contracted to
cost one self-caused bust per command and batch the rest onto passes that are already
changing; supersession of superseded tool inputs is supposed to be gated the same way.
The governing expectation is that BELOW AN EXECUTE-CLASS THRESHOLD, NOTHING SHOULD BUST.

So `explain` names the lane rather than saying "a reclaim happened", because the useful
question is whether THAT lane was entitled to rewrite the prefix on THAT pass. Treating a
recognised mechanism as a justified one is how an ungated lane costing 396k creation
tokens across 45 passes was first written off here as expected cost.
"""
import argparse
import glob
import hashlib
import gzip
import json
import os
import re
import sys
import zlib

DEFAULT_CAPTURES = os.path.expanduser(
    "~/.local/share/cortexkit/thalamus/aiproxy-dump")
DEFAULT_DECISIONS = os.path.expanduser(
    "~/.local/share/cortexkit/thalamus/aiproxy-state/decisions")
DEFAULT_DUMPS = os.path.expanduser(
    "~/.local/share/cortexkit/thalamus/aiproxy-response-dump")

# Below this share of cached input, the pass is treated as a bust. Continuation passes sit
# at 98-100%, and a genuine prefix break lands far below, so the exact threshold is not
# load-bearing.
BUST_BELOW_PCT = 90.0

# The gateway plans folds against 167k rather than the model's 200k window, so fill
# reported here matches what the gateway itself was reacting to. Using the raw window
# would show a pass as comfortable while the gateway treated it as under pressure.
CONTEXT_DENOMINATOR = 167_000


def decode_body(path):
    """Response bodies are gzipped SSE, but not always, and a partial file is normal."""
    try:
        with open(path, "rb") as handle:
            raw = handle.read()
    except OSError:
        return ""
    if not raw:
        return ""
    for attempt in (
        gzip.decompress,
        lambda b: zlib.decompress(b, -zlib.MAX_WBITS),
        zlib.decompress,
        lambda b: b,
    ):
        try:
            return attempt(raw).decode("utf-8", "ignore")
        except Exception:
            continue
    return ""


def usage_of(captures, exchange):
    """Cache figures for one exchange, from the response's message_start event.

    Anthropic reports the SAME cache figures twice per response, in message_start and
    again in message_delta. Only the first is read here: a reader that counts both sees
    every request twice, which is a real reporting trap rather than a hypothetical one.
    """
    text = decode_body(os.path.join(captures, f"{exchange}-resp-body"))
    if not text:
        return None
    for line in text.splitlines():
        if not line.startswith("data: ") or '"message_start"' not in line:
            continue
        try:
            usage = json.loads(line[6:])["message"]["usage"]
        except Exception:
            return None
        read = usage.get("cache_read_input_tokens") or 0
        created = usage.get("cache_creation_input_tokens") or 0
        total = read + created
        return {
            "read": read,
            "created": created,
            # How much of the prompt the provider served from cache. NOT how full the
            # context is: a pass can sit at 99% here while using half the window, and
            # the two move independently. `fill_pct` below is the context measure.
            #
            # Named after the quantity because the short name invited the confusion --
            # a distribution of `pct` was once reported as a fill distribution, which
            # also made a split of cost-by-pct near-tautological, since low creation
            # and a high hit rate are the same fact stated twice.
            "hit_pct": (100.0 * read / total) if total else 0.0,
            "prompt_tokens": total,
            # Against the same denominator the gateway plans with, so this figure and
            # the one in the decision log answer the same question.
            "fill_pct": (100.0 * total / CONTEXT_DENOMINATOR) if total else 0.0,
        }
    return None


def forwarded(captures, exchange):
    """The exact bytes sent upstream, which is what the provider matched its cache against."""
    path = os.path.join(captures, f"{exchange}-fwd-body")
    try:
        with open(path, "rb") as handle:
            raw = handle.read()
    except OSError:
        return None, None
    if not raw:
        return None, None
    try:
        return raw, json.loads(raw)
    except ValueError:
        return raw, None


# Beyond this gap, two passes are not neighbours. A conversation resumed after hours
# shares no cache with what preceded it, so the difference between them describes the
# gap rather than anything a lane did. Minutes apart is ordinary thinking time; hours
# apart is a different sitting.
RESUMPTION_GAP_SECONDS = 15 * 60


def session_of(captures, exchange):
    """Which harness session a captured pass belongs to.

    Windows are selected by time or by count, and neither notices when a second
    conversation starts. Two sessions pooled into one rate produces a statistic about
    a population that does not exist -- the numbers stay arithmetically correct and
    describe nothing. Nothing in a pooled figure looks wrong, which is why this has to
    be checked rather than noticed.
    """
    meta_path = os.path.join(captures, f"{exchange}-req-meta.json")
    try:
        with open(meta_path) as handle:
            meta = json.load(handle)
    except (OSError, ValueError):
        return None
    for pair in meta.get("headers") or []:
        if (isinstance(pair, list) and len(pair) == 2
                and pair[0].lower() == "x-claude-code-session-id"):
            return pair[1]
    return None


def warn_if_pooled(captures, passes):
    """Say so when a window covers more than one conversation.

    Every window here is chosen by time or by count, and neither notices a second
    conversation starting inside it. A figure computed across two sessions describes a
    population that does not exist, and nothing about the number looks wrong.

    Warns rather than filters: which conversation a reader wants is theirs to choose,
    and silently dropping passes makes the window unrepresentative in the other
    direction.
    """
    sessions = {session_of(captures, exchange) for exchange in passes}
    sessions.discard(None)
    if len(sessions) > 1:
        print("  WARNING: this window spans {} sessions; figures below pool them"
              .format(len(sessions)))
        for name in sorted(sessions):
            print("    {}".format(name))
    return sessions


def comparable(captures, older, newer):
    """Whether two passes are close enough in time to be compared at all.

    A pass whose predecessor is hours away produces a difference that reads exactly like
    an enormous reclaim: every member present looks newly arrived, because the reference
    point is a conversation that has since moved on. Measured on a real resumption, that
    yielded a single row claiming 53 reclaimed members and 396,749 creation tokens -- a
    well-formed, plausible-looking row that was the largest in its window and described
    nothing.
    """
    # A different conversation is never a predecessor, however close in time. The gap
    # test alone catches this only when the sessions happen to be far apart -- two
    # started within the window would be compared against each other, and the diff
    # would describe neither.
    older_session = session_of(captures, older)
    newer_session = session_of(captures, newer)
    if older_session and newer_session and older_session != newer_session:
        return False
    try:
        gap = abs(os.path.getmtime(os.path.join(captures, f"{newer}-fwd-body"))
                  - os.path.getmtime(os.path.join(captures, f"{older}-fwd-body")))
    except OSError:
        return False
    return gap <= RESUMPTION_GAP_SECONDS


def conversational_passes(captures, limit):
    """Exchanges that carried a real conversation, newest last.

    Excludes liveness probes, passes with no forwarded copy, and SIDE REQUESTS -- the
    single-message calls the harness makes to name a conversation or check a quota. A side
    request carries a completely different m0, so a neighbour comparison reads it as the
    prefix being rewritten and then rewritten back. That produced twelve phantom
    zero-stable folds in a measurement of how much survives a fold, which is precisely the
    population that would have argued against acting on it.

    A real turn always carries at least m0 and one more message, which is the cheapest
    discriminator that does not depend on the harness's current probe shapes.
    """
    found = []
    for path in sorted(glob.glob(os.path.join(captures, "*-fwd-body")),
                       key=os.path.getmtime):
        exchange = os.path.basename(path).split("-")[0]
        raw, body = forwarded(captures, exchange)
        if body is None or len(body.get("messages") or []) < 2:
            continue
        found.append(exchange)
    return found[-limit:] if limit else found


def section_at(raw, offset):
    """Which top-level part of the request a byte offset falls in.

    Matches the key in its ARRAY-OPENING form (`"system":[`) rather than bare, because
    `"system"` also appears as a message ROLE inside the conversation. Searching for the
    bare word finds the first role instead of the top-level key and reports a divergence
    in the message array as a changed system prompt -- which sends the reader to entirely
    the wrong place, and did exactly that here before this was fixed.

    Still approximate: it assumes each top-level array appears once, which holds for the
    shapes this gateway forwards.
    """
    marks = []
    for key in ("messages", "system", "tools"):
        at = raw.find(f'"{key}":['.encode())
        if at >= 0:
            marks.append((at, key))
    marks.sort()
    current = "?"
    for at, key in marks:
        if offset >= at:
            current = key
    return current


def first_divergence(older, newer):
    limit = min(len(older), len(newer))
    for i in range(limit):
        if older[i] != newer[i]:
            return i
    return limit


def m0_text(body):
    messages = body.get("messages") or []
    if not messages:
        return ""
    content = messages[0].get("content")
    if isinstance(content, list) and content:
        return content[0].get("text") or ""
    return content if isinstance(content, str) else ""


def describe_m0(body):
    """The structural facts about m0 that explain most prefix changes."""
    text = m0_text(body)
    compartments = re.findall(r"^## ([0-9]+-[0-9]+)", text, re.M)
    return {
        "bytes": len(text),
        "compartments": len(compartments),
        "spans": compartments,
        "covered_systems": len(re.findall(r"<covered-system-message>", text)),
        "has_history": "<session-history>" in text,
    }


def cmd_list(args):
    passes = conversational_passes(args.captures, args.limit)
    warn_if_pooled(args.captures, passes)
    if not passes:
        print("NO PASSES: no forwarded conversational bodies in", args.captures)
        return 2

    shown = busts = 0
    previous = None
    for exchange in passes:
        usage = usage_of(args.captures, exchange)
        _, body = forwarded(args.captures, exchange)
        count = len(body.get("messages") or []) if body else 0
        if usage is None:
            print(f"  ex{exchange}  msgs={count:>3}  (no usage recorded)")
            continue
        shown += 1
        folded = previous is not None and count < previous
        mark = ""
        if usage["hit_pct"] < BUST_BELOW_PCT:
            busts += 1
            mark = "  <-- BUST" + ("  (on a folding pass)" if folded else "  (NO fold)")
        print(f"  ex{exchange}  msgs={count:>3}  read={usage['read']:>7} "
              f"created={usage['created']:>6}  {usage['pct']:5.1f}%{mark}")
        previous = count

    if not shown:
        print("NO USAGE: passes exist but none recorded cache figures; nothing to judge")
        return 2
    print(f"\n  {busts} bust(s) in {shown} pass(es) with usage")
    return 0


def cmd_diff(args):
    older_raw, older = forwarded(args.captures, args.older)
    newer_raw, newer = forwarded(args.captures, args.newer)
    if older_raw is None or newer_raw is None:
        print(f"MISSING: need forwarded bodies for both ex{args.older} and ex{args.newer}")
        return 2
    if older_raw == newer_raw:
        print(f"IDENTICAL: ex{args.older} and ex{args.newer} forwarded the same bytes")
        return 0

    at = first_divergence(older_raw, newer_raw)
    smaller = min(len(older_raw), len(newer_raw))
    print(f"  ex{args.older} {len(older_raw)}B  ->  ex{args.newer} {len(newer_raw)}B")
    print(f"  first differing byte: {at}  ({100.0*at/smaller:.1f}% into the shorter body)")
    print(f"  falls inside: {section_at(older_raw, at)}\n")

    window = args.context
    print(f"  ex{args.older}: ...{older_raw[max(0,at-window):at+window].decode('utf-8','replace')}")
    print(f"  ex{args.newer}: ...{newer_raw[max(0,at-window):at+window].decode('utf-8','replace')}")

    if older and newer:
        a, b = describe_m0(older), describe_m0(newer)
        print(f"\n  m0: {a['bytes']}B -> {b['bytes']}B, "
              f"compartments {a['compartments']} -> {b['compartments']}, "
              f"covered systems {a['covered_systems']} -> {b['covered_systems']}")
        gained = [s for s in b["spans"] if s not in a["spans"]]
        if gained:
            print(f"  new compartment span(s): {gained}")
    return 0


def cmd_explain(args):
    """Why one pass busted, judged against the pass before it."""
    passes = conversational_passes(args.captures, 0)
    warn_if_pooled(args.captures, passes)
    if args.exchange not in passes:
        print(f"MISSING: ex{args.exchange} has no forwarded conversational body")
        return 2
    index = passes.index(args.exchange)
    if index == 0:
        print(f"NO PREDECESSOR: ex{args.exchange} is the first pass on record, so there is")
        print("  no prefix it could have reused; a cold cache here is expected")
        return 2
    previous = passes[index - 1]

    usage = usage_of(args.captures, args.exchange)
    if usage is None:
        print(f"NO USAGE: ex{args.exchange} recorded no cache figures, so whether it busted")
        print("  is unknown -- this cannot be answered from the request bytes alone")
        return 2

    print(f"  ex{args.exchange}: read={usage['read']} created={usage['created']} "
          f"({usage['pct']:.1f}% cached)")
    if usage["hit_pct"] >= BUST_BELOW_PCT:
        print(f"  NOT A BUST: at or above {BUST_BELOW_PCT}% the prefix was reused normally")
        return 0

    older_raw, older = forwarded(args.captures, previous)
    newer_raw, newer = forwarded(args.captures, args.exchange)
    if older_raw is None or newer_raw is None or older is None or newer is None:
        print("MISSING: cannot compare, a forwarded body is absent or unparseable")
        return 2

    at = first_divergence(older_raw, newer_raw)
    where = section_at(older_raw, at)
    a, b = describe_m0(older), describe_m0(newer)
    older_count = len(older.get("messages") or [])
    newer_count = len(newer.get("messages") or [])

    print(f"  against ex{previous}: diverges at byte {at} inside `{where}`")
    print(f"  messages {older_count} -> {newer_count}, m0 {a['bytes']}B -> {b['bytes']}B, "
          f"compartments {a['compartments']} -> {b['compartments']}")

    # The reading. Folding is the expected cause and is not a defect; the others are worth
    # a look, and saying which is which is the entire value of this command.
    #
    # A FOLD IS IDENTIFIED BY ITS COMPARTMENTS, NOT BY THE MESSAGE COUNT. Reclaiming
    # usually shortens the array, but not always: when the fold covers less than the turn
    # added, the count GROWS on the very pass that rewrote m0. Keying on the count called
    # such a pass unexplained and pointed at a defect that was not there.
    print()
    gained = [s for s in b["spans"] if s not in a["spans"]]
    if gained or b["compartments"] > a["compartments"]:
        shape = "shrank" if newer_count < older_count else "still grew"
        print("  CAUSE: a fold. History moved into m0, so the cache prefix was rewritten")
        print("  deliberately. Expected, self-paying: the next passes re-cache the smaller")
        print(f"  prefix. New compartment span(s): {gained or 'none named'}")
        print(f"  (the array {shape} this pass: {older_count} -> {newer_count} messages)")
    elif newer_count < older_count:
        print("  CAUSE: the array shrank without gaining a compartment. Reduction or a")
        print("  history edit rather than a fold; both legitimately rewrite the prefix.")
    elif a["covered_systems"] != b["covered_systems"]:
        print("  CAUSE: the covered system-reminder set changed inside m0. The harness emits")
        print("  some reminders only on certain turns, and any that get absorbed into m0")
        print("  rewrite the prefix root when they come and go.")
    elif a["bytes"] != b["bytes"]:
        print("  CAUSE: m0 changed without a fold and without a reminder change. Worth")
        print("  reading the divergence window above -- this is the shape that is usually")
        print("  a defect rather than a cost.")
    elif where != "messages":
        print(f"  CAUSE: the divergence is in `{where}`, not the conversation. A changed")
        print("  system prompt or tool surface invalidates everything after it.")
    elif b"[dropped" in newer_raw[max(0, at - 200):at + 200]:
        print("  CAUSE: an agent drop landed (ctx_reduce). This lane is contracted to cost")
        print("  ONE self-caused bust per command: the first application takes every")
        print("  eligible member as a batch, and members still protected wait to ride a pass")
        print("  that is already changing bytes. So one such bust is the price; a SERIES of")
        print("  them, one member at a time, is a contract violation rather than a cost.")
    elif b'"reduced":true' in newer_raw[max(0, at - 300):at + 300]:
        print("  CAUSE: smart-drop supersession (a tool input replaced by its summary")
        print("  shell). SUPERSESSION IS NOT AUTOMATICALLY EXPECTED. Its members are")
        print("  supposed to arrive as a batch on a pressure pass or one already busting,")
        print("  so a single new shell on an otherwise-unchanged pass is the signature of a")
        print("  missing gate -- it cost 396k creation tokens over 45 passes when this lane")
        print("  ran ungated. Check `survey` for the one-at-a-time increment pattern.")
    else:
        print("  CAUSE: unclear from structure alone. The divergence is inside the message")
        print("  array with m0 unchanged, which should not normally break the prefix.")
    return 0


def reclaimed_members(body):
    """Which members are reclaimed, identified rather than counted.

    Counting conflates two different events. When a message leaves the array -- absorbed
    by a fold, or replaced when the since-materialization block fills in -- every member
    it carried vanishes from the count, and a count-based reader scores that as the lane
    removing something. It did not act at all.

    So members are keyed by the tool_use id they sit on, and the ids present on the whole
    array are tracked alongside. That separates the lane acting from the array changing
    underneath it, and catches a third case a count cannot express: a member that is still
    present but no longer reduced, which would mean something un-reduced it.
    """
    shells, drops, present = set(), set(), set()
    for index, message in enumerate(body.get("messages") or []):
        content = message.get("content")
        if not isinstance(content, list):
            continue
        for block in content:
            if not isinstance(block, dict):
                continue
            identity = block.get("id") or block.get("tool_use_id") or f"@{index}"
            present.add(identity)
            if block.get("type") == "tool_use":
                supplied = block.get("input")
                if isinstance(supplied, dict) and supplied.get("reduced") is True:
                    shells.add(identity)
            text = block.get("text") or (block.get("content")
                                         if isinstance(block.get("content"), str) else "")
            if isinstance(text, str) and text.startswith("[dropped"):
                drops.add(identity)
    return {"shells": shells, "drops": drops, "present": present}


def cmd_reclaim(args):
    """Every pass where the reclaim set changed, and whether it paid for itself.

    The last column is the load-bearing one. A batch riding a pass that was already
    rewriting bytes costs nothing extra; a batch that is the ONLY change on its pass caused
    its own bust. Token counts cannot separate those, so this reports the structural facts
    -- m0 byte-identical, compartment count unchanged -- alongside the cost.

    Members arriving one at a time is the shape worth spotting: these lanes are contracted
    to apply eligible members as a batch, so a run of single-member increments is a missing
    gate rather than a busy workload.
    """
    passes = conversational_passes(args.captures, args.limit)
    warn_if_pooled(args.captures, passes)
    previous = None
    applications = self_caused = spent = departures = 0
    skipped_boundaries = 0
    alone_self_caused = 0

    for exchange in passes:
        _, body = forwarded(args.captures, exchange)
        if body is None:
            continue
        members = reclaimed_members(body)
        m0 = describe_m0(body)
        if previous is not None and not comparable(args.captures, previous[2], exchange):
            # The session was resumed here; nothing about this pass can be attributed to
            # the previous one. Skipped rather than reported, since a row that cannot
            # mean anything is worse than an absent one.
            skipped_boundaries += 1
            previous = (members, m0, exchange)
            continue
        if previous is not None:
            before, prior_m0, _ = previous
            # Count a member as newly reclaimed only when it is still in the array. If a
            # member disappeared together with the message carrying it, the array changed
            # underneath rather than anything reclaiming it -- an earlier version scored
            # those disappearances as reclaim activity and reported a violation on a pass
            # where the only event was messages leaving.
            applied = ((members["shells"] - before["shells"])
                       | (members["drops"] - before["drops"]))
            gone = (((before["shells"] - members["shells"])
                     | (before["drops"] - members["drops"]))
                    - members["present"])
            unreduced = (((before["shells"] - members["shells"])
                          | (before["drops"] - members["drops"]))
                         & members["present"])
            if gone:
                departures += 1
            if applied or unreduced:
                applications += 1
                usage = usage_of(args.captures, exchange)
                created = usage["created"] if usage else 0
                pct = usage["hit_pct"] if usage else 0.0
                spent += created
                # Self-caused means nothing else on this pass was already rewriting
                # bytes. That needs both halves: an unchanged prefix AND a tail that
                # lost nothing. Testing only the prefix credited the lane with busts
                # it merely rode -- passes that evicted up to fourteen whole arcs from
                # the tail were reported as though the reclaim stood alone.
                #
                # The test is REMOVAL, not change. A live conversation appends on every
                # turn, so requiring an unchanged tail is a condition nothing can meet;
                # it returns zero rows and reads like a finding. Appends are the model
                # talking, removals are the engine reclaiming.
                removed = before["present"] - members["present"]
                alone = (m0["bytes"] == prior_m0["bytes"]
                         and m0["compartments"] == prior_m0["compartments"]
                         and not removed)
                if alone:
                    self_caused += 1
                    if len(applied) + len(unreduced) <= 1:
                        alone_self_caused += 1
                step = "+{} reclaimed".format(len(applied)) if applied else ""
                if unreduced:
                    step += "{}{} UN-REDUCED".format(" " if step else "", len(unreduced))
                verdict = "SELF-CAUSED" if alone else "rode another change"
                # Whether this member arrived on its own or beside other reclaimed
                # members, which says which of the compaction module's two paths
                # produced it. The path that runs when the conversation is near its
                # limit always removes whole messages first, so anything it reclaims
                # arrives with those removals beside it; a member that arrives alone
                # cannot have come from there. The count alone cannot say this, since
                # "+1" reads the same whether or not removals sat next to it.
                company = "alone" if len(applied) + len(unreduced) <= 1 else "with company"
                print("  ex{}  {:<26} {:5.1f}%  created={:>6}  {:<18} {}".format(
                    exchange, step, pct, created, verdict, company))
        previous = (members, m0, exchange)

    if departures:
        print("  ({} pass(es) also lost members with their messages, which is the array"
              .format(departures))
        print("   changing rather than the lane acting, and is not counted below)")

    if not applications:
        print("  no member was reclaimed in {} pass(es)".format(len(passes)))
        print("  NOTE: a zero is only meaningful if the workload could have triggered one.")
        print("  Supersession needs repeated edits to the same files, so a session that")
        print("  never did that proves nothing about whether the lane is gated.")
        return 0

    if skipped_boundaries:
        print("  ({} pass(es) followed a resumption and were skipped: with no comparable"
              .format(skipped_boundaries))
        print("   predecessor, their reclaim counts would describe the gap)")
    print("\n  {} pass(es) applied a reclaim across {} passes, {} cache-creation tokens"
          .format(applications, len(passes), spent))
    print("  self-caused (the reclaim was the only divergence): {}".format(self_caused))
    print("  of those, members that arrived ALONE: {}".format(alone_self_caused))
    print("  (a lone member cannot have come from the emergency path, which always")
    print("   evicts alongside it; company means the pass did other reclaim work too)")
    if self_caused:
        print("  Expected below an execute-class threshold: ZERO. Members are supposed to")
        print("  accumulate and apply as one batch on a pass already changing bytes.")
    return 0


def cmd_chain(args):
    """Find cache writes that nothing ever read back.

    Each pass pays to cache the region its trailing marker advanced over, so the NEXT
    pass should read back what this one read plus what it wrote. When that chain breaks,
    the previous pass's purchase was thrown away -- something rewrote a region that had
    just been cached.

    This is a different and sharper instrument than the bust percentage. A discarded write
    can hide inside a pass that still reports 94% cached, because the wasted region is
    small next to the surviving prefix; the ratio looks healthy and the money is gone
    anyway. That is how the supersession one-pass lag surfaced: not as a red row, but as a
    chain that skipped.

    Reports the fact and stops short of the verdict. A fold breaks the chain too and buys
    a smaller conversation for it, so the two are separated -- but whether an in-place
    rewrite was ENTITLED to discard that region depends on the lane and the pass class,
    which `explain` names and this cannot see.
    """
    passes = conversational_passes(args.captures, args.limit)
    warn_if_pooled(args.captures, passes)
    previous = None
    checked = dead = reclaimed = 0

    for exchange in passes:
        usage = usage_of(args.captures, exchange)
        if usage is None:
            previous = None  # A gap in the record is not evidence of a broken chain.
            continue
        if previous is not None:
            expected = previous[1]["read"] + previous[1]["created"]
            checked += 1
            if usage["read"] != expected:
                lost = expected - usage["read"]
                # A fold discards the cached prefix ON PURPOSE, and that also breaks the
                # chain. Reporting both identically is the same error as calling every
                # reclaim legitimate: it names WHAT happened without asking whether the
                # cost bought anything. A wasted write bought nothing; a fold bought a
                # smaller conversation.
                _, older = forwarded(args.captures, previous[0])
                _, newer = forwarded(args.captures, exchange)
                folded = False
                if older is not None and newer is not None:
                    before, after = describe_m0(older), describe_m0(newer)
                    folded = (after["compartments"] > before["compartments"]
                              or after["bytes"] != before["bytes"])
                if folded:
                    reclaimed += 1
                    print("  ex{}  prefix moved by a fold, {} token(s) rebuilt"
                          .format(exchange, lost))
                else:
                    dead += 1
                    print("  ex{}  in-place rewrite discarded {} token(s) ex{} had cached"
                          .format(exchange, lost, previous[0]))
        previous = (exchange, usage)

    if not checked:
        print("  no consecutive pass pairs with usage on record; nothing to chain")
        print("  a clean result here would mean the check never ran")
        return 2

    print("\n  {} consecutive pair(s) checked".format(checked))
    print("  prefix moved by a fold:   {}".format(reclaimed))
    print("  in-place rewrites:        {}".format(dead))
    if not dead:
        print("  nothing rewrote a region that had just been cached")
    else:
        print("  An in-place rewrite discards a cached region without the conversation")
        print("  shrinking, so the previous pass's purchase went unused. WHETHER THAT WAS")
        print("  ALLOWED depends on which lane did it and what that lane was entitled to")
        print("  on that pass -- run `explain` on the LATER exchange, which names it. This")
        print("  command reports the fact and deliberately does not rule on it.")
    return 0


def cmd_survey(args):
    """Do the busts share a cause, or is each one different?"""
    passes = conversational_passes(args.captures, args.limit)
    warn_if_pooled(args.captures, passes)
    folded = unfolded = 0
    total = 0
    previous_count = None
    previous_spans = None
    for exchange in passes:
        _, body = forwarded(args.captures, exchange)
        count = len(body.get("messages") or []) if body else 0
        usage = usage_of(args.captures, exchange)
        if usage and usage["hit_pct"] < BUST_BELOW_PCT:
            total += 1
            # Same rule as `explain`: compartments are the evidence of a fold, since a
            # fold that reclaims less than the turn added leaves the array longer.
            grew_history = (previous_spans is not None
                            and describe_m0(body)["compartments"] > previous_spans)
            if grew_history or (previous_count is not None and count < previous_count):
                folded += 1
            else:
                unfolded += 1
        previous_count = count
        previous_spans = describe_m0(body)["compartments"] if body else None

    if not total:
        print(f"  no busts in the last {len(passes)} pass(es)")
        return 0
    print(f"  busts: {total} in {len(passes)} passes")
    print(f"    on a folding pass:  {folded}   (expected: reclaiming rewrites the prefix)")
    print(f"    with no fold:       {unfolded}   (worth explaining individually)")
    if unfolded:
        print("\n  run `explain <exchange>` on the no-fold ones first")
    return 0


def harness_build(body):
    """Which harness build sent this request, from the billing header it carries.

    The id sits in the first system block, so an update changes the very first bytes of
    the request and expires anything cached from that point on. What survives is whatever
    the provider matched EARLIER in its own ordering, which reads tools before system --
    measured across one update: tools byte-identical and still read, all four system
    blocks unchanged except the first, and 72,865 tokens read anyway.

    So an update is a real boundary but a partial one, and it is invisible in every other
    signal: nothing in the gateway's counters or the module's decisions mentions it.
    Recorded so a later reader sees where it fell rather than averaging across it.
    """
    blocks = (body or {}).get("system")
    if not isinstance(blocks, list) or not blocks:
        return None
    first = blocks[0]
    text = first.get("text", "") if isinstance(first, dict) else ""
    found = re.search(r"cc_version=([\w.]+)", text)
    return found.group(1) if found else None


def prefix_blocks(body):
    """A hash per cacheable prefix section, in the order the provider matches them.

    Tools first, then each system block. That order is the provider's, not the request's:
    the body serialises messages, then system, then tools, so reading these in body order
    would name the wrong section as the one that broke.

    Recorded on every pass rather than reconstructed on demand. When a prefix stops
    matching, the question is always WHICH section moved, and answering it afterwards
    means hand-diffing two captures -- which is how a 102-byte block hid inside an
    otherwise identical 167KB prefix until someone went looking for it.
    """
    body = body or {}
    sections = [("tools", body.get("tools"))]
    for index, block in enumerate(body.get("system") or []):
        sections.append((f"system[{index}]", block))
    hashed = []
    for name, value in sections:
        raw = json.dumps(value, sort_keys=True).encode()
        hashed.append((name, hashlib.sha256(raw).hexdigest()[:10], len(raw)))
    return hashed


def cmd_prefix(args):
    """Which part of the cached prefix changed, pass to pass.

    Reports only the sections that moved, in provider match order, since a prefix stops
    matching at the FIRST section that differs and everything after it is a consequence
    rather than a cause.
    """
    passes = conversational_passes(args.captures, args.limit)
    warn_if_pooled(args.captures, passes)
    if len(passes) < 2:
        print(f"  only {len(passes)} conversational pass(es) on disk; nothing to compare")
        return 2

    rows = []
    for exchange in passes:
        _, body = forwarded(args.captures, exchange)
        rows.append((exchange, prefix_blocks(body), usage_of(args.captures, exchange)))

    changes = 0
    for (older, before, _), (newer, after, usage) in zip(rows, rows[1:]):
        moved = [(name, was, now, size)
                 for (name, was, _), (_, now, size) in zip(before, after)
                 if was != now]
        if not moved:
            continue
        changes += 1
        read = usage["read"] if usage else None
        line = f"  ex{older} -> ex{newer}"
        if read is not None:
            line += f"   cache read {read:,}"
        print(line)
        for name, was, now, size in moved:
            print(f"    {name:<12} {was} -> {now}   ({size:,}B)")
    if not changes:
        print(f"  the prefix held across all {len(rows)} passes")
        print("  (sections compared: "
              + ", ".join(name for name, _, _ in rows[0][1]) + ")")
    return 0


def conversation_keys(decisions):
    """Which conversation each exchange belonged to, from the gateway's decision log.

    Read rather than inferred. Two passes carrying similar content can belong to
    different conversations, and a compaction gives one conversation two keys -- the
    module's own resolution is the only thing that settles it.
    """
    found = {}
    for path in sorted(glob.glob(os.path.join(decisions, "*.jsonl")),
                       key=os.path.getmtime):
        with open(path) as handle:
            for line in handle:
                if not line.strip():
                    continue
                try:
                    row = json.loads(line)
                except ValueError:
                    # Skipping a bad line is safe ONLY because the writer emits each row
                    # as one complete buffer including its newline, from a single thread
                    # draining a channel (decision_log.rs). Producers hand rows over and
                    # never hold the file, so appends cannot interleave mid-line.
                    #
                    # If that ever changes, this skip becomes the thing that hides it: a
                    # torn line and an event that never happened are the same absence from
                    # here, and the reader has no way to tell them apart. Nothing about
                    # that dependency is visible at this end, which is why it is written
                    # down at this end.
                    continue
                exchange = row.get("exchange_id")
                if exchange is not None and row.get("resolved_key"):
                    found[f"{exchange:03d}"] = row["resolved_key"]
    return found


def descent_disposition(dumps, at, window=120):
    """Whether a compaction descent was settled near this pass, and how it went.

    The transform dumps are named by their own timestamp rather than the gateway's
    exchange number, so they are matched by time. The window is generous because the
    question is only whether THIS pass carried a descent, and descents are minutes apart
    at the closest.
    """
    if not os.path.isdir(dumps):
        return None
    for path in glob.glob(os.path.join(dumps, "*.response.json")):
        if abs(os.path.getmtime(path) - at) > window:
            continue
        try:
            with open(path, "rb") as handle:
                raw = handle.read()
        except OSError:
            continue
        if b"lineage_descent_disposition" not in raw:
            continue
        try:
            return json.loads(raw).get("lineage_descent_disposition")
        except ValueError:
            continue
    return None


def cmd_resumes(args):
    """What happens on the first pass back after a long idle gap.

    Two questions about a resumed session, and neither can be answered by driving: both
    need a gap longer than the provider's cache lifetime, and traffic is what makes gaps
    short. So this reads them out of whatever the day already produced.

    The first is whether the compaction module folds on the way back. It should: once the
    provider cache is genuinely dead, the prefix a fold would have preserved is gone
    anyway, so folding costs nothing and buys back the tail. The second is whether that
    fold is in fact free, which is why creation is reported for the resume pass and for
    the pass after it -- a fold that costs nothing shows as creation no higher than a
    resume that did not fold.

    Reported per resume rather than averaged. There are only a handful in a day, they
    differ in how long the gap was and how much history had accumulated, and a mean over
    six rows with that spread would describe none of them.
    """
    passes = conversational_passes(args.captures, args.limit)
    warn_if_pooled(args.captures, passes)
    if len(passes) < 2:
        print(f"  only {len(passes)} conversational pass(es) on disk; nothing to pair")
        return 2

    keys = conversation_keys(args.decisions)
    rows = []
    for exchange in passes:
        path = os.path.join(args.captures, f"{exchange}-fwd-body")
        _, body = forwarded(args.captures, exchange)
        rows.append({
            "exchange": exchange,
            "at": os.path.getmtime(path),
            "compartments": describe_m0(body)["compartments"] if body else None,
            "m0": m0_text(body) if body else "",
            "usage": usage_of(args.captures, exchange),
            "key": keys.get(exchange),
            "build": harness_build(body),
        })

    threshold = args.gap_minutes * 60
    resumes = []
    for previous, current in zip(rows, rows[1:]):
        gap = current["at"] - previous["at"]
        if gap >= threshold:
            resumes.append((previous, current, gap))

    if not resumes:
        newest = max(r["at"] for r in rows)
        oldest = min(r["at"] for r in rows)
        print(f"  no gap of {args.gap_minutes}+ minutes in the last {len(rows)} passes")
        print(f"  (they span {(newest - oldest) / 3600:.1f}h, so the session was"
              f" continuous rather than resumed)")
        return 0

    print(f"  {len(resumes)} resume(s) after a {args.gap_minutes}+ minute gap,"
          f" in the last {len(rows)} passes\n")
    for previous, current, gap in resumes:
        rebuilt = (previous["m0"] != current["m0"])
        # Three things can follow a long gap, and only one of them measures what this is
        # for. Coming back to the SAME conversation tests whether an expired cache made
        # the rebuild free. Starting a NEW one replaces the prefix identically but
        # rebuilds history nobody was caching for it. The third case is a conversation
        # that is new because the harness ran out of room and summarised itself: the
        # module carries the old history into the replacement, so it rebuilds for reasons
        # of identity rather than of cache lifetime, and it arrives holding history that
        # a content check would read as a continuation.
        #
        # The conversation key settles all three, and it is what the module actually
        # keyed its state on rather than anything inferred from the bytes: same key is a
        # continuation, a new key that took over a predecessor's history is the
        # summarised case, and a new key without one is a fresh start. The middle case is
        # reported rather than filtered, because resuming across a summary is worth
        # seeing -- it just says nothing about how long a cache lives.
        same_key = (previous["key"] is not None
                    and previous["key"] == current["key"])
        descended = descent_disposition(args.dumps, current["at"])
        usage = current["usage"] or {}
        created = usage.get("created")
        read = usage.get("read")
        print(f"  ex{current['exchange']}  after {gap / 60:.0f} min idle")
        if previous["build"] and current["build"] and previous["build"] != current["build"]:
            print(f"    the harness updated across this gap"
                  f" ({previous['build']} -> {current['build']}),"
                  " which moves the cached prefix for reasons of its own")
        if same_key:
            print(f"    prefix rebuilt on the way back: {'yes' if rebuilt else 'no'}"
                  f"   compartments {previous['compartments']}"
                  f" -> {current['compartments']}")
        elif descended:
            print(f"    resumed across a compaction ({descended}); the rebuild is lineage,"
                  " not lifetime")
        elif current["key"] is None or previous["key"] is None:
            print("    no conversation key recorded, so continuation cannot be established")
        else:
            # Not a free-cache observation, but not a cold start either: the system and
            # tools arrays are identical across conversations, so a new one still reads
            # that shared prefix. What it cannot inherit is the conversation itself.
            print("    a different conversation, which rebuilds its own history")
        if created is None:
            print("    no usage recorded for this pass")
        else:
            print(f"    creation {created:,}   cache read {read:,}")
            if same_key and rebuilt:
                # The whole question in one row. The compaction module assumes that after
                # an hour the provider's cache is gone, and rebuilds on that basis; if it
                # is right, the rebuild costs nothing because there was nothing left to
                # keep. A dead cache reads zero. A large read here would mean the module
                # threw away a cache that was still live.
                verdict = ("free, the cache had expired" if read == 0
                           else f"NOT free: {read:,} tokens were still cached")
                print(f"    -> {verdict}")
    print("\n  Only continuations answer the question. On one of those, a rebuilt prefix")
    print("  reading zero means the provider cache had already expired and the rebuild")
    print("  cost nothing; a large read would mean a live cache was discarded.")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--captures", default=DEFAULT_CAPTURES,
                        help="capture directory (default: the production gateway's)")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("list", help="recent passes with cache figures, busts marked")
    p.add_argument("--limit", type=int, default=40)
    p.set_defaults(func=cmd_list)

    p = sub.add_parser("diff", help="first divergence between two passes")
    p.add_argument("older")
    p.add_argument("newer")
    p.add_argument("--context", type=int, default=90)
    p.set_defaults(func=cmd_diff)

    p = sub.add_parser("explain", help="why one pass busted, against its predecessor")
    p.add_argument("exchange")
    p.set_defaults(func=cmd_explain)

    p = sub.add_parser("survey", help="whether the busts share a cause")
    p.add_argument("--limit", type=int, default=60)
    p.set_defaults(func=cmd_survey)

    p = sub.add_parser("reclaim",
                       help="reclaim-set changes, and whether each caused its own bust")
    p.add_argument("--limit", type=int, default=40)
    p.set_defaults(func=cmd_reclaim)

    p = sub.add_parser("chain",
                       help="cache writes that the following pass never read back")
    p.add_argument("--limit", type=int, default=40)
    p.set_defaults(func=cmd_chain)

    p = sub.add_parser("prefix",
                       help="which part of the cached prefix changed, pass to pass")
    p.add_argument("--limit", type=int, default=60)
    p.set_defaults(func=cmd_prefix)

    p = sub.add_parser("resumes",
                       help="what the first pass after a long idle gap cost")
    p.add_argument("--limit", type=int, default=400)
    p.add_argument("--decisions", default=DEFAULT_DECISIONS,
                   help="decision log directory (for conversation keys)")
    p.add_argument("--dumps", default=DEFAULT_DUMPS,
                   help="transform dump directory (for compaction descents)")
    p.add_argument("--gap-minutes", type=int, default=60,
                   help="idle gap that counts as a resume (default: the 1h cache lifetime)")
    p.set_defaults(func=cmd_resumes)

    args = parser.parse_args()
    if not os.path.isdir(args.captures):
        print(f"NO SUCH DIRECTORY: {args.captures}")
        print("  a count read from a directory that does not exist is not a clean result")
        return 2
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
