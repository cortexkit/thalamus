"""Checks for the Claude Code drop scenario: a model's ctx_reduce removes a marked message.

It reads the gateway's private captures and reports only counts, hashes and pass or
fail reasons, never conversation text.
"""

import json
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'cc_step_replay'))
from replay import parse_spans, signed_blocks  # noqa: E402

FILLER_TURNS = 5
# Magic Context never drops a tool result that is still recent: the newest three
# tool calls (each call with its result) are protected, along with a floor of newer
# tool output measured in tokens. A queued drop of the marker read can only apply once
# at least three later tool calls, with enough output, follow it. So the first filler
# turns each read one harmless file of about 3 KB.
FILLER_READS = 4
MAX_EXTRA_TURNS = 6
UNAVAILABLE = 'unavailable'


def strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, list):
        for item in value:
            yield from strings(item)
    elif isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from strings(item)


def marker_tags(body, marker):
    tags = set()
    for message in body.get('messages', []):
        content = message.get('content', [])
        for block in content if isinstance(content, list) else []:
            if block.get('type') == 'tool_result':
                for text in strings(block.get('content')):
                    if marker in text:
                        match = re.match(r'^\s*§(\d+)§ ', text)
                        if match:
                            tags.add(match[1])
    return sorted(tags, key=int)


def response_drops(raw, tool_names):
    """Read actual provider tool inputs, including fragmented streaming JSON."""
    try:
        content = json.loads(raw).get('content', [])
    except (ValueError, UnicodeDecodeError):
        tracked = {}
        complete = False
        for line in raw.splitlines():
            if not line.startswith(b'data: '):
                continue
            event = json.loads(line[6:])
            kind = event.get('type')
            index = event.get('index')
            if kind == 'content_block_start':
                tracked[index] = [event['content_block'], '']
            elif kind == 'content_block_delta' and event.get('delta', {}).get('type') == 'input_json_delta':
                tracked[index][1] += event['delta']['partial_json']
            elif kind == 'message_stop':
                complete = True
        if not complete:
            raise RuntimeError('drop_response_incomplete')
        content = []
        for block, partial in tracked.values():
            if partial:
                block['input'] = json.loads(partial)
            content.append(block)
    drops = []
    for block in content:
        if block.get('type') == 'tool_use' and block.get('name') in tool_names:
            value = block.get('input', {}).get('drop')
            # Only numeric drop expressions may leave the scratch root, never arbitrary input.
            if not isinstance(value, str) or not re.fullmatch(r'\d+(?:\s*(?:,|-)\s*\d+)*', value):
                raise RuntimeError('drop_input_not_numeric')
            drops.append(value)
    return drops


def measure_drop_exchange(original_raw, forwarded_raw, response_raw, marker):
    original = json.loads(original_raw)
    forwarded = json.loads(forwarded_raw)
    contains_marker = any(marker in text for text in strings(forwarded))
    marker_absent = not contains_marker
    names = [t['name'] for t in forwarded.get('tools', [])
             if re.search(r'(?:^|__)magic-context_ctx_reduce$', t.get('name', ''))]
    before = signed_blocks(parse_spans(original_raw))
    after = signed_blocks(parse_spans(forwarded_raw))
    return {'marker_absent': marker_absent,
            'source_marker_present': any(marker in text for text in strings(original)),
            'marker_tags': marker_tags(forwarded, marker),
            'model_drops': response_drops(response_raw, names),
            # A compaction view may replace earlier messages, which removes their thinking
            # blocks; that's allowed. Every block the forwarded request still carries must
            # be one Claude Code sent, byte for byte, and in the same order.
            'signed_thinking_byte_identical': all(retained_in_order(after[k], before[k]) for k in before),
            'signed_thinking_measured': sum(len(v) for v in after.values()),
            'signed_thinking_removed': sum(len(before[k]) - len(after[k]) for k in before)}


def retained_in_order(kept, original):
    """True when `kept` is a subsequence of `original`, compared as raw bytes."""
    position = iter(original)
    return all(any(block == candidate for candidate in position) for block in kept)


def future_step_lane_status(status):
    # Magic Context's status doesn't report the protected window or where it came from.
    # When it does, read it here; until then report it as unavailable, never guessed.
    return 'not reported by MC at this build'


def mc_summary(envelope):
    status = envelope.get('mc')
    if not isinstance(status, dict) or not isinstance(envelope.get('provider_session'), str):
        status = {}
    # Magic Context reports the step lane's queue under `step_lane`; its top-level
    # pending and tag counts read another store and stay 0 for step-lane conversations.
    lane = status.get('step_lane') if isinstance(status.get('step_lane'), dict) else {}
    queued = lane.get('queued_drops') if isinstance(lane.get('queued_drops'), dict) else {}
    admission = status.get('admission_tags', {})
    enabled = admission.get('enabled', UNAVAILABLE) if isinstance(admission, dict) else UNAVAILABLE
    return {'admission_tags': enabled if type(enabled) is bool else UNAVAILABLE,
            'pending_drop_count': status['pending_drop_count'] if type(status.get('pending_drop_count')) is int
                and status['pending_drop_count'] >= 0 else UNAVAILABLE,
            'tag_count': status['tag_count'] if type(status.get('tag_count')) is int
                and status['tag_count'] >= 0 else UNAVAILABLE,
            'step_lane_queued_drops': queued['total_count'] if type(queued.get('total_count')) is int
                and queued['total_count'] >= 0 else UNAVAILABLE,
            'step_lane_applied_drops_last_step': lane.get('applied_drops_last_step', UNAVAILABLE),
            'protected_floor_and_provenance': future_step_lane_status(status)}


def gateway_step_snapshot(current):
    """Only the last stored view/geometry, not a per-exchange range history."""
    lane = (current or {}).get('lane', {})
    applied = lane.get('applied') or {}
    template = lane.get('status_template')
    if isinstance(template, str):
        template = json.loads(template)
    template = template if isinstance(template, dict) else {}
    geometry = template.get('geometry') or {}
    estimate = template.get('estimate') or {}
    numeric = lambda value: value if type(value) is int and value >= 0 else UNAVAILABLE
    return {'last_applied_range': {k: numeric(applied.get(k)) for k in ('range_from', 'range_to')},
            'last_status_geometry': {k: numeric(geometry.get(k)) for k in ('usable_soft', 'usable_hard', 'absolute_wall')},
            'last_status_request_tokens': numeric(estimate.get('request_tokens'))}


def filler_file(number):
    return 'filler-%d.txt' % number


def filler_prompt(number):
    # Many short, distinct words exceed the reduced protected window without relying
    # on a provider's synthetic usage counter or a test-only policy override.
    text = ' '.join('garden pebble willow meadow lantern river orchard %d %d.' % (number, n)
                    for n in range(180))
    if number <= FILLER_READS:
        return ('Ordinary context note %d. %s LIVE_DROP_FILLER_READ: read only the file %s once, '
                'then acknowledge briefly; use no other tool.' % (number, text, filler_file(number)))
    return 'Ordinary context note %d. %s Acknowledge briefly; do not use tools.' % (number, text)


def scenario_prompts(first_prompt):
    prompts = [first_prompt + ' Do not quote or repeat the file contents.',
        'LIVE_DROP_CHECK_DROP: Call the ctx_reduce tool exactly once with {"drop":"N"}, '
        'where N is the numeric §N§ tag on the earlier tiny.txt Read result. '
        'Use the rendered tag, not a guess. Do not read the file again, quote its contents, '
        'or use any other tool. Then acknowledge briefly.']
    return prompts + [filler_prompt(n) for n in range(1, FILLER_TURNS + MAX_EXTRA_TURNS + 1)]


def assess_drop(report, final=False):
    turns = report['turns']
    rows = [(t['turn'], e) for t in turns for e in t['exchanges']]
    proof = report['drop_check']
    decisions = [d for t in turns for d in t['decisions']]
    proof['last_mc_pass_band'] = 'not reported on the step lane at this build'
    proof['last_mc_step_answer'] = next((d['mc_step_answer'] for d in reversed(decisions)
                                        if d['mc_step_answer']), UNAVAILABLE)
    proof['last_prefix_rebuilding'] = decisions[-1]['prefix_rebuilding'] if decisions else None
    proof['step_answer_counts'] = {kind: sum(d['mc_step_answer'] == kind for d in decisions)
                                   for kind in ('noop', 'compaction_message')}
    proof['every_measured_step_rewrites_prefix'] = bool(decisions) and all(
        d['mc_step_answer'] == 'compaction_message' for d in decisions)
    delta = proof['counter_delta']
    drops = [(turn, d) for turn, e in rows for d in e['drop']['model_drops']]
    proof['model_drop_calls'] = len(drops)
    # The step lane delivers through Magic Context's tool facade, which reports
    # acknowledged tags as `step_tags_acknowledged`; `server_queued` counts only the
    # older full-array delivery. Either one shows the drop reached Magic Context.
    delivered = delta.get('server_queued', 0) > 0 or delta.get('step_tags_acknowledged', 0) > 0
    if not drops or not delivered or not all(delta.get(k, 0) > 0 for k in ('intercepted', 'queued', 'resolved')):
        return (1 if final else 2), 'drop_not_delivered'
    if delta['queued'] != delta['resolved'] or any(delta.get(k, 0) for k in
            ('queue_dropped', 'parse_failed', 'enqueue_failed', 'tool_unauthorized')):
        return 1, 'drop_delivery_failed'
    if any(e['upstream_status'] != 200 or e['refused_upstream_status'] is not None for _, e in rows):
        return 1, 'drop_upstream_not_200'
    if any(not e['ctx_reduce_exact_surface'] for _, e in rows):
        return 2, 'ctx_reduce_surface_unmeasured'
    if any(not e['drop']['signed_thinking_byte_identical'] for _, e in rows):
        return 1, 'drop_signed_thinking_changed'
    if not sum(e['drop']['signed_thinking_measured'] for _, e in rows):
        return 2, 'drop_signed_thinking_unmeasured'
    target_tags = {tag for _, e in rows for tag in e['drop']['marker_tags']}
    # One exact target avoids accidentally proving that a different message was removed.
    if len(target_tags) != 1 or not any(d == next(iter(target_tags)) for _, d in drops):
        return 1, 'drop_target_unproven'
    introduced = False
    first_absent = None
    present_count = 0
    for turn, e in rows:
        evidence = e['drop']
        if not evidence['marker_absent']:
            if first_absent:
                return 1, 'drop_marker_reappeared'
            introduced = True
            present_count += 1
        elif introduced:
            if turn <= drops[0][0] or not evidence['source_marker_present']:
                return 1, 'drop_marker_disappeared_without_reduction'
            if first_absent is None:
                first_absent = turn
                decisions = [d for d in turns[turn - 1]['decisions'] if d['exchange_id'] == e['exchange_id']]
                if not any(d['outcome'] == 'rewritten' and d['mc_step_answer'] == 'compaction_message'
                           for d in decisions):
                    return 1, 'drop_rewriting_pass_unmeasured'
    proof['first_absent_turn'] = first_absent
    proof['present_requests_before_application'] = present_count
    proof['core_proven'] = False
    if not first_absent:
        return (1 if final else 2), 'drop_not_applied_within_bound'
    proof['core_proven'] = True
    statuses = [t['mc_status'] for t in turns if t.get('mc_status')]
    if not statuses or any(s['admission_tags'] is not True for s in statuses):
        return 2, 'drop_admission_tags_not_enabled'
    # For a conversation on the step contract, Magic Context reports its queued drops
    # under `step_lane.queued_drops`. The top-level pending and tag counts describe its
    # older full-array path and are null for these conversations, so they prove nothing.
    if any(s['step_lane_queued_drops'] == UNAVAILABLE for s in statuses):
        return 2, 'drop_mc_evidence_unavailable'
    queued = lambda t: t['mc_status']['step_lane_queued_drops']
    drained_turns = [t['turn'] for index, t in enumerate(turns)
                     if queued(t) == 0 and any(queued(earlier) >= 1 for earlier in turns[:index])]
    proof['pending_drop_drained'] = first_absent in drained_turns if first_absent else bool(drained_turns)
    if not proof['pending_drop_drained']:
        return 2, 'drop_mc_application_unconfirmed'
    return 0, None
