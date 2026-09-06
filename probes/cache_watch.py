#!/usr/bin/env python3
"""Report loss of the previous request's cached prefix, separately for each session.

A short read is evidence of lost retention, not permission for a rewrite. The body
comparison names changed sections; scheduler evidence must establish entitlement.
Incomplete captures are retried and reported as unmeasured, never called clean.
"""
import argparse
import glob
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cache_bust import decode_body

DEFAULT_CAPTURES = os.path.expanduser('~/.local/share/cortexkit/thalamus/aiproxy-dump')


def load_sample(captures, exchange):
    """Read one response's input-side meter and its exact request identity."""
    def load(suffix):
        with open(os.path.join(captures, f'{exchange}-{suffix}')) as f:
            return json.load(f)
    meta = load('req-meta.json')
    headers = {}
    for name, value in meta['headers']:
        headers.setdefault(name.lower(), []).append(value)
    session = headers.get('x-claude-code-session-id', [])
    agent = headers.get('x-claude-code-agent-id', [])
    if len(session) != 1 or len(agent) > 1:
        raise ValueError('missing or ambiguous session identity')
    request = load('fwd-body')
    messages = request.get('messages', [])
    # Single-message auxiliary calls must not replace a conversation's baseline.
    if len(messages) < 2:
        return None
    response = load('resp-meta.json')
    if response.get('status') != 200:
        return None
    text = decode_body(os.path.join(captures, f'{exchange}-resp-body'))
    for line in text.splitlines():
        if not line.startswith('data:'):
            continue
        try:
            event = json.loads(line[5:].strip())
        except ValueError:
            continue
        if event.get('type') != 'message_start':
            continue
        usage = event.get('message', {}).get('usage', {})
        names = ('cache_read_input_tokens', 'cache_creation_input_tokens', 'input_tokens')
        if any(type(usage.get(k)) is not int or usage[k] < 0 for k in names):
            raise ValueError('missing or invalid input-side usage')
        return dict(exchange=exchange, key=(session[0], agent[0] if agent else '', request.get('model')),
                    timestamp=meta['received_at_ms'], request=request,
                    read=usage[names[0]], created=usage[names[1]], input=usage[names[2]])
    raise ValueError('opening usage event not yet readable')


def without_markers(value):
    if isinstance(value, dict):
        return {k: without_markers(v) for k, v in value.items() if k != 'cache_control'}
    if isinstance(value, list):
        return [without_markers(v) for v in value]
    return value


def compare(previous, current, epsilon=32):
    """Compare the retained prefix, not current hit percentage or appended volume.

    The tolerance permits small token-accounting differences, not a percentage of
    the conversation. A large append can lower hit percentage without losing any
    previously cached tokens. Long gaps and reversed timestamps need new baselines.
    """
    if previous is None or previous['key'] != current['key']:
        return None
    gap = current['timestamp'] - previous['timestamp']
    if gap < 0 or gap > 15 * 60 * 1000:
        return None
    expected = previous['read'] + previous['created']
    missing = expected - current['read'] - current['input']
    if missing <= epsilon:
        return None
    changed = []
    for section in ('tools', 'system', 'messages'):
        a = without_markers(previous['request'].get(section))
        b = without_markers(current['request'].get(section))
        if a != b:
            if section == 'messages' and isinstance(a, list) and isinstance(b, list):
                at = next((i for i, (x, y) in enumerate(zip(a, b)) if x != y), min(len(a), len(b)))
                changed.append(f'messages[{at}]')
            else:
                changed.append(section)
    return dict(previous=previous['exchange'], exchange=current['exchange'],
                session=current['key'][0], missing_cached_tokens=missing,
                read=current['read'], created=current['created'], changed=changed,
                verdict='CACHE_SHORT_READ', entitlement='unclassified')


class Monitor:
    def __init__(self, captures, session=None, epsilon=32, since_exchange=0):
        self.captures, self.session, self.epsilon = captures, session, epsilon
        self.since_exchange = since_exchange
        self.done, self.baselines, self.pending = set(), {}, set()

    def poll(self):
        paths = glob.glob(os.path.join(self.captures, '*-resp-body'))
        exchanges = sorted((os.path.basename(p).split('-')[0] for p in paths), key=int)
        alerts = []
        for exchange in exchanges:
            if int(exchange) < self.since_exchange or exchange in self.done:
                continue
            try:
                sample = load_sample(self.captures, exchange)
            except (OSError, ValueError, KeyError, TypeError) as error:
                if exchange not in self.pending:
                    print(f'UNMEASURED ex{exchange}: {error}', flush=True)
                self.pending.add(exchange)
                continue
            self.pending.discard(exchange)
            self.done.add(exchange)
            if sample is None or (self.session and sample['key'][0] != self.session):
                continue
            old = self.baselines.get(sample['key'])
            alert = compare(old, sample, self.epsilon)
            if alert:
                alerts.append(alert)
            # A delayed capture must never rewind a baseline already advanced past it.
            if old is None or sample['timestamp'] >= old['timestamp']:
                self.baselines[sample['key']] = sample
        return alerts


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--captures', default=DEFAULT_CAPTURES)
    p.add_argument('--session')
    p.add_argument('--since-exchange', type=int, default=0)
    p.add_argument('--interval', type=float, default=3)
    p.add_argument('--epsilon-tokens', type=int, default=32)
    p.add_argument('--once', action='store_true')
    p.add_argument('--quiet-for', type=float, default=0)
    args = p.parse_args()
    if not os.path.isdir(args.captures) or args.interval <= 0 or args.epsilon_tokens < 0:
        p.error('capture directory and positive interval required; tolerance must be nonnegative')
    monitor = Monitor(args.captures, args.session, args.epsilon_tokens, args.since_exchange)
    initial = monitor.poll()
    if args.once:
        for item in initial: print(json.dumps(item), flush=True)
        return 1 if initial else (2 if monitor.pending or not monitor.baselines else 0)
    print('WATCH_READY prior-prefix retention; initial history used as baseline only', flush=True)
    count = 0
    last_activity = time.monotonic()
    try:
        while True:
            time.sleep(args.interval)
            before = len(monitor.done)
            for item in monitor.poll():
                count += 1
                print(json.dumps(item), flush=True)
            if len(monitor.done) != before:
                last_activity = time.monotonic()
            if args.quiet_for and time.monotonic() - last_activity >= args.quiet_for:
                print('WATCH_QUIET no completed samples; not evidence of health', flush=True)
                last_activity = time.monotonic()
    except KeyboardInterrupt:
        return 1 if count else (2 if monitor.pending else 0)


if __name__ == '__main__':
    sys.exit(main())
