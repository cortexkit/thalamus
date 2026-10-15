"""Privacy-safe served replay observations and release-build latency admission."""
import hashlib
import json
from pathlib import Path


def sha256(raw):
    return hashlib.sha256(raw).hexdigest()


def build_receipt(gateway, messages):
    """Bind Cargo's profile to the executable bytes, not its directory name."""
    gateway = gateway.resolve()
    artifacts = [row for row in messages if row.get('reason') == 'compiler-artifact'
                 and row.get('target', {}).get('name') == 'ck-thalamus'
                 and row.get('executable') and Path(row['executable']).resolve() == gateway]
    if not artifacts:
        raise ValueError('Cargo output has no ck-thalamus artifact for this executable')
    profile = artifacts[-1]['profile']
    if profile.get('debug_assertions') is not False or profile.get('opt_level') not in ('2', '3', 's', 'z'):
        raise ValueError('latency requires an optimized build without debug assertions')
    return {'format': 1, 'executable_sha256': sha256(gateway.read_bytes()), 'profile': profile,
            'features': artifacts[-1].get('features', [])}


def require_release_build(gateway, receipt_path):
    receipt = json.loads(receipt_path.read_bytes())
    if 'replay-harness' in receipt.get('features', []):
        raise ValueError('latency requires a gateway built without replay-harness')
    profile = receipt.get('profile', {})
    if profile.get('debug_assertions') is not False or profile.get('opt_level') not in ('2', '3', 's', 'z'):
        raise ValueError('latency requires an optimized build without debug assertions')
    if receipt.get('format') != 1 or receipt.get('executable_sha256') != sha256(gateway.read_bytes()):
        raise ValueError('build receipt does not match gateway executable bytes')
    return {'mode': 'release', 'profile': profile, 'features': receipt.get('features', []),
            'executable_sha256': receipt['executable_sha256']}


class ServedReplay:
    """Compare committed bytes by MID and count exact transport-free wire replays.

    The store comparison survives wrapper flips and compaction: an absent message
    is not a changed message. Wire coverage is reported separately so a run that
    never forwards tags cannot be mistaken for a successful replay experiment.
    """
    def __init__(self):
        self.committed = {}
        self.forwarded = {}

    def observe(self, records, wire):
        tagged_parts, replays = [], []
        changed = set()
        mismatches = 0
        matched = 0
        for record in records:
            mid, served = record['mid'], record['served'].encode()
            old = self.committed.get(mid)
            if old is not None and old != served:
                changed.add(mid)
            self.committed[mid] = served
            prior_wire = self.forwarded.get(mid)
            index = record.get('wire_index')
            if index is not None and wire:
                actual = wire[index] if index < len(wire) else None
                if actual != served:
                    mismatches += 1
                if mid in self.forwarded and self.forwarded[mid] != actual:
                    changed.add(mid)
                if actual is not None:
                    self.forwarded[mid] = actual
            if index is None or index >= len(wire) or wire[index] != served:
                continue
            matched += 1
            identity = sha256(mid.encode())
            for part in record['parts']:
                tagged_parts.append({'mid_sha256': identity, 'part_sha256': sha256(part.encode())})
            if prior_wire is not None:
                replays.append({'mid_sha256': identity, 'served_sha256': sha256(served)})
            self.forwarded[mid] = served
        return {'tagged_parts': tagged_parts, 'replays': replays,
                'served_messages_changed': len(changed), 'served_wire_mismatches': mismatches,
                'committed_served_messages': len(records),
                'forwarded_served_matches': matched}


def assert_stable_served(turns):
    if any(turn['served_messages_changed'] != 0 for turn in turns):
        raise ValueError('served message bytes changed between turns')
    if any(turn['served_wire_mismatches'] != 0 for turn in turns):
        raise ValueError('forwarded message differs from committed served bytes')


def latency_targets(turns, percentile):
    """Report observed decision-local cost, never assert on noisy wall time."""
    result = {}
    for lower, limit, target in ((0, 400, 25000), (400, 1500, 60000)):
        values = [timing['gateway_local_us'] for turn in turns
                  if lower < turn['input_messages'] <= limit for timing in turn['step_timing'] if timing]
        p99 = percentile(values, .99)
        result[str(limit)] = {'count': len(values), 'p50_us': percentile(values, .5),
                              'p99_us': p99, 'target_p99_us': target,
                              'within_target': p99 < target if p99 is not None else None}
    return result
