#!/usr/bin/env python3
"""Record synthetic Claude Code requests for MC's G8 replay tests using supplied binaries."""

import argparse
import copy
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import threading

from g8 import finish_run, json_lines, observe, read_store, require, Violation
from replay import (FakeUpstream, ReplayServer, decision_rows, http_post, load_inventory,
                    safe_headers, start_private_daemon, stop_private_processes)

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ('daemon', 'mc', 'mc-store', 'gateway', 'control', 'bundle'):
        parser.add_argument('--' + key, type=lambda p: Path(p).resolve(), required=True)
    parser.add_argument('--output', type=lambda p: Path(p).resolve(), default=HERE / 'g8/synthetic-hooks.json')
    parser.add_argument('--corpus', type=Path, default=HERE / 'g8/synthetic')
    parser.set_defaults(repo=REPO, mc_source=None, profile=False, hook_tee=True,
                        context_limit_tokens=None)
    return parser


def retry_scenarios(requests):
    """Select extra retry requests while leaving the stored request bodies intact."""
    meta = json.loads(requests[0]['meta'].read_bytes())
    kinds = meta.get('replay_hook_retries', [])
    require(kinds == ['plain', 'after_truncated_step'], 'synthetic corpus must select both forced retries')
    seed = json.loads(requests[0]['body'].read_bytes())
    require(len(seed['messages']) == 1 and seed['messages'][0]['role'] == 'user',
            'forced retry seed must offer exactly one pre_user hook')
    extended = copy.deepcopy(seed)
    tail = meta['replay_hook_retry_tail']
    require(tail['role'] == 'user', 'forced retry tail must be pre_user, not a freshness-gated assistant')
    extended['messages'].append(tail)
    return [('plain', seed, None), ('after_truncated_step', extended, seed)]


def force_retry(private, send, body, prefix):
    """Discard an answer, then resend through the gateway's saved hook request."""
    before = json_lines(private / 'hooks.jsonl')
    send(body, lost=True)
    rows = json_lines(private / 'hooks.jsonl')
    lost = [row for row in rows[len(before):] if row.get('error_code') == 'replay_hook_crash']
    require(len(lost) == 1, 'forced retry did not lose exactly one hook')
    lost = lost[0]
    require(lost['answer_bytes'] is not None, 'fault did not reach the provider answer boundary')
    lid, mid = lost['lineage_id'], lost['params']['subject_mid']
    store = read_store(private / 'data/cortexkit/thalamus/store.db')
    require(store['records'][(lid, mid)]['answer'] is None, 'lost hook was frozen instead of left unanswered')
    contexts = store['contexts']
    setups = sum(row['method'] == 'compaction.setup' for row in rows)
    if prefix is not None:
        send(prefix)
        rows = json_lines(private / 'hooks.jsonl')
        between = [row for row in rows if row['sequence'] > lost['sequence']]
        steps = [row for row in between if row['method'] == 'compaction.step']
        require(steps and all(row['params']['lineage_id'] == lid for row in steps),
                'truncated request did not step on the interrupted lineage')
        require(sum(row['method'] == 'compaction.setup' for row in rows) == setups,
                'truncated request ran a new setup')
        store = read_store(private / 'data/cortexkit/thalamus/store.db')
        require(store['contexts'] == contexts and store['records'][(lid, mid)]['answer'] is None,
                'truncated request forked or answered the interrupted fence')
    send(body)
    rows = json_lines(private / 'hooks.jsonl')
    resends = [row for row in rows if row['sequence'] > lost['sequence']
               and row['method'] == 'transform.hook']
    require(len(resends) == 1, 'retry did not resend exactly the unanswered hook')
    resend = resends[0]
    require(lost['params_bytes'] is not None and lost['params_bytes'] == resend['params_bytes']
            and lost['params'] == resend['params'] and lost['request_id'] == resend['request_id'],
            'retry changed exact hook params, served watermark, unserved subjects or request id')
    require(not resend.get('error_code') and resend['answer_bytes'] == lost['answer_bytes'],
            'retry did not reuse the lost provider answer bytes')
    require(sum(row['method'] == 'compaction.setup' for row in rows) == setups,
            'retry ran a new setup')
    record = read_store(private / 'data/cortexkit/thalamus/store.db')['records'][(lid, mid)]
    require(json.loads(bytes(record['answer']['wire'])) == [json.loads(bytes(resend['answer_bytes']))],
            'retry did not commit the resend answer')


def undispatched_completion(before, after):
    previous = {(row['lineage_id'], row['request_id']) for row in before}
    added = {(row['lineage_id'], row['request_id']) for row in after} - previous
    require(len(added) == 1, 'lost hook did not open exactly one completion')
    return added.pop()


def run(args):
    processes = []
    private = Path(tempfile.mkdtemp(prefix='g8-synthetic-')).resolve()
    private.chmod(0o700)
    server = None
    try:
        for key in ('daemon', 'mc', 'mc_store', 'gateway', 'control', 'bundle'):
            if not getattr(args, key).is_file():
                raise Violation('missing input: ' + key)
        server = ReplayServer(('127.0.0.1', 0), FakeUpstream)
        server.private, server.mode = private, 'gateway'
        server.records, server.records_lock = [], threading.Lock()
        server.response_statuses = {}
        threading.Thread(target=server.serve_forever, daemon=True).start()
        inventory = load_inventory(args.corpus)
        if len(inventory) != 1:
            raise Violation('synthetic corpus must contain exactly one native session')
        requests = next(iter(inventory.values()))
        scenarios = retry_scenarios(requests)
        # Hook ordinals include attempts, not only committed answers: lose the seed
        # and then the sole new pre_user in its extended, two-message history.
        previous_fault = os.environ.get('THALAMUS_REPLAY_HOOK_FAULT')
        os.environ['THALAMUS_REPLAY_HOOK_FAULT'] = '1,3'
        try:
            _, _, status, _, advertised, bundle, _ = start_private_daemon(
                private, args, '%s:%d' % server.server_address, processes)
        finally:
            if previous_fault is None:
                os.environ.pop('THALAMUS_REPLAY_HOOK_FAULT', None)
            else:
                os.environ['THALAMUS_REPLAY_HOOK_FAULT'] = previous_fault
        if advertised is None or advertised.raw() != bundle.read_bytes():
            raise Violation('bundle pin mismatch')
        events, seen, step_calls = [], set(), []

        def send(body, meta=None, lost=False):
            meta = meta or json.loads(requests[0]['meta'].read_bytes())
            expected_status = meta.get('replay_upstream_status', 200)
            before = len(server.records)
            before_decisions = len(decision_rows(private / 'state'))
            before_completions = read_store(private / 'data/cortexkit/thalamus/store.db')['completions'] if lost else []
            server.response_statuses[before] = expected_status
            # The corpus names its project as a placeholder; the gateway scopes a turn only
            # from Claude Code's working-directory line, which must name a real folder.
            if isinstance(body, dict):
                body = json.dumps(body, ensure_ascii=False, separators=(',', ':')).encode()
            body = body.replace(b'{{G8_PROJECT}}', str(private / 'project').encode())
            code, _, _ = http_post(status['bound_addr'], '/v1/messages', body,
                                    safe_headers(meta))
            if lost:
                require(code == 503 and len(server.records) == before,
                        'lost hook did not refuse before upstream dispatch')
                # The refused turn opened a completion but produced no forwarded
                # capture. Exclude that exact row from later capture correlation.
                completions = read_store(private / 'data/cortexkit/thalamus/store.db')['completions']
                seen.add(undispatched_completion(before_completions, completions))
                return
            if len(server.records) != before + 1:
                raise Violation('synthetic request did not dispatch exactly once')
            if (200 <= code < 300) != (200 <= expected_status < 300):
                raise Violation('synthetic request returned unexpected status %d' % code)
            events.extend(observe(private, args.control, seen))
            return sum((row.get('step_timing') or {}).get('compaction_step_count', 0)
                       for row in decision_rows(private / 'state')[before_decisions:])

        for _, body, prefix in scenarios:
            force_retry(private, send, body, prefix)
        for request in requests:
            step_calls.append(send(request['body'].read_bytes(), json.loads(request['meta'].read_bytes())))
        decisions = decision_rows(private / 'state')
        if not any((row.get('step_timing') or {}).get('compaction_step_count', 0) for row in decisions):
            raise Violation('synthetic corpus did not execute compaction.step')
        if len(step_calls) < 6 or not step_calls[4]:
            raise Violation('synthetic exact retry was not preceded by compaction.step')
        store = read_store(private / 'data/cortexkit/thalamus/store.db')
        if not any(context.get('descends_from') for context in store['contexts'].values()):
            raise Violation('synthetic retained-prefix fork was not observed')
        count = finish_run(private, args.control, args.output, events)
        print('G8 synthetic: %d requests, %d checked hook exchanges -> %s' %
              (len(server.records), count, args.output))
        return 0
    except (Violation, OSError, ValueError, KeyError) as exc:
        print('G8 synthetic: ' + str(exc), file=sys.stderr)
        return 1
    finally:
        stop_private_processes(processes)
        if server:
            server.shutdown()
            server.server_close()
        shutil.rmtree(private)


if __name__ == '__main__':
    os.umask(0o077)
    raise SystemExit(run(build_parser().parse_args()))
