#!/usr/bin/env python3
"""Record synthetic Claude Code requests for MC's G8 replay tests using supplied binaries."""

import argparse
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import threading

from g8 import finish_run, observe, read_store, Violation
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
        _, _, status, _, advertised, bundle, _ = start_private_daemon(
            private, args, '%s:%d' % server.server_address, processes)
        if advertised is None or advertised.raw() != bundle.read_bytes():
            raise Violation('bundle pin mismatch')
        inventory = load_inventory(args.corpus)
        if len(inventory) != 1:
            raise Violation('synthetic corpus must contain exactly one native session')
        events, seen, step_calls = [], set(), []
        for turn, request in enumerate(next(iter(inventory.values())), 1):
            meta = json.loads(request['meta'].read_bytes())
            expected_status = meta.get('replay_upstream_status', 200)
            before = len(server.records)
            before_decisions = len(decision_rows(private / 'state'))
            server.response_statuses[before] = expected_status
            # The corpus names its project as a placeholder; the gateway scopes a turn only
            # from Claude Code's working-directory line, which must name a real folder.
            body = request['body'].read_bytes().replace(b'{{G8_PROJECT}}', str(private / 'project').encode())
            code, _, _ = http_post(status['bound_addr'], '/v1/messages', body,
                                    safe_headers(meta))
            if len(server.records) != before + 1:
                raise Violation('synthetic turn %d did not dispatch exactly once' % turn)
            if (200 <= code < 300) != (200 <= expected_status < 300):
                raise Violation('synthetic turn %d returned unexpected status %d' % (turn, code))
            events.extend(observe(private, args.control, seen))
            step_calls.append(sum((row.get('step_timing') or {}).get('compaction_step_count', 0)
                                  for row in decision_rows(private / 'state')[before_decisions:]))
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
