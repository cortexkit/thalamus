import argparse
import gzip
import http.client
import http.server
import json
import re
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import live_step_check as check
import drop_check as drop
import failure_evidence as evidence
from privacy_relay import PrivacyRelay, RequestScrubber
from ctx_reduce_mcp import SCHEMA, WIRE_NAME


class LiveStepCheck(unittest.TestCase):
    def test_private_root_ignores_personal_tmpdir_and_is_real_and_private(self):
        with patch.dict(os.environ, {'TMPDIR': '/var/folders/personal/run'}):
            root = check.private_root(True)
        try:
            self.assertTrue(root.is_dir())
            self.assertEqual(root.parent, Path('/tmp').resolve())
            self.assertEqual(root, root.resolve())
            self.assertTrue(root.name.startswith('g8-live-'))
            self.assertEqual(root.stat().st_mode & 0o777, 0o700)
            (root / 'project').mkdir()
            (root / 'project' / 'cwd.txt').write_bytes(subprocess.check_output(
                [sys.executable, '-c', 'import os;print(os.getcwd(),end="")'], cwd=root / 'project'))
            reported = (root / 'project' / 'cwd.txt').read_bytes()
            with patch('privacy_relay.pwd.getpwuid') as user, patch('privacy_relay.Path.home', return_value=Path('/Users/alice')):
                user.return_value.pw_name = 'alice'
                self.assertEqual(RequestScrubber().rewrite(reported), reported)
            self.assertEqual(Path(reported.decode()), root / 'project')
        finally:
            check.shutil.rmtree(root)

    def test_relay_rewrites_private_bytes_and_preserves_stream(self):
        body = (b'{ "text" : "The user\'s email address is alice@personal.org.\\n'
                b'alice /Users/alice/docs \\/Users\\/alice\\/file alice-extra malice \\\"quoted\\\" \\u2603 '
                b'other@elsewhere.net support@anthropic.com SUPPORT@ANTHROPIC.COM", "n":1.00 }')
        expected = (b'{ "text" : "The user\'s email address is user@example.com.\\n'
                    b'user /home/user/docs /home/user\\/file user-extra malice \\\"quoted\\\" \\u2603 '
                    b'user@example.com support@anthropic.com SUPPORT@ANTHROPIC.COM", "n":1.00 }')
        received, released = [], threading.Event()

        class Gateway(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def do_POST(self):
                received.append((self.path, dict(self.headers), self.rfile.read(int(self.headers['Content-Length']))))
                self.send_response(200)
                self.send_header('Content-Type', 'text/event-stream')
                self.send_header('Transfer-Encoding', 'chunked')
                self.send_header('X-Gateway', 'unchanged')
                self.end_headers()
                self.wfile.write(b'7\r\ndata: 1\r\n')
                self.wfile.flush()
                if released.wait(5):
                    self.wfile.write(b'7\r\ndata: 2\r\n0\r\n\r\n')

        gateway = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Gateway)
        thread = threading.Thread(target=gateway.serve_forever, daemon=True)
        thread.start()
        relay = None
        try:
            with patch('privacy_relay.pwd.getpwuid') as user, patch('privacy_relay.Path.home', return_value=Path('/Users/alice')):
                user.return_value.pw_name = 'alice'
                relay = PrivacyRelay('%s:%d' % gateway.server_address)
            client = http.client.HTTPConnection(relay.bound, timeout=5)
            self.addCleanup(client.close)
            client.request('POST', '/v1/messages?beta=true', body, {'X-Custom': 'keep', 'Host': 'original-host'})
            response = client.getresponse()
            self.assertEqual(response.status, 200)
            self.assertEqual(response.getheader('X-Gateway'), 'unchanged')
            self.assertEqual(response.read(7), b'data: 1')
            released.set()
            self.assertEqual(response.read(), b'data: 2')
            path, headers, forwarded = received[0]
            self.assertEqual(path, '/v1/messages?beta=true')
            self.assertEqual(forwarded, expected)
            self.assertEqual(int(headers['Content-Length']), len(expected))
            self.assertNotEqual(len(body), len(expected))
            self.assertEqual(headers['Host'], 'original-host')
            self.assertEqual(headers['X-Custom'], 'keep')
            self.assertFalse(relay.errors)
        finally:
            released.set()
            if relay:
                relay.close()
            gateway.shutdown()
            gateway.server_close()
            thread.join()

    def test_user_email_discovery_applies_to_every_occurrence_and_later_requests(self):
        with patch('privacy_relay.pwd.getpwuid') as user, patch('privacy_relay.Path.home', return_value=Path('/Users/alice')):
            user.return_value.pw_name = 'alice'
            scrubber = RequestScrubber()
        # Discovery also scrubs an employee's account, but not other Anthropic addresses.
        self.assertEqual(scrubber.rewrite(b'{"text":"# userEmail\\nThe user\'s email address is signed@anthropic.com. signed@anthropic.com"}'),
                         b'{"text":"# userEmail\\nThe user\'s email address is user@example.com. user@example.com"}')
        self.assertEqual(scrubber.rewrite(b'{"text":"signed@anthropic.com support@anthropic.com"}'),
                         b'{"text":"user@example.com support@anthropic.com"}')

    def test_defaults_do_not_enable_drop_or_short_circuit_cache_lifetime(self):
        args = check.build_parser().parse_args([
            '--daemon', 'd', '--mc', 'm', '--mc-store', 's', '--gateway', 'g',
            '--bundle', 'b', '--output', 'out'])
        self.assertFalse(args.with_drop)
        self.assertFalse(args.fake_upstream)
        self.assertEqual(args.wait_seconds, 330)
        self.assertEqual(args.model, 'claude-sonnet-5-5')
        self.assertIsNone(args.context_limit_tokens)
        self.assertIsNone(args.g8_output)

    def test_g8_script_has_ten_turns_and_only_scratch_file_tools(self):
        args = check.build_parser().parse_args([
            '--daemon', 'd', '--mc', 'm', '--mc-store', 's', '--gateway', 'g',
            '--bundle', 'b', '--control', 'c', '--claude', '/claude',
            '--output', 'report', '--g8-output', 'hooks'])
        command = check.claude_command(args, Path('/private'), None)
        self.assertIn('Read,Write,Bash', command)
        self.assertIn('Bash(ls:*)', command)
        self.assertIn('Bash(wc:*)', command)
        self.assertIn('Write', command)
        prompts = check.load(check.HERE / 'g8_conversation.json')
        self.assertEqual(len(prompts), 10)
        self.assertTrue(any('[G8_REMINDER]' in prompt for prompt in prompts))
        self.assertTrue(any('ultrathink' in prompt for prompt in prompts))

    def test_g8_prompt_hook_attaches_context_only_on_marked_turn(self):
        for prompt in ('ordinary prompt', '[G8_REMINDER] read summary.txt'):
            output = subprocess.check_output([sys.executable, str(check.HERE / 'g8_prompt_hook.py')],
                input=json.dumps({'prompt': prompt}).encode())
            if prompt.startswith('[G8_REMINDER]'):
                context = json.loads(output)['hookSpecificOutput']
                self.assertEqual(context['hookEventName'], 'UserPromptSubmit')
                self.assertIn('temporary G8 project', context['additionalContext'])
            else:
                self.assertEqual(output, b'')

    def test_g8_coverage_requires_observed_shapes_not_prompts(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertFalse(any(check.g8_coverage(root).values()))
            (root / '1-req-body').write_text(json.dumps({'thinking': {'type': 'adaptive'}, 'messages': [
                {'role': 'user', 'content': [{'type': 'text', 'text': 'prompt'},
                    {'type': 'text', 'text': '<system-reminder>context</system-reminder>'}]},
                {'role': 'assistant', 'content': [{'type': 'thinking', 'signature': 'sig'},
                    {'type': 'tool_use', 'id': 'call', 'name': 'Read', 'input': {}}]},
                {'role': 'user', 'content': [{'type': 'tool_result', 'tool_use_id': 'call', 'content': 'notes'}]}]}))
            self.assertTrue(all(check.g8_coverage(root).values()))

    def test_mcp_stdio_advertises_exact_canonical_tool_and_inert_result(self):
        requests = [{'jsonrpc': '2.0', 'id': 1, 'method': 'tools/list'},
                    {'jsonrpc': '2.0', 'id': 2, 'method': 'tools/call',
                     'params': {'name': 'magic-context_ctx_reduce', 'arguments': {'drop': '12'}}}]
        result = subprocess.run([sys.executable, str(check.HERE / 'ctx_reduce_mcp.py')],
                                input=''.join(json.dumps(r) + '\n' for r in requests),
                                text=True, capture_output=True, check=True)
        replies = [json.loads(line) for line in result.stdout.splitlines()]
        tool = replies[0]['result']['tools'][0]
        self.assertEqual('mcp__subc__' + tool['name'], WIRE_NAME)
        self.assertEqual(tool['inputSchema'], {
            'type': 'object', 'properties': {'drop': {'type': 'string', 'description': 'Tag IDs to drop'}},
            'required': ['drop'], 'additionalProperties': False})
        self.assertEqual(replies[1]['result'], {'content': [{'type': 'text', 'text': 'ok'}]})
        self.assertEqual(result.stderr, '')

    def test_live_environment_preserves_login_but_not_provider_overrides(self):
        with patch.dict(os.environ, {'HOME': '/login-home', 'CLAUDE_CONFIG_DIR': '/login-config',
                                     'ANTHROPIC_API_KEY': 'must-not-inherit',
                                     'ANTHROPIC_BASE_URL': 'https://wrong',
                                     'AIPROXY_UPSTREAM_HTTP': 'wrong',
                                     'CLAUDE_CODE_USE_BEDROCK': '1'}, clear=True):
            env = check.claude_environment(Path('/private'), '127.0.0.1:1234', False)
        self.assertEqual(env['HOME'], '/login-home')
        self.assertEqual(env['CLAUDE_CONFIG_DIR'], '/login-config')
        self.assertEqual(env['ANTHROPIC_BASE_URL'], 'http://127.0.0.1:1234')
        self.assertNotIn('ANTHROPIC_API_KEY', env)
        self.assertNotIn('AIPROXY_UPSTREAM_HTTP', env)
        self.assertNotIn('CLAUDE_CODE_USE_BEDROCK', env)
        self.assertRegex(env['ANTHROPIC_CUSTOM_HEADERS'], r'^x-ck-instance: [a-f0-9-]{36}$')

    def test_resume_is_not_combined_with_session_id_or_continue(self):
        args = argparse.Namespace(claude=Path('/claude'), model='claude-sonnet-5-5')
        command = check.claude_command(args, Path('/private'), 'session')
        self.assertIn('--strict-mcp-config', command)
        self.assertIn('--setting-sources=', command)
        self.assertIn('--no-chrome', command)
        self.assertEqual(command[-2:], ['--resume', 'session'])
        self.assertNotIn('--session-id', command)
        self.assertNotIn('--continue', command)
        self.assertNotIn('--bare', command)

    def test_private_daemon_omits_live_http_override_and_passes_soft_limit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'source'
            source.write_bytes(b'fixture')
            bundle = root / 'bundle'
            bundle.write_text('{}')
            db = root / 'fixture.db'
            sqlite3.connect(db).close()
            # The private daemon always runs the event bus: the gateway learns that a view is
            # ready only from the bus, so a replay without it can't exercise the async lane.
            args = argparse.Namespace(daemon=source, mc=source, gateway=source,
                mc_store=db, bundle=bundle, repo=check.REPO, control=source,
                context_limit_tokens=22000, hook_tee=True, bus=source, bus_launcher=source)
            for upstream in (None, '127.0.0.1:9999'):
                private = root / ('live' if upstream is None else 'fake')
                (private / 'runtime').mkdir(parents=True)
                (private / 'runtime/subc-connection.json').write_text('{}')
                # The replay refuses a Magic Context that doesn't describe the Claude Code
                # message format, so the stand-in describe answer names it.
                with patch('replay.subprocess.Popen') as popen, patch('replay.subprocess.check_output',
                        side_effect=[b'{}', b'{"serializer_profiles":["anthropic-messages"]}']):
                    popen.return_value.stdout.readline.return_value = b'{"ckbus_env":{"CKBUS_TEST":"1"}}'
                    check.start_private_daemon(private, args, upstream, [])
                config = json.loads((private / 'config/cortexkit/subc.jsonc').read_text())
                self.assertEqual(config['modules']['ckbus']['env'], {'CKBUS_TEST': '1'})
                env = config['modules']['thalamus']['env']
                self.assertEqual(env['AIPROXY_CONTEXT_LIMIT_TOKENS'], '22000')
                self.assertEqual(env['THALAMUS_HOOK_TEE'], str(private / 'hooks.jsonl'))
                if upstream is None:
                    self.assertNotIn('AIPROXY_UPSTREAM_HTTP', env)
                else:
                    self.assertEqual(env['AIPROXY_UPSTREAM_HTTP'], upstream)

    def exchange(self, root, status=200):
        secret = 'CONVERSATION_SECRET_MUST_NOT_APPEAR'
        body = {'model': 'claude-sonnet-5-5', 'thinking': {'type': 'adaptive',
                'block_binding': {'prefix_mismatch_behavior': 'drop_block'}},
                'messages': [{'role': 'assistant', 'content': [
                    {'type': 'thinking', 'thinking': secret, 'signature': 'SIGNATURE_SECRET'},
                    {'type': 'text', 'text': '[dropped §12§] ' + secret}]}],
                'tools': [{'name': WIRE_NAME, 'input_schema': SCHEMA}]}
        raw = json.dumps(body).encode()
        (root / '000-fwd-body').write_bytes(raw)
        (root / '000-req-body').write_bytes(raw)
        meta = root / '000-req-meta.json'
        meta.write_text(json.dumps({'exchange_id': 0, 'headers': [['anthropic-beta', 'beta-a']]}))
        (root / '000-resp-meta.json').write_text(json.dumps({'status': status}))
        (root / '000-resp-body').write_text(json.dumps({'error': {'type': 'invalid_request_error', 'message': secret}}))
        return meta, raw

    def test_report_does_not_copy_text_or_signatures(self):
        with tempfile.TemporaryDirectory() as directory:
            meta, _ = self.exchange(Path(directory))
            result = check.measure_exchange(meta, [])
        text = json.dumps(result)
        self.assertNotIn('CONVERSATION_SECRET', text)
        self.assertNotIn('SIGNATURE_SECRET', text)
        self.assertNotIn('[dropped', text)
        self.assertTrue(result['dropped_placeholder'])
        self.assertTrue(result['ctx_reduce_exact_surface'])
        self.assertEqual(result['signed_thinking_blocks'], 1)

    def test_actual_fake_beta_is_not_replaced_by_reconstruction(self):
        with tempfile.TemporaryDirectory() as directory:
            meta, raw = self.exchange(Path(directory))
            result = check.measure_exchange(meta, [{'body_sha256': check.sha(raw), 'beta': 'a,a'}])
        self.assertEqual(result['anthropic_beta']['value'], 'a,a')
        self.assertFalse(result['anthropic_beta']['entries_once'])
        self.assertFalse(result['anthropic_beta']['matches_reconstruction'])
        self.assertEqual(result['anthropic_beta']['provenance'], 'observed_by_fake_provider')

    def test_refused_rewrite_uses_real_upstream_status_and_error_type(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            meta, _ = self.exchange(root, 400)
            (root / '000-fwd-body').rename(root / '000-fwd-body-rejected')
            (root / '000-fwd-refusal.json').write_text('{"upstream_status":400}')
            result = check.measure_exchange(meta, [])
        self.assertEqual(result['upstream_status'], 400)
        self.assertEqual(result['error_type'], 'invalid_request_error')

    def test_compressed_provider_error_exports_only_type(self):
        raw = gzip.compress(b'{"error":{"type":"invalid_request_error","message":"PRIVATE"}}')
        self.assertEqual(check.error_type(raw, [('content-encoding', 'gzip')]), 'invalid_request_error')
        self.assertIsNone(check.error_type(raw[:10], [('content-encoding', 'gzip')]))

    def test_decision_uses_recorded_fields_not_inferred_outcome(self):
        result = check.decision_summary({'exchange_id': 3, 'outcome': 'rewritten',
            'reason': 'structural thinking mismatch', 'step_timing': {'compaction_step_count': 1,
            'prefix_rebuilding': 'expired_cache', 'mc_step_answer': 'noop'}})
        self.assertEqual(result['prefix_rebuilding'], 'expired_cache')
        self.assertEqual(result['mc_step_answer'], 'noop')
        self.assertEqual(result['reason'], 'structural thinking mismatch')
        self.assertIsNone(check.decision_summary({'exchange_id': 4,
            'outcome': 'rewritten'})['prefix_rebuilding'])

    def test_fenced_expiry_then_successful_noop_retry_is_not_a_pass(self):
        decision = {'exchange_id': 3, 'outcome': 'raw_only_fence',
                    'reason': 'structural thinking mismatch', 'mc_calls': {'compaction_step': 1},
                    'prefix_rebuilding': 'expired_cache', 'mc_step_answer': 'compaction_message'}
        retry = dict(decision, exchange_id=4, outcome='rewritten', prefix_rebuilding=None,
                     mc_step_answer='noop', reason=None)
        report = {'turns': [{'turn': 3, 'decisions': [decision, retry],
                             'exchanges': [{'exchange_id': 4, 'upstream_status': 200}]}]}
        self.assertEqual(check.assess_rebuild(report), (1, 'expired_rebuild_not_dispatched'))
        self.assertEqual(report['fenced_rebuild_decisions'], [decision])
        self.assertFalse(report['expired_rebuild_dispatched'])
        decision['outcome'] = 'rewritten'
        self.assertEqual(check.assess_rebuild(report)[0], 1)
        report['turns'][0]['exchanges'].append({'exchange_id': 3, 'upstream_status': 200})
        self.assertEqual(check.assess_rebuild(report), (0, None))

    def test_rebuild_requires_expiry_and_compaction_not_just_elapsed_time(self):
        report = {'turns': [{'turn': 3, 'decisions': [], 'exchanges': []}], 'wait_seconds': 330}
        self.assertEqual(check.assess_rebuild(report), (2, 'expired_cache_not_observed'))

    def test_history_shape_contains_only_roles_indices_and_counts(self):
        result = check.history_shape({'messages': [
            {'role': 'user', 'content': 'PRIVATE_TEXT'},
            {'role': 'assistant', 'content': [{'type': 'thinking', 'thinking': 'PRIVATE_THOUGHT',
                                             'signature': 'PRIVATE_SIGNATURE'}]}]})
        self.assertEqual(result['role_counts'], {'user': 1, 'assistant': 1})
        self.assertEqual(result['newest_assistant_thinking_blocks'], 1)
        self.assertNotIn('PRIVATE', json.dumps(result))

    def test_endpoint_geometry_is_parsed_without_source_text(self):
        details = {'part_index': 1, 'part_count': 2, 'role': 'assistant',
                   'coverage_ordinal': 8, 'source_ordinal': 8, 'range_from': 0,
                   'range_to': 11, 'partial_message_cut': False}
        result = check.decision_summary({'exchange_id': 3, 'outcome': 'raw_only_fence',
            'reason': 'compaction.step: endpoint_range_to: ' + json.dumps(details)})
        self.assertEqual(result['endpoint_diagnostic'], details)

    def test_refusal_watch_waits_for_the_upstream_body_capture(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / '000-fwd-refusal.json').write_text('{"upstream_status":400}')
            child = Mock(pid=1234)
            child.wait.side_effect = [subprocess.TimeoutExpired('claude', 0.2), 0]
            with patch('live_step_check.os.killpg') as group, patch('live_step_check.os.kill') as kill:
                self.assertEqual(check.wait_for_claude(child, root), 0)
                group.assert_not_called()
                kill.assert_not_called()
                child.terminate.assert_not_called()
            (root / '000-resp-meta.json').write_text('{"status":400}')
            child.wait.side_effect = [subprocess.TimeoutExpired('claude', 0.2), -15]
            child.poll.return_value = None
            with patch('live_step_check.os.killpg') as group, patch('live_step_check.os.kill') as kill:
                self.assertEqual(check.wait_for_claude(child, root), -15)
                # The CLI is stopped through the handle this probe holds; its group is left alone.
                child.terminate.assert_called_once_with()
                group.assert_not_called()
                kill.assert_not_called()


class DropCheck(unittest.TestCase):
    marker = 'marker-0123456789abcdefXYZ'

    def bodies(self):
        return {'system': [], 'messages': [
            {'role': 'assistant', 'content': [{'type': 'thinking', 'thinking': 'private thought', 'signature': 'private signature'}]},
            {'role': 'user', 'content': [{'type': 'tool_result', 'tool_use_id': 'read',
                                         'content': [{'type': 'text', 'text': '§19§ ' + self.marker}]}]}],
            'tools': [{'name': WIRE_NAME, 'input_schema': SCHEMA}]}

    def evidence(self, absent=False):
        original = json.dumps(self.bodies()).encode()
        forwarded = original.replace(self.marker.encode(), b'[dropped]') if absent else original
        return drop.measure_drop_exchange(original, forwarded, b'{"content":[]}', self.marker)

    def report(self, applied=True):
        turns = []
        for number in range(1, 8):
            evidence = self.evidence(absent=applied and number >= 4)
            evidence['model_drops'] = ['19'] if number == 2 else []
            decision = {'exchange_id': number, 'outcome': 'rewritten',
                        'mc_step_answer': 'compaction_message', 'prefix_rebuilding': None}
            turns.append({'turn': number, 'decisions': [decision], 'exchanges': [{
                'exchange_id': number, 'drop': evidence, 'upstream_status': 200,
                'refused_upstream_status': None, 'ctx_reduce_exact_surface': True}],
                'mc_status': drop.mc_summary({'provider_session': 'private-session', 'mc': {
                    'admission_tags': {'enabled': True, 'reason': 'enabled'},
                    'step_lane': {'queued_drops': {'total_count': 1 if number in (2, 3) else 0}}}})})
        return {'turns': turns, 'drop_check': {'counter_delta': {
            'intercepted': 1, 'queued': 1, 'resolved': 1, 'server_queued': 1}}}

    def test_marker_still_present_cannot_pass(self):
        self.assertFalse(self.evidence()['marker_absent'])

    def test_marker_absence_checks_entire_forwarded_request(self):
        body = self.bodies()
        original = json.dumps(body).encode()
        body['messages'][-1]['content'][0]['content'] = '[dropped]'
        body['system'] = [{'type': 'text', 'text': self.marker}]
        measured = drop.measure_drop_exchange(original, json.dumps(body).encode(), b'{"content":[]}', self.marker)
        self.assertFalse(measured['marker_absent'])
        body['system'] = []
        body[self.marker] = 'non-content value'
        measured = drop.measure_drop_exchange(original, json.dumps(body).encode(), b'{"content":[]}', self.marker)
        self.assertFalse(measured['marker_absent'])
        del body[self.marker]
        measured = drop.measure_drop_exchange(original, json.dumps(body).encode(), b'{"content":[]}', self.marker)
        self.assertTrue(measured['marker_absent'])
        self.assertTrue(measured['source_marker_present'])
        self.assertNotIn(self.marker, json.dumps(measured))
        self.assertNotIn('private thought', json.dumps(measured))
        self.assertNotIn('private signature', json.dumps(measured))

    def test_success_names_first_absent_turn_and_pending_transition(self):
        report = self.report()
        self.assertEqual(drop.assess_drop(report, final=True), (0, None))
        self.assertEqual(report['drop_check']['first_absent_turn'], 4)
        self.assertEqual(report['drop_check']['present_requests_before_application'], 3)
        self.assertTrue(report['drop_check']['pending_drop_drained'])
        self.assertTrue(report['drop_check']['core_proven'])

    def test_never_applied_drop_fails_closed_at_bound(self):
        report = self.report(applied=False)
        self.assertEqual(drop.assess_drop(report, final=True), (1, 'drop_not_applied_within_bound'))
        self.assertEqual(report['drop_check']['last_mc_step_answer'], 'compaction_message')
        self.assertFalse(report['drop_check']['core_proven'])

    def test_zero_model_drops_or_zero_deliveries_cannot_report_success(self):
        for missing in ('model', 'intercepted', 'queued', 'resolved', 'server_queued'):
            report = self.report()
            if missing == 'model':
                report['turns'][1]['exchanges'][0]['drop']['model_drops'] = []
            else:
                report['drop_check']['counter_delta'][missing] = 0
            with self.subTest(missing=missing):
                self.assertEqual(drop.assess_drop(report, final=True), (1, 'drop_not_delivered'))

    def test_no_pending_drop_transition_is_not_application_evidence(self):
        report = self.report()
        for turn in report['turns']:
            turn['mc_status']['step_lane_queued_drops'] = 0
        self.assertEqual(drop.assess_drop(report, final=True), (2, 'drop_mc_application_unconfirmed'))

    def test_missing_mc_evidence_and_disabled_tagging_do_not_pass(self):
        report = self.report()
        report['turns'][0]['mc_status']['step_lane_queued_drops'] = 'unavailable'
        self.assertEqual(drop.assess_drop(report, final=True), (2, 'drop_mc_evidence_unavailable'))
        report = self.report()
        report['turns'][0]['mc_status']['admission_tags'] = False
        self.assertEqual(drop.assess_drop(report, final=True), (2, 'drop_admission_tags_not_enabled'))

    def test_mc_summary_uses_only_supported_status_fields(self):
        self.assertEqual(drop.mc_summary({})['pending_drop_count'], 'unavailable')
        status = drop.mc_summary({'provider_session': 'secret', 'mc': {
            'admission_tags': {'enabled': True}, 'pending_drop_count': 1, 'tag_count': 4,
            'pass_trace': {'scheduler_history': ['private']}, 'step_lane': {'private': 'text'}}})
        self.assertEqual(status['pending_drop_count'], 1)
        self.assertEqual(drop.mc_summary({'provider_session': 's', 'mc': {
            'step_lane': {'queued_drops': {'total_count': 2}}}})['step_lane_queued_drops'], 2)
        self.assertEqual(status['protected_floor_and_provenance'], 'not reported by MC at this build')
        self.assertNotIn('private', json.dumps(status))
        self.assertNotIn('secret', json.dumps(status))

    def test_gateway_snapshot_exports_only_last_range_and_numeric_geometry(self):
        snapshot = drop.gateway_step_snapshot({'lane': {'applied': {
            'range_from': 0, 'range_to': 19, 'bytes': 'PRIVATE'}, 'status_template': json.dumps({
                'geometry': {'usable_soft': 24000, 'usable_hard': 90000, 'absolute_wall': 100000},
                'estimate': {'request_tokens': 22000}, 'messages': ['PRIVATE']})}})
        self.assertEqual(snapshot['last_applied_range'], {'range_from': 0, 'range_to': 19})
        self.assertEqual(snapshot['last_status_geometry']['usable_soft'], 24000)
        self.assertEqual(snapshot['last_status_request_tokens'], 22000)
        self.assertNotIn('PRIVATE', json.dumps(snapshot))

    def test_drop_must_target_observed_marker_tag(self):
        report = self.report()
        report['turns'][1]['exchanges'][0]['drop']['model_drops'] = ['20']
        self.assertEqual(drop.assess_drop(report, final=True), (1, 'drop_target_unproven'))

    def test_client_omission_is_not_a_gateway_drop(self):
        report = self.report()
        report['turns'][3]['exchanges'][0]['drop']['source_marker_present'] = False
        self.assertEqual(drop.assess_drop(report, final=True), (1, 'drop_marker_disappeared_without_reduction'))

    def test_marker_reappearance_or_unmeasured_rewrite_fails(self):
        report = self.report()
        report['turns'][-1]['exchanges'][0]['drop'] = self.evidence()
        self.assertEqual(drop.assess_drop(report, final=True), (1, 'drop_marker_reappeared'))
        report = self.report()
        report['turns'][3]['decisions'][0]['mc_step_answer'] = 'noop'
        self.assertEqual(drop.assess_drop(report, final=True), (1, 'drop_rewriting_pass_unmeasured'))

    def test_upstream_refusals_and_changed_or_zero_signed_thinking_fail(self):
        for field, value, error in [('upstream_status', 201, 'drop_upstream_not_200'),
                                    ('signed_thinking_byte_identical', False, 'drop_signed_thinking_changed'),
                                    ('signed_thinking_measured', 0, 'drop_signed_thinking_unmeasured')]:
            report = self.report()
            for turn in report['turns']:
                row = turn['exchanges'][0]
                (row if field == 'upstream_status' else row['drop'])[field] = value
            with self.subTest(field=field):
                self.assertEqual(drop.assess_drop(report, final=True)[1], error)

    def test_signed_thinking_spelling_is_compared_as_bytes(self):
        raw = json.dumps(self.bodies()).encode()
        changed = raw.replace(b'private signature', b'private signatur\\u0065')
        self.assertEqual(json.loads(raw), json.loads(changed))
        self.assertFalse(drop.measure_drop_exchange(raw, changed, b'{"content":[]}', self.marker)['signed_thinking_byte_identical'])

    def test_compaction_may_remove_thinking_but_never_alter_or_reorder_it(self):
        def body(*signatures):
            return json.dumps({'messages': [
                {'role': 'assistant', 'content': [
                    {'type': 'thinking', 'thinking': 't', 'signature': s}]} for s in signatures]}).encode()
        original = body('one', 'two', 'three')
        measure = lambda forwarded: drop.measure_drop_exchange(
            original, forwarded, b'{"content":[]}', self.marker)
        kept = measure(body('two', 'three'))
        self.assertTrue(kept['signed_thinking_byte_identical'])
        self.assertEqual((kept['signed_thinking_measured'], kept['signed_thinking_removed']), (2, 1))
        self.assertFalse(measure(body('three', 'two'))['signed_thinking_byte_identical'])
        self.assertFalse(measure(body('two', 'changed'))['signed_thinking_byte_identical'])

    def test_streamed_model_drop_input_is_reassembled_and_privacy_checked(self):
        events = [{'type': 'content_block_start', 'index': 1, 'content_block': {
                      'type': 'tool_use', 'name': WIRE_NAME, 'input': {}}},
                  {'type': 'content_block_delta', 'index': 1, 'delta': {'type': 'input_json_delta', 'partial_json': '{"drop":'}},
                  {'type': 'content_block_delta', 'index': 1, 'delta': {'type': 'input_json_delta', 'partial_json': '"19"}'}},
                  {'type': 'message_stop'}]
        raw = b''.join(b'data: ' + json.dumps(e).encode() + b'\n\n' for e in events)
        self.assertEqual(drop.response_drops(raw, [WIRE_NAME]), ['19'])
        with self.assertRaisesRegex(RuntimeError, 'drop_response_incomplete'):
            drop.response_drops(raw.rsplit(b'data: ', 1)[0], [WIRE_NAME])
        with self.assertRaisesRegex(RuntimeError, 'drop_input_not_numeric'):
            drop.response_drops(json.dumps({'content': [{'type': 'tool_use', 'name': WIRE_NAME,
                'input': {'drop': 'PRIVATE'}}]}).encode(), [WIRE_NAME])

    def test_filler_sequence_is_bounded_and_exceeds_two_thousand_words(self):
        prompts = drop.scenario_prompts('LIVE_STEP_CHECK_READ: read tiny.txt')
        self.assertEqual(len(prompts), 2 + 5 + 6)
        self.assertIn('LIVE_DROP_CHECK_DROP', prompts[1])
        self.assertGreater(sum(len(p.split()) for p in prompts[2:7]), 5000)
        # Magic Context protects the newest three tool calls from drops. The first
        # fillers each read one harmless file so the marker read is no longer among
        # them; the remaining fillers use no tools.
        reads = prompts[2:2 + drop.FILLER_READS]
        self.assertGreaterEqual(drop.FILLER_READS, 3)
        self.assertEqual([drop.filler_file(n) for n in range(1, drop.FILLER_READS + 1)],
                         [re.search(r'read only the file (\S+) once', p).group(1) for p in reads])
        self.assertTrue(all('do not use tools' in p for p in prompts[2 + drop.FILLER_READS:]))

    def test_live_runner_stops_after_five_fillers_or_six_extra_turns(self):
        for applied, expected_turns, expected_exit in ((True, 7, 0), (False, 13, 1)):
            with self.subTest(applied=applied), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                private = root / 'private'
                private.mkdir()
                source = root / 'input'
                source.write_bytes(b'{}')
                output = root / 'report.json'
                args = check.build_parser().parse_args([
                    '--daemon', str(source), '--mc', str(source), '--mc-store', str(source),
                    '--gateway', str(source), '--bundle', str(source), '--control', str(source),
                    '--claude', str(source), '--output', str(output), '--fake-upstream', '--drop-check'])
                count = [0]
                sent = []
                marker = []

                def start(*unused):
                    for name in ('project', 'gateway-captures', 'state', 'runtime'):
                        (private / name).mkdir()
                    (private / 'daemon.log').write_text('Private daemon diagnostic.\nOpaque value runtime-credential-value.\n')
                    (private / 'runtime/subc-connection.json').write_text(json.dumps({'token': 'runtime-credential-value'}))
                    bundle = private / 'bundle.json'
                    bundle.write_bytes(b'{}')
                    advertised = Mock()
                    advertised.raw.return_value = b'{}'
                    return None, private / 'connection', {'bound_addr': '127.0.0.1:1'}, None, advertised, bundle, {}

                def spawn(command, **kwargs):
                    count[0] += 1
                    sent.append(command[-1])
                    marker.append((private / 'project/tiny.txt').read_text().split()[-1])
                    kwargs['stdout'].write(json.dumps({'session_id': '12345678-1234-1234-1234-123456789abc'}).encode())
                    (private / 'gateway-captures' / ('%04d-req-meta.json' % count[0])).write_text('{}')
                    return Mock(returncode=0)

                def measure(path, records, token):
                    self.assertEqual(token, marker[0])
                    number = int(path.name.split('-')[0])
                    fixture = self.report(applied)['turns'][min(number, 7) - 1]['exchanges'][0]
                    fixture['exchange_id'] = number
                    return fixture

                def decisions(unused):
                    return [{'exchange_id': count[0], 'outcome': 'rewritten', 'step_timing': {
                        'mc_step_answer': 'compaction_message', 'compaction_step_count': 1}}]

                def status(*unused):
                    return {'provider_session': 'secret', 'mc': {'admission_tags': {'enabled': True},
                        'step_lane': {'queued_drops': {'total_count':
                            1 if count[0] in (2, 3) or (not applied and count[0] >= 2) else 0}}}}

                def stop(*unused):
                    (private / 'runtime/subc-connection.json').unlink()

                with patch.object(check, 'private_root', return_value=private), \
                     patch.object(check, 'start_fake', return_value='127.0.0.1:1'), \
                     patch.object(check, 'start_private_daemon', side_effect=start), \
                     patch.object(check.subprocess, 'Popen', side_effect=spawn), \
                     patch.object(check.subprocess, 'check_output', return_value=json.dumps({
                         'ctx_reduce': self.report()['drop_check']['counter_delta']}).encode()), \
                     patch.object(check, 'wait_for_claude'), patch.object(check, 'stop_private_processes', side_effect=stop), \
                     patch.object(check, 'measure_exchange', side_effect=measure), \
                     patch.object(check, 'decision_rows', side_effect=decisions), \
                     patch.object(check, 'active_lineage', return_value={'lineage': 'secret', 'current': {}}), \
                     patch.object(check, 'read_mc_session_status', side_effect=status):
                    self.assertEqual(check.run(args), expected_exit)
                report = json.loads(output.read_bytes())
                self.assertEqual(len(report['turns']), expected_turns)
                self.assertEqual(args.context_limit_tokens, 24000)
                self.assertEqual(report['drop_check']['extra_turns'], expected_turns - 7)
                self.assertTrue(report['private_root_removed'])
                self.assertNotIn(marker[0], output.read_text())
                self.assertTrue(all(marker[0] not in prompt for prompt in sent))
                if applied:
                    self.assertNotIn('failure_evidence', report)
                    self.assertEqual(list(root.glob('cc-drop-failure-*')), [])
                else:
                    folder = root / report['failure_evidence']['folder']
                    self.assertTrue(folder.is_dir())
                    self.assertIn('daemon_dated_logs', report['failure_evidence']['sources'])
                    self.assertTrue(report['failure_evidence']['sources']['daemon_stdout']['exists'])
                    row = report['failure_evidence']['sources']['daemon_stdout']['files'][0]
                    self.assertEqual((folder / row['file']).read_text(), 'Private daemon diagnostic.\nOpaque value [redacted].\n')
                    self.assertIsNone(report['reduce_enqueue_failure'])

    def test_fake_provider_finds_marker_tag_and_request_wire_name(self):
        program = '''
import {markerDropCall, startFakeProvider} from PROVIDER;
const marker = 'marker-0123456789abcdefXYZ';
const name = 'mcp__different__magic-context_ctx_reduce';
const body = {tools: [{name: 'Read'}, {name}], messages: [{role: 'user', content: [
  {type: 'text', text: '§999§ decoy'},
  {type: 'tool_result', content: [{type: 'text', text: '§19§ ' + marker}]}]}]};
const found = markerDropCall(body, marker);
let rejected = 0;
for (const text of [marker, 'decoy']) {
  const invalid = structuredClone(body);
  invalid.messages[0].content[1].content[0].text = text;
  try { markerDropCall(invalid, marker); } catch { rejected++; }
}
const ambiguous = structuredClone(body);
ambiguous.messages[0].content.push({type: 'tool_result', content: '§20§ ' + marker});
try { markerDropCall(ambiguous, marker); } catch { rejected++; }
const provider = await startFakeProvider({liveStep: {marker, filePath: '/tiny.txt'}});
try {
  const ask = async (b) => {
    const r = await fetch(provider.url + '/v1/messages', {method: 'POST', body: JSON.stringify(b)});
    if (r.status !== 200) throw new Error('unexpected_status');
    return (await r.json()).content;
  };
  const reminder = {type: 'text', text: '§999§ <system-reminder>fixture</system-reminder>'};
  const read = await ask({messages: [{role: 'user', content: [
    {type: 'text', text: 'LIVE_STEP_CHECK_READ'}, reminder]}], tools: body.tools});
  body.messages[0].content[1].tool_use_id = read[0].id;
  const continued = await ask(body);
  body.messages.push({role: 'user', content: [{type: 'text', text: 'LIVE_DROP_CHECK_DROP'}, reminder]});
  const reduced = await ask(body);
  const after = await ask(body);
  console.log(JSON.stringify({found, rejected, read: read[0].name, continued: continued[0].type,
    reduced: reduced[0], after: after[0].type}));
} finally { await provider.close(); }
'''.replace('PROVIDER', json.dumps((check.HERE / 'fake_provider.mjs').as_uri()))
        result = subprocess.run(['node', '--input-type=module', '-e', program],
                                capture_output=True, text=True, timeout=15, check=True)
        found = json.loads(result.stdout)
        self.assertEqual(found['found'], {'name': 'mcp__different__magic-context_ctx_reduce', 'input': {'drop': '19'}})
        self.assertEqual(found['rejected'], 3)
        self.assertEqual(found['read'], 'Read')
        self.assertEqual(found['continued'], 'thinking')
        self.assertEqual(found['reduced']['name'], found['found']['name'])
        self.assertEqual(found['reduced']['input'], {'drop': '19'})
        self.assertEqual(found['after'], 'thinking')

    def test_fake_drop_scenario_reads_before_reducing_with_recorded_system_tail(self):
        program = '''
import assert from 'node:assert/strict';
import {readFileSync, writeFileSync, mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {startFakeProvider} from PROVIDER;
const shapes = JSON.parse(readFileSync(SHAPES));
const root = mkdtempSync(join(tmpdir(), 'cc-drop-shape-'));
const filePath = join(root, 'tiny.txt');
const marker = 'synthetic-marker-for-read';
writeFileSync(filePath, marker);
let checked = 0;
try {
  for (const roles of [shapes.marker_turn_forwarded_roles, shapes.live_hook_request_tail_roles]) {
    const readName = 'Read';
    const dropName = 'mcp__subc__magic-context_ctx_reduce';
    const tools = [{name: readName, input_schema: {type: 'object', properties: {file_path: {type: 'string'}}, required: ['file_path']}},
      {name: dropName, input_schema: {type: 'object', properties: {drop: {type: 'string'}}, required: ['drop']}}];
    const messages = roles.map(role => ({role, content: [{type: 'text', text: 'synthetic context'}]}));
    const prompt = [...messages].reverse().find(m => m.role === 'user');
    prompt.content = [{type: 'text', text: '§1§ LIVE_STEP_CHECK_READ: read tiny.txt'}];
    const provider = await startFakeProvider({liveStep: {filePath, marker}});
    const ask = async () => {
      const r = await fetch(provider.url + '/v1/messages', {method: 'POST', body: JSON.stringify({tools, messages, stream: true})});
      const raw = await r.text();
      assert.equal(r.status, 200);
      const events = raw.split('\\n').filter(l => l.startsWith('data: ')).map(l => JSON.parse(l.slice(6)));
      const content = [];
      for (const e of events) {
        if (e.type === 'content_block_start') content[e.index] = {...e.content_block};
        if (e.type === 'content_block_delta' && e.delta.type === 'input_json_delta') {
          content[e.index].input = JSON.parse(e.delta.partial_json);
        }
      }
      return {content, stop: events.find(e => e.type === 'message_delta').delta.stop_reason};
    };
    try {
      const first = await ask();
      assert.equal(first.stop, 'tool_use');
      assert.equal(first.content[0].name, tools[0].name);
      assert.equal(first.content[0].input.file_path, filePath);
      const premature = await fetch(provider.url + '/v1/messages', {method: 'POST', body: JSON.stringify({tools, messages})});
      assert.equal(premature.status, 422);
      assert.equal((await premature.json()).error.type, 'missing_marker_read_result');
      const readResult = readFileSync(first.content[0].input.file_path, 'utf8');
      assert.equal(readResult, marker);
      messages.splice(-1, 0, {role: 'assistant', content: first.content},
        {role: 'user', content: [{type: 'tool_result', tool_use_id: first.content[0].id,
          content: [{type: 'text', text: '§19§ ' + readResult}]}]});
      const continuation = await ask();
      assert.equal(continuation.stop, 'end_turn');
      assert.ok(continuation.content.some(b => b.type === 'text'));
      assert.ok(!continuation.content.some(b => b.type === 'tool_use'));
      messages.splice(-1, 0, {role: 'assistant', content: continuation.content},
        {role: 'user', content: [{type: 'text', text: '§20§ LIVE_DROP_CHECK_DROP: drop the tagged Read result'}]});
      const dropped = await ask();
      assert.equal(dropped.stop, 'tool_use');
      assert.equal(dropped.content[0].name, tools[1].name);
      assert.deepEqual(dropped.content[0].input, {drop: '19'});
      checked++;
    } finally { await provider.close(); }
  }
} finally { rmSync(root, {recursive: true, force: true}); }
console.log(JSON.stringify({checked}));
'''.replace('PROVIDER', json.dumps((check.HERE / 'fake_provider.mjs').as_uri())).replace(
            'SHAPES', json.dumps(str(check.HERE / 'drop_request_shapes.json')))
        result = subprocess.run(['node', '--input-type=module', '-e', program],
                                capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), {'checked': 2})


class FailureEvidence(unittest.TestCase):
    def test_collection_copies_requested_logs_redacted_and_owner_only(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            private = root / 'private'
            private.mkdir()
            session, tool_use = 'private-session-identifier', 'toolu_private_identifier'
            marker, token = 'private-marker-0123456789', 'private-runtime-token'
            connection = private / 'runtime/subc-connection.json'
            connection.parent.mkdir()
            connection.write_text(json.dumps({'token': token}))
            warning = '\x1b[33mWARN reduce\x1b[0m: enqueue failed (session=%s, tool_use_id=%s): binding refused %s %s\n' % (session, tool_use, session, tool_use)
            files = {
                'logs/thalamus.2026-10-16.log': warning + 'Authorization: Bearer unknown-header-credential\n',
                'daemon.log': 'opaque environment credential: known-environment-secret\n',
                'data/cortexkit/run/logs/subc.2026-10-16.log': 'opaque daemon credential: ' + token + '\n',
                'data/cortexkit/run/logs/thalamus.stderr.log': 'password="unknown password with spaces" trailing-value\n',
                'data/cortexkit/run/logs/magic-context.stderr.log': 'nested/{"api_key":"unknown-json-credential"}\n',
                'data/cortexkit/magic-context/logs/detail.jsonl': 'marker ' + marker + '\n',
            }
            for name, text in files.items():
                path = private / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text)
            (private / 'gateway-captures').mkdir()
            (private / 'gateway-captures/req-body').write_text('CONVERSATION_MUST_NOT_BE_COPIED')
            (private / 'turn-1.log').write_text('CLAUDE_TRANSCRIPT_MUST_NOT_BE_COPIED')
            report, refusal = evidence.retain_failure_logs(private, root / 'report.json', marker,
                {'ANTHROPIC_API_KEY': 'known-environment-secret'})
            folder = root / report['folder']
            self.assertEqual(folder.stat().st_mode & 0o777, 0o700)
            self.assertEqual(len(list(folder.iterdir())), len(files))
            retained = ''
            for path in folder.iterdir():
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                retained += path.read_text()
            for secret in (marker, token, 'known-environment-secret', 'unknown-header-credential',
                           'unknown password with spaces', 'unknown-json-credential',
                           'CONVERSATION_MUST_NOT_BE_COPIED', 'CLAUDE_TRANSCRIPT_MUST_NOT_BE_COPIED'):
                self.assertNotIn(secret, retained)
                self.assertNotIn(secret, json.dumps(report))
            self.assertTrue(report['complete'])
            self.assertEqual(report['sources']['module_stderr']['bytes'], sum(len(text.encode())
                for name, text in files.items() if name.endswith('.stderr.log')))
            self.assertEqual(sum(group['bytes'] for group in report['sources'].values()),
                             sum(len(text.encode()) for text in files.values()))
            self.assertTrue(all(group['exists'] for group in report['sources'].values()))
            self.assertEqual(refusal['session_sha256'], check.sha(session.encode()))
            self.assertEqual(refusal['error'], 'binding refused [redacted session] [redacted tool use]')
            self.assertNotIn(session, json.dumps(refusal))
            self.assertNotIn(tool_use, json.dumps(refusal))
            self.assertTrue(private.exists())

    def test_missing_sources_have_existence_and_size_without_invented_warning(self):
        with tempfile.TemporaryDirectory() as directory:
            private = Path(directory) / 'private'
            private.mkdir()
            report, warning = evidence.retain_failure_logs(private, Path(directory) / 'report.json', environ={})
            self.assertIsNone(warning)
            self.assertEqual(len(report['sources']), 5)
            self.assertTrue(all(s['exists'] is False and s['bytes'] == 0 and s['files'] == []
                                for s in report['sources'].values()))

    def test_warning_reports_only_reduce_error_with_credentials_removed(self):
        with tempfile.TemporaryDirectory() as directory:
            redact = evidence.log_redactor(Path(directory), environ={})
            warning = evidence.reduce_warning(
                'WARN other: enqueue failed (session=wrong, tool_use_id=wrong): not reduce\n'
                'WARN reduce: enqueue failed (session=correct-session, tool_use_id=toolu_1): refused; token="sensitive token"\n', redact)
            self.assertEqual(warning['session_sha256'], check.sha(b'correct-session'))
            self.assertEqual(warning['error'], 'refused; token=[redacted]')
            self.assertNotIn('sensitive', json.dumps(warning))

    def test_log_redactor_covers_escaped_keys_bearers_and_unlabelled_token_formats(self):
        with tempfile.TemporaryDirectory() as directory:
            redact = evidence.log_redactor(Path(directory), environ={})
            text = '\n'.join([
                r'{\"access_token\":\"escaped-secret\"}',
                'Bearer unlabelled-header-secret', 'sk-ant-unlabelled-secret-value',
                'github_pat_unlabelledsecret', 'eyJhbGciOiJIUzI1NiJ9.cGF5bG9hZA.c2lnbmF0dXJl',
                'ANTHROPIC_API_KEY=prefixed-unknown-api-credential',
                'AWS_SECRET_ACCESS_KEY=unknown-access-key', '{"accessToken":"camel-case-secret"}',
                'safe diagnostic: unknown session',
            ])
            result = redact(text)
            for secret in ('escaped-secret', 'unlabelled-header-secret', 'sk-ant-unlabelled-secret-value',
                           'github_pat_unlabelledsecret', 'eyJhbGciOiJIUzI1NiJ9',
                           'prefixed-unknown-api-credential', 'unknown-access-key', 'camel-case-secret'):
                self.assertNotIn(secret, result)
            self.assertIn('safe diagnostic: unknown session', result)

    def test_symlinks_are_not_followed_or_copied(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            private = root / 'private'
            (private / 'logs').mkdir(parents=True)
            outside = root / 'outside'
            outside.write_text('OUTSIDE_SECRET')
            (private / 'logs/thalamus.log').symlink_to(outside)
            report, warning = evidence.retain_failure_logs(private, root / 'report.json', environ={})
            row = report['sources']['gateway_logs']['files'][0]
            self.assertEqual(row['error'], 'non_regular_or_symlink_source')
            self.assertFalse(report['complete'])
            self.assertEqual(list((root / report['folder']).iterdir()), [])
            self.assertIsNone(warning)

    def test_bounded_log_tail_records_truncation_and_omits_partial_first_line(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            private = root / 'private'
            (private / 'logs').mkdir(parents=True)
            raw = b'partial-secret-prefix-without-label\nsafe final diagnostic\n'
            (private / 'logs/thalamus.log').write_bytes(raw)
            with patch.object(evidence, 'MAX_LOG_BYTES', 32):
                report, _ = evidence.retain_failure_logs(private, root / 'report.json', environ={})
            row = report['sources']['gateway_logs']['files'][0]
            self.assertEqual(row['bytes'], len(raw))
            self.assertTrue(row['truncated'])
            self.assertFalse(report['complete'])
            retained = (root / report['folder'] / row['file']).read_text()
            self.assertEqual(retained, 'safe final diagnostic\n')

    def test_evidence_destination_must_survive_private_root_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            private = Path(directory)
            with self.assertRaisesRegex(RuntimeError, 'failure_evidence_destination_inside_private_root'):
                evidence.retain_failure_logs(private, private / 'report.json', environ={})

    def test_unreadable_log_keeps_source_size_and_fixed_error(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            private = root / 'private'
            (private / 'logs').mkdir(parents=True)
            raw = b'private unreadable log\n'
            (private / 'logs/thalamus.log').write_bytes(raw)
            with patch('failure_evidence.Path.open', side_effect=PermissionError('PRIVATE_ERROR_SECRET')):
                report, warning = evidence.retain_failure_logs(private, root / 'report.json', environ={})
            row = report['sources']['gateway_logs']['files'][0]
            self.assertTrue(row['exists'])
            self.assertEqual(row['bytes'], len(raw))
            self.assertEqual(row['error'], 'PermissionError')
            self.assertFalse(report['complete'])
            self.assertNotIn('PRIVATE_ERROR_SECRET', json.dumps(report))
            self.assertIsNone(warning)


if __name__ == '__main__':
    unittest.main()
