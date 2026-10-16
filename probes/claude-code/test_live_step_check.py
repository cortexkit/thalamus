import argparse
import gzip
import http.client
import http.server
import json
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
            args = argparse.Namespace(daemon=source, mc=source, gateway=source,
                mc_store=db, bundle=bundle, repo=check.REPO, control=source,
                context_limit_tokens=22000, hook_tee=True)
            for upstream in (None, '127.0.0.1:9999'):
                private = root / ('live' if upstream is None else 'fake')
                (private / 'runtime').mkdir(parents=True)
                (private / 'runtime/subc-connection.json').write_text('{}')
                with patch('replay.subprocess.Popen'), patch('replay.subprocess.check_output',
                        side_effect=[b'{}', b'{"claude_code":{}}']):
                    check.start_private_daemon(private, args, upstream, [])
                config = json.loads((private / 'config/cortexkit/subc.jsonc').read_text())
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
            with patch('live_step_check.os.killpg') as kill:
                self.assertEqual(check.wait_for_claude(child, root), 0)
                kill.assert_not_called()
            (root / '000-resp-meta.json').write_text('{"status":400}')
            child.wait.side_effect = [subprocess.TimeoutExpired('claude', 0.2), -15]
            with patch('live_step_check.os.killpg') as kill:
                self.assertEqual(check.wait_for_claude(child, root), -15)
                kill.assert_called_once_with(1234, check.signal.SIGTERM)


if __name__ == '__main__':
    unittest.main()
