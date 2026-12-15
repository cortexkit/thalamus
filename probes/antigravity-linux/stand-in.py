#!/usr/bin/env python3
"""Loopback-only Cloud Code stand-in for pinned Antigravity host tests."""

import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import threading
import time


class StandIn(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    out = Path(sys.argv[1])
    lock = threading.Lock()

    def log_message(self, *_):
        pass

    def do_POST(self):
        if self.path == '/v1internal:fetchAvailableModels':
            self.rfile.read(int(self.headers['Content-Length']))
            self.send_models()
            return
        if self.path != '/v1internal:streamGenerateContent?alt=sse':
            self.send_error(404)
            return
        data = self.rfile.read(int(self.headers['Content-Length']))
        if self.headers.get('Content-Encoding') == 'gzip':
            data = gzip.decompress(data)
        envelope = json.loads(data)
        request = envelope['request']
        system = request.get('systemInstruction', {}).get('parts', [{}])[0].get('text', '')
        with self.lock, (self.out / 'requests.jsonl').open('a') as log:
            log.write(json.dumps(envelope) + '\n')
        content = request['contents']
        prompt = ''
        answers = set()
        for entry in content:
            for part in entry.get('parts', []):
                text = part.get('text', '')
                if '<USER_REQUEST>' in text:
                    prompt = text
                    answers.clear()
                if 'functionResponse' in part:
                    answers.add(part['functionResponse']['name'])
        is_title = system.startswith('You are a conversation title generator.')
        if not is_title and 'ANTIGRAVITY_TOS_VIOLATION' in prompt:
            body = json.dumps({'error': {
                'code': 403,
                'status': 'PERMISSION_DENIED',
                'details': [{'@type': 'type.googleapis.com/google.rpc.ErrorInfo',
                             'reason': 'TOS_VIOLATION'}],
            }}).encode()
            self.send_response(403)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.send_header('Connection', 'close')
        self.end_headers()
        self.close_connection = True
        echo = 'mcp_thalamus_echo'
        submit = 'mcp_thalamus_submit_result'
        try:
            if is_title:
                self.send_part({'text': 'Synthetic title'}, True)
            elif 'ANTIGRAVITY_SUBMIT' in prompt and submit not in answers:
                n = 'wrong' if 'ANTIGRAVITY_SUBMIT_INVALID' in prompt else 42
                self.send_part({'functionCall': {'name': submit, 'args': {'n': n, 'toolSummary': 'Submit the answer'}}, 'thoughtSignature': 'YWd5U2lnU3VibWl0'}, True)
            elif 'ANTIGRAVITY_FINAL_TEXT' in prompt:
                self.send_part({'text': '{"n":43}'}, True)
            elif 'ANTIGRAVITY_TOOL_CASE' in prompt and 'manage_task' not in answers:
                self.send_part({'functionCall': {'name': 'manage_task', 'args': {'Action': 'list'}}, 'thoughtSignature': 'YWd5U2lnU2luZ2xl'}, True)
            elif 'ANTIGRAVITY_TOOL_CASE' in prompt and echo not in answers:
                self.send_part({'functionCall': {'name': echo, 'args': {'text': 'echo-me', 'toolSummary': 'Echo text'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'ANTIGRAVITY_TOOL_CASE' in prompt:
                self.send_part({'text': 'Stand-in final response.', 'thoughtSignature': 'YWd5U2lnRmluYWw='}, True)
            elif 'ANTIGRAVITY_READER_SAMPLE' in prompt and echo not in answers:
                self.send_part({'text': 'I will echo the sample text.'}, False)
                self.send_part({'functionCall': {'name': echo, 'args': {'text': 'sample text', 'toolSummary': 'Echo text'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'ANTIGRAVITY_READER_SAMPLE' in prompt:
                self.send_part({'text': 'The echo is complete.', 'thoughtSignature': 'YWd5U2lnRmluYWw='}, True)
            elif 'ANTIGRAVITY_HOLD' in prompt:
                self.send_part({'text': 'Held partial response.'}, False)
                (self.out / 'held').touch()
                deadline = time.monotonic() + 45
                while not (self.out / 'release').exists() and time.monotonic() < deadline:
                    time.sleep(.025)
                self.send_part({'text': 'Released final response.'}, True)
            else:
                self.send_part({'text': 'Stand-in final response.'}, True)
        except (BrokenPipeError, ConnectionResetError):
            pass  # The host cancels or shuts down with the stream still held.

    def send_models(self):
        """Every route a test session runs on, each with a placeholder model enum, as
        Cloud Code's model list names them."""
        routes = ['gemini-4-neon-low', 'gemini-4-neon-high', 'gemini-2.5-pro']
        body = json.dumps({'models': {route: {'model': 'MODEL_PLACEHOLDER_STAND_IN'} for route in routes}}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_part(self, part, finished):
        candidate = {'content': {'role': 'model', 'parts': [part]}, 'index': 0}
        response = {'candidates': [candidate]}
        if finished:
            candidate['finishReason'] = 'STOP'
            response['usageMetadata'] = {'promptTokenCount': 23, 'candidatesTokenCount': 5,
                                         'totalTokenCount': 28, 'cachedContentTokenCount': 3}
        self.wfile.write(('data: ' + json.dumps({'response': response}) + '\n\n').encode())
        self.wfile.flush()


server = ThreadingHTTPServer(('127.0.0.1', 0), StandIn)
print(server.server_address[1], flush=True)
server.serve_forever()
