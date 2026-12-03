"""Serve the host-visible Anthropic reply in each billing replay turn."""

import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

with open(sys.argv[1]) as file:
    turns = json.load(file)


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        newest_user = next(message for message in reversed(request['messages']) if message['role'] == 'user')
        content = json.dumps(newest_user['content'])
        turn = next(turn for n, turn in enumerate(turns, 1) if f'Replay payer step {n}.' in content)
        report = turn['reports'][turn['reply']]
        refusal = turn['refusal']
        usage = report['usage']
        events = [
            {'type': 'message_start', 'message': {
                'id': report['provider_response_id'], 'type': 'message', 'role': 'assistant',
                'model': report['model'], 'content': [], 'stop_reason': None,
                'stop_sequence': None, 'usage': {
                    'input_tokens': usage['input'], 'output_tokens': 0,
                    'cache_read_input_tokens': usage['cache_read'],
                    'cache_creation_input_tokens': usage['cache_write'],
                },
            }},
            {'type': 'content_block_start', 'index': 0, 'content_block': {'type': 'text', 'text': ''}},
            {'type': 'content_block_delta', 'index': 0, 'delta': {'type': 'text_delta',
                'text': 'I cannot answer the request.' if refusal else 'Replayed answer.'}},
            {'type': 'content_block_stop', 'index': 0},
            {'type': 'message_delta', 'delta': {'stop_reason': 'refusal' if refusal else 'end_turn', 'stop_sequence': None},
             'usage': {'output_tokens': usage['output']}},
            {'type': 'message_stop'},
        ]
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.end_headers()
        for event in events:
            self.wfile.write(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode())


with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
    print(server.server_port, flush=True)
    server.serve_forever()
