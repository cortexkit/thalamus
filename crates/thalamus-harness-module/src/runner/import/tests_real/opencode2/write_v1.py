"""Write disposable chats using OpenCode 1 and a loopback-only model.

Without a sixth argument this writes one chat with every kind of message. A sixth argument is a
JSON list of `{"session": an id or null, "prompts": [...]}`: each chat is made, or gone on with,
and to a prompt `SAY_x` the model answers `Said x`.
"""

import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
from typing import Any, cast
from urllib.error import URLError
from urllib.request import Request, urlopen


class ModelServer(ThreadingHTTPServer):
    folder: Path


class Model(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        messages = body['messages']
        latest = next((i for i in reversed(range(len(messages)))
                       if messages[i]['role'] == 'user'), 0)
        content = json.dumps(messages[latest].get('content'))
        phase = next((phase for phase in ('PRE', 'POST') if f'PAIR_{phase}' in content), None)
        tools = {tool['function']['name'] for tool in body.get('tools', [])}
        can_read = 'read' in tools and not any(
            message['role'] == 'tool' for message in messages[latest + 1:])
        said = re.search(r'SAY_([A-Z]+)', content)
        reply = f'Said {said[1]}' if said else 'Fixture reply.'
        if not tools:
            reply = 'Fixture checkpoint.'
        deltas: list[dict[str, Any]] = [{'role': 'assistant'}, {'reasoning_content': 'Fixture reasoning.'}]
        if phase and can_read:
            for index, name in enumerate(('existing.txt', 'missing.txt')):
                path = str(cast(ModelServer, self.server).folder / name)
                deltas.append({'tool_calls': [{'index': index, 'id': f'call_{phase.lower()}_{index}',
                    'type': 'function', 'function': {'name': 'read',
                                                    'arguments': json.dumps({'filePath': path})}}]})
        else:
            deltas.append({'content': reply})
        finish = 'tool_calls' if phase and can_read else 'stop'
        usage = {'prompt_tokens': 10, 'completion_tokens': 5, 'total_tokens': 15}
        common = {'id': 'chatcmpl-fixture', 'created': 1, 'model': 'probe'}
        self.send_response(200)
        if body.get('stream'):
            self.send_header('Content-Type', 'text/event-stream')
            self.end_headers()
            chunks: list[dict[str, Any]] = [
                {'choices': [{'index': 0, 'delta': delta, 'finish_reason': None}]} for delta in deltas]
            chunks.append({'choices': [{'index': 0, 'delta': {}, 'finish_reason': finish}],
                           'usage': usage})
            for chunk in chunks:
                chunk.update(common, object='chat.completion.chunk')
                self.wfile.write(f'data: {json.dumps(chunk)}\n\n'.encode())
            self.wfile.write(b'data: [DONE]\n\n')
        else:
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({**common, 'object': 'chat.completion', 'usage': usage,
                'choices': [{'index': 0, 'message': {'role': 'assistant', 'content': reply},
                             'finish_reason': 'stop'}]}).encode())


def write_chat(binary, data, folder, png, chats=None):
    base64.b64decode(png, validate=True)
    (folder / 'existing.txt').write_text('Synthetic read result.\n')
    with ModelServer(('127.0.0.1', 0), Model) as model:
        model.folder = folder
        threading.Thread(target=model.serve_forever, daemon=True).start()
        try:
            return run_writer(binary, data, folder, png, model.server_port, chats)
        finally:
            model.shutdown()


def write_turns(request, model, chat):
    session = chat['session'] or request('/session', {'title': 'Fixture'})['id']
    for text in chat['prompts']:
        result = request(f'/session/{session}/message',
                         {'model': model, 'parts': [{'type': 'text', 'text': text}]})
        assert result['info']['role'] == 'assistant' and not result['info'].get('error'), result
    return session


def run_writer(binary, data, folder, png, model_port, chats):
    with socket.socket() as available:
        available.bind(('127.0.0.1', 0))
        port = available.getsockname()[1]
    for subdir in ('home', 'tmp'):
        (data / subdir).mkdir(exist_ok=True)
    config = data / 'writer.json'
    config.write_text(json.dumps({
        'model': 'probe/probe', 'small_model': 'probe/probe', 'enabled_providers': ['probe'],
        'autoupdate': False, 'permission': {'read': 'allow', 'external_directory': 'deny'},
        'compaction': {'auto': False},
        'provider': {'probe': {'npm': '@ai-sdk/openai-compatible', 'name': 'Loopback', 'options': {
            'baseURL': f'http://127.0.0.1:{model_port}/v1', 'apiKey': 'test'}, 'models': {'probe': {
                'name': 'Probe', 'reasoning': True, 'attachment': True,
                'modalities': {'input': ['text', 'image'], 'output': ['text']},
                'limit': {'context': 32768, 'output': 1024}}}}},
    }))
    env = {'PATH': os.environ['PATH'], 'HOME': str(data / 'home'), 'XDG_DATA_HOME': str(data),
           'XDG_CONFIG_HOME': str(data / 'config'), 'XDG_STATE_HOME': str(data / 'state'),
           'XDG_CACHE_HOME': str(data / 'cache'), 'TMPDIR': str(data / 'tmp'),
           'OPENCODE_CONFIG': str(config), 'OPENCODE_DISABLE_MODELS_FETCH': 'true',
           'OPENCODE_DISABLE_AUTOUPDATE': 'true', 'OPENCODE_DISABLE_DEFAULT_PLUGINS': 'true',
           'OPENCODE_DISABLE_PROJECT_CONFIG': 'true', 'OPENCODE_DISABLE_EXTERNAL_SKILLS': 'true'}

    def request(path, body=None, timeout=20):
        req = Request(f'http://127.0.0.1:{port}{path}',
                      None if body is None else json.dumps(body).encode(),
                      {'Content-Type': 'application/json'})
        with urlopen(req, timeout=timeout) as response:
            return json.load(response)

    log_path = data / 'writer.log'
    with log_path.open('w') as log:
        writer = subprocess.Popen([binary, 'serve', '--hostname', '127.0.0.1', '--port', str(port),
                                   '--print-logs'],
                                  cwd=folder, env=env, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 15
            while True:
                try:
                    request('/session', timeout=1)
                    break
                except (URLError, TimeoutError):
                    if writer.poll() is not None or time.monotonic() >= deadline:
                        raise
                    time.sleep(0.05)
            model = {'providerID': 'probe', 'modelID': 'probe'}
            if chats is not None:
                return '\n'.join(write_turns(request, model, chat) for chat in chats)
            session = request('/session', {'title': 'Converted fixture'})
            path = f'/session/{session["id"]}'

            def prompt(text, image=False):
                parts = [{'type': 'text', 'text': text}]
                if image:
                    parts.append({'type': 'file', 'mime': 'image/png', 'filename': 'pixel.png',
                                  'url': 'data:image/png;base64,' + png})
                result = request(path + '/message', {'model': model, 'parts': parts})
                assert result['info']['role'] == 'assistant' and not result['info'].get('error'), result

            prompt('PLAIN_PRE')
            prompt('PAIR_PRE')
            prompt('IMAGE_PRE', image=True)
            assert request(path + '/summarize', {**model, 'auto': False}) is True
            prompt('PAIR_POST')
            prompt('IMAGE_POST', image=True)
            history = request(path + '/message')
            assert any(row['info'].get('summary') for row in history), history
            return session['id']
        except Exception:
            print(log_path.read_text(), file=sys.stderr)
            raise
        finally:
            writer.terminate()
            writer.wait(timeout=10)


if __name__ == '__main__':
    _, binary, data, folder, png, *chats = sys.argv
    print(write_chat(binary, Path(data), Path(folder), png, *map(json.loads, chats)))
