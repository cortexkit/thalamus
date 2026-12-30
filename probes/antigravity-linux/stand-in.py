#!/usr/bin/env python3
"""Loopback-only Cloud Code stand-in for pinned Antigravity host tests."""

import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import sys
import threading
import time
import uuid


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
        content = request['contents']
        prompt = ''
        answers = set()
        # Tool results since the newest prompt.
        results = 0
        for entry in content:
            for part in entry.get('parts', []):
                text = part.get('text', '')
                # A history the gateway put back holds each prompt without the agent's
                # wrapper, and a compaction view puts its number in front.
                if '<USER_REQUEST>' in text or re.match(r'(§\d+§ )?ANTIGRAVITY_SILENT', text):
                    prompt = text
                    answers.clear()
                    results = 0
                if 'functionResponse' in part:
                    results += 1
                    answers.add(part['functionResponse']['name'])
        is_title = system.startswith('You are a conversation title generator.')
        # A fork's question comes without the agent's wrapper, after everything else.
        last = content[-1].get('parts', [{}])[-1].get('text', '')
        is_side = last.startswith('SIDE_QUESTION')
        echo = 'mcp_thalamus_echo'
        refusal = None
        if not is_title and 'ANTIGRAVITY_TOS_VIOLATION' in prompt:
            refusal = (403, 'PERMISSION_DENIED', {'reason': 'TOS_VIOLATION'})
        elif not is_title and ('ANTIGRAVITY_QUOTA_EXHAUSTED' in prompt or
                               ('ANTIGRAVITY_TOOL_THEN_QUOTA' in prompt and echo in answers and
                                not ('ANTIGRAVITY_TOOL_THEN_QUOTA_ONCE' in prompt and
                                     (self.out / 'refused').exists()))):
            refusal = (429, 'RESOURCE_EXHAUSTED', {
                'reason': 'QUOTA_EXHAUSTED',
                'metadata': {'quotaResetTimeStamp': '2030-01-01T00:00:00Z'},
            })
        elif (not is_title and 'ANTIGRAVITY_OTHER_MODEL_LIMIT' in prompt
              and envelope['model'].startswith('gemini-4-hydrogen')):
            refusal = (429, 'RESOURCE_EXHAUSTED', {
                'reason': 'QUOTA_EXHAUSTED',
                'metadata': {'quotaResetTimeStamp': '2030-01-01T00:00:00Z'},
            })
        elif not is_title and 'ANTIGRAVITY_RATE_LIMITED' in prompt:
            # The first three requests hit a limit that says nothing about its length.
            with self.lock:
                limited = self.out / 'limited'
                seen = int(limited.read_text()) if limited.exists() else 0
                limited.write_text(str(seen + 1))
            if seen < 3:
                refusal = (429, 'RESOURCE_EXHAUSTED', {'reason': 'RATE_LIMIT_EXCEEDED'})
        elif (not is_title and 'ANTIGRAVITY_UNAVAILABLE_ONCE' in prompt and echo in answers
              and not (self.out / 'refused').exists()):
            # The agent asks again a few seconds later, with the same request.
            refusal = (503, 'UNAVAILABLE', {'reason': 'TEMPORARILY_UNAVAILABLE'})
        reminder_wait = not is_title and 'ANTIGRAVITY_REMINDER_WAIT' in last
        if reminder_wait:
            refusal = (503, 'UNAVAILABLE', {'reason': 'TEMPORARILY_UNAVAILABLE'})
        # `ANTIGRAVITY_REFUSES:<status>[:<times>]` refuses the prompt's requests, so many times
        # or always. Status 0 closes the connection without an answer.
        refuses = re.search(r'ANTIGRAVITY_REFUSES:(\d+)(?::(\d+))?', prompt)
        dropped = False
        if refuses and not is_title:
            with self.lock:
                count = self.out / 'refusals'
                seen = int(count.read_text()) if count.exists() else 0
                count.write_text(str(seen + 1))
            if refuses[2] is None or seen < int(refuses[2]):
                code = int(refuses[1])
                dropped = code == 0
                refusal = (code, 'STAND_IN', {'reason': 'STAND_IN'})
        # `ANTIGRAVITY_SLOW:<seconds>` keeps Google silent that long before its first byte.
        slow = re.search(r'ANTIGRAVITY_SLOW:(\d+)', prompt)
        # Each request in short, for chats whose requests are many megabytes.
        summary = {'title': is_title, 'bytes': len(data), 'items': len(content),
                   'first': content[0].get('parts', [{}])[0].get('text', '')[:4000], 'last': last[:200]}
        # `ANTIGRAVITY_LONG_ANSWER <turn> <n> MiB` answers with about that much text.
        long_answer = re.search(r'ANTIGRAVITY_LONG_ANSWER (\d+) (\d+) MiB', prompt)
        with self.lock:
            with (self.out / 'summaries.jsonl').open('a') as log:
                log.write(json.dumps(summary) + '\n')
            requests = self.out / 'requests.jsonl'
            # The gateway emits compact JSON. Keep the exact tool-declaration bytes.
            with requests.open('ab') as log:
                log.write((b'{}' if long_answer else data) + b'\n')
            marker = self.out / 'refused'
            if refusal and not marker.exists():
                # Publish the log boundary together with the refusal marker.
                count = len(requests.read_bytes().splitlines())
                temp = self.out / 'refused.tmp'
                temp.write_text(str(count))
                temp.rename(marker)
        if dropped:
            self.close_connection = True
            return
        if slow and not is_title:
            time.sleep(int(slow[1]))
        if refusal:
            code, status, info = refusal
            body = json.dumps({'error': {
                'code': code,
                'status': status,
                'message': 'The stand-in says no.',
                'details': [{'@type': 'type.googleapis.com/google.rpc.ErrorInfo',
                             **info}],
            }}).encode()
            self.send_response(code)
            if reminder_wait:
                self.send_header('Retry-After', '3')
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
        # A nearly full context makes the agent write a checkpoint on a later long prompt.
        self.response_id = f'stand-in-{uuid.uuid4().hex}'
        self.prompt_tokens = (300_000 if 'ANTIGRAVITY_REPORTS_300K' in prompt else
                              200_000 if 'ANTIGRAVITY_REPORTS_200K' in prompt else 23)
        if reports := re.search(r'ANTIGRAVITY_REPORTS:(\d+)', prompt):
            self.prompt_tokens = int(reports[1])
        submit = 'mcp_thalamus_submit_result'
        # `ANTIGRAVITY_ENDS:<Google's reason>:<what the reply holds>` ends the turn's first
        # reply that way, and with `:always` every one: `thought`, `text`, `call` in any mix.
        ends = re.search(r'ANTIGRAVITY_ENDS:([A-Z_]+):([a-z,]*)(:always)?', prompt)
        # `ANTIGRAVITY_CALLS:<tool>` calls that tool once, whether or not it is offered.
        calls = re.search(r'ANTIGRAVITY_CALLS:(\w+)', prompt)
        # `ANTIGRAVITY_SAYS:<words>` answers with the rest of the prompt's line.
        says = re.search(r'ANTIGRAVITY_SAYS:(.*)', prompt)
        try:
            # Keep a request without any answer until the test releases it: the run's first
            # one, or the one that follows its tool call.
            if not is_title and ('ANTIGRAVITY_SILENT_FIRST' in prompt if echo not in answers
                                 else 'ANTIGRAVITY_SILENT_AFTER_TOOL' in prompt):
                self.hold()
            if is_title:
                self.send_part({'text': 'Synthetic title'}, True)
            elif last.startswith('You have been working on the task described above'):
                self.send_part({'text': 'STAND_IN_SUMMARY of what came before.'}, True)
            elif long_answer:
                # In pieces, as Google sends it: the gateway takes no line over 4 MiB.
                pieces = int(long_answer[2])
                for piece in range(pieces):
                    start = f'{long_answer[1]} ' if piece == 0 else ''
                    self.send_part({'text': start + 'many words ' * 95_000}, piece == pieces - 1)
            elif is_side:
                self.send_part({'text': 'A side '}, False)
                self.send_part({'text': 'answer.', 'thoughtSignature': 'YWd5U2lnU2lkZQ=='}, True)
            elif ends and echo not in answers and (ends[3] or self.first_time(f'ends-{uuid.uuid5(uuid.NAMESPACE_OID, prompt)}')):
                self.end_reply(ends[1], ends[2].split(','))
            elif calls and self.first_time(f'calls-{uuid.uuid5(uuid.NAMESPACE_OID, prompt)}'):
                args = {'manage_task': {'Action': 'list'}, 'list_resources': {'ServerName': 'thalamus'},
                        'read_resource': {'ServerName': 'thalamus', 'Uri': 'file:///notes'}}
                self.send_part({'functionCall': {'name': calls[1], 'args': args.get(calls[1], {'text': 'unoffered', 'toolSummary': 'Echo text'})},
                                'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif says:
                self.send_part({'text': says[1]}, True)
            elif (self.out / 'photo-alone').exists() and self.first_time('photo-alone-called'):
                # The newest prompt is a picture, so it has no words that could ask for a call.
                self.send_part({'functionCall': {'name': echo, 'args': {'text': 'a photo', 'toolSummary': 'Echo text'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'ANTIGRAVITY_PIECES_PLAIN' in prompt:
                self.send_part({'text': 'One '}, False)
                self.send_part({'text': 'two.'}, True)
            elif 'ANTIGRAVITY_PIECES_SIGNED' in prompt:
                self.send_part({'text': 'Two words will do.', 'thought': True}, False)
                self.send_part({'text': 'Three '}, False)
                self.send_part({'text': 'four.'}, False)
                self.send_part({'text': '', 'thoughtSignature': 'YWd5U2lnUGllY2U='}, True)
            elif 'ANTIGRAVITY_PIECES_UNSIGNED' in prompt:
                self.send_part({'text': 'Nobody signs this.', 'thought': True}, False)
                self.send_part({'text': 'Five '}, False)
                self.send_part({'text': 'six.'}, True)
            elif 'ANTIGRAVITY_PIECES_BOTH' in prompt and echo not in answers:
                self.send_part({'text': 'Words and a call.', 'thought': True}, False)
                self.send_part({'text': 'Both '}, False)
                self.send_part({'text': 'signed.', 'thoughtSignature': 'YWd5U2lnV29yZHM='}, False)
                self.send_part({'functionCall': {'name': echo, 'args': {'text': 'pieces', 'toolSummary': 'Echo text'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'ANTIGRAVITY_PIECES_CALL' in prompt and echo not in answers:
                self.send_part({'text': 'A call will tell.', 'thought': True}, False)
                self.send_part({'text': 'Before '}, False)
                self.send_part({'text': 'the call. '}, False)
                self.send_part({'functionCall': {'name': echo, 'args': {'text': 'pieces', 'toolSummary': 'Echo text'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, False)
                self.send_part({'text': 'After '}, False)
                self.send_part({'text': 'the call.'}, True)
            elif 'ANTIGRAVITY-AFTER-MOVE' in prompt and 'NEWEST-SYNTHETIC-ANSWER' in str(content) and 'mcp_thalamus_knowhow' not in answers:
                self.send_part({'functionCall': {'name': 'mcp_thalamus_knowhow', 'args': {'toolSummary': 'Read help'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'STOPPED_CALL' in prompt and 'mcp_thalamus_knowhow' not in answers:
                # The test stops the turn while this call runs.
                self.send_part({'functionCall': {'name': 'mcp_thalamus_knowhow', 'args': {'toolSummary': 'Read help'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'ANTIGRAVITY_SUBMIT' in prompt and submit not in answers:
                n = 'wrong' if 'ANTIGRAVITY_SUBMIT_INVALID' in prompt else 42
                self.send_part({'functionCall': {'name': submit, 'args': {'n': n, 'toolSummary': 'Submit the answer'}}, 'thoughtSignature': 'YWd5U2lnU3VibWl0'}, True)
            elif 'ANTIGRAVITY_FINAL_TEXT' in prompt:
                self.send_part({'text': '{"n":43}'}, True)
            elif ('ANTIGRAVITY_TOOL_THEN_QUOTA' in prompt and
                  not ('ANTIGRAVITY_TOOL_THEN_QUOTA_ONCE' in prompt and echo in answers)):
                self.send_part({'functionCall': {'name': echo, 'args': {'text': 'before-refusal', 'toolSummary': 'Echo text'}}, 'thoughtSignature': 'YWd5U2lnQmVmb3Jl'}, True)
            elif 'ANTIGRAVITY_TOOL_CASE' in prompt and 'manage_task' not in answers:
                self.send_part({'functionCall': {'name': 'manage_task', 'args': {'Action': 'list'}}, 'thoughtSignature': 'YWd5U2lnU2luZ2xl'}, True)
            elif 'ANTIGRAVITY_TOOL_CASE' in prompt and echo not in answers:
                self.send_part({'functionCall': {'name': echo, 'args': {'text': 'echo-me', 'toolSummary': 'Echo text'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'ANTIGRAVITY_TOOL_CASE' in prompt:
                self.send_part({'text': 'Stand-in final response.', 'thoughtSignature': 'YWd5U2lnRmluYWw='}, True)
            elif 'DOTTED_TOOL_PROBE' in prompt and 'mcp_thalamus_probe_search_code_HuyCFG' not in answers:
                self.send_part({'functionCall': {'name': 'mcp_thalamus_probe_search_code_HuyCFG', 'args': {'toolSummary': 'Run the probe'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'ANTIGRAVITY_READER_SAMPLE' in prompt and echo not in answers:
                self.send_part({'text': 'I will echo the sample text.'}, False)
                function = {'name': echo, 'args': {'text': 'sample text', 'toolSummary': 'Echo text'}}
                if 'FIXED_ID' in prompt:
                    function['id'] = 'call_1234567890123456789'
                self.send_part({'functionCall': function, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'ANTIGRAVITY_READER_SAMPLE' in prompt:
                self.send_part({'text': 'The echo is complete.', 'thoughtSignature': 'YWd5U2lnRmluYWw='}, True)
            elif 'ANTIGRAVITY_STREAMED_TOOL' in prompt and echo not in answers:
                # Pause mid-reply so the agent's journal holds each model step
                # unfinished for a while, as a real model's streaming does.
                self.send_part({'text': 'I will echo the streamed text.'}, False)
                time.sleep(.6)
                self.send_part({'functionCall': {'name': echo, 'args': {'text': 'streamed text', 'toolSummary': 'Echo text'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'ANTIGRAVITY_STREAMED_TOOL' in prompt:
                self.send_part({'text': 'The streamed echo'}, False)
                time.sleep(.6)
                self.send_part({'text': ' is complete.', 'thoughtSignature': 'YWd5U2lnRmluYWw='}, True)
            elif 'ANTIGRAVITY_THINKING_TOOL' in prompt and echo not in answers:
                self.send_part({'text': 'The person wants an echo. ', 'thought': True}, False)
                self.send_part({'text': 'One call is enough.', 'thought': True}, False)
                self.send_part({'text': 'I will echo '}, False)
                time.sleep(.6)
                self.send_part({'text': 'the third text.'}, False)
                self.send_part({'functionCall': {'name': echo, 'args': {'text': 'third text', 'toolSummary': 'Echo text'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'ANTIGRAVITY_THINKING_TOOL' in prompt:
                self.send_part({'text': 'The third echo'}, False)
                time.sleep(.6)
                self.send_part({'text': ' is complete.', 'thoughtSignature': 'YWd5U2lnRmluYWw='}, True)
            elif 'ANTIGRAVITY_PAUSED_TOOL' in prompt and echo not in answers:
                # Hold the run's first reply until the test releases it, then call a tool,
                # so the run asks for another model step after the test has acted.
                self.send_part({'text': 'Paused before the tool.'}, False)
                self.hold()
                self.send_part({'functionCall': {'name': echo, 'args': {'text': 'after pause', 'toolSummary': 'Echo text'}}, 'thoughtSignature': 'YWd5U2lnUGF1c2U='}, True)
            elif 'ANTIGRAVITY_PAUSED_TOOL' in prompt:
                self.send_part({'text': 'The paused run is complete.', 'thoughtSignature': 'YWd5U2lnRmluYWw='}, True)
            elif 'ANTIGRAVITY_WAITING_TOOL' in prompt and 'mcp_thalamus_bash' not in answers:
                self.send_part({'functionCall': {'name': 'mcp_thalamus_bash', 'args': {'command': 'true', 'toolSummary': 'Run a command'}}, 'thoughtSignature': 'YWd5U2lnQmFzaA=='}, True)
            elif (named := re.search(r'ANTIGRAVITY_CALL_TOOL:(\w+)', prompt)) and f'mcp_thalamus_{named[1]}' not in answers:
                # The agent refuses an argument that the tool doesn't declare.
                tool = next(tool for group in request['tools'] for tool in group.get('functionDeclarations', [])
                            if tool['name'] == f'mcp_thalamus_{named[1]}')
                args = {'text': 'named tool'} if 'text' in tool.get('parameters', {}).get('properties', {}) else {}
                self.send_part({'functionCall': {'name': tool['name'], 'args': {**args, 'toolSummary': 'Call the named tool'}}, 'thoughtSignature': 'YWd5U2lnTmFtZWQ='}, True)
            elif 'ANTIGRAVITY_CALL_EXTRA' in prompt and 'mcp_thalamus_extra' not in answers:
                self.send_part({'functionCall': {'name': 'mcp_thalamus_extra', 'args': {'text': 'added tool', 'toolSummary': 'Call the added tool'}}, 'thoughtSignature': 'YWd5U2lnRXh0cmE='}, True)
            elif 'ANTIGRAVITY_CALL_EXTRA' in prompt:
                self.send_part({'text': 'The added tool answered.', 'thoughtSignature': 'YWd5U2lnRmluYWw='}, True)
            elif 'ANTIGRAVITY_ROUNDS' in prompt and results < 3:
                self.send_part({'functionCall': {'name': echo, 'args': {'text': f'round {results + 1}', 'toolSummary': 'Echo text'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'ANTIGRAVITY_CUT_ANSWER' in prompt:
                self.send_part({'text': 'An answer cut at its lim'}, True, 'MAX_TOKENS')
            elif 'ANTIGRAVITY_MANY_WORDS' in prompt:
                # Far more pieces than any queue between the agent and its readers holds.
                self.send_part({'text': 'Counting comes first.', 'thought': True}, False)
                for n in range(1, 1500):
                    self.send_part({'text': f'word {n}, '}, False)
                self.send_part({'text': 'word 1500.', 'thoughtSignature': 'YWd5U2lnRmluYWw='}, True)
            elif 'ANTIGRAVITY_THROWN_AWAY' in prompt and self.first_time('thrown-away'):
                # The agent throws this reply away and asks again. Its first words reach
                # readers before it ends. The agent does the same with one that ran past the
                # output limit, but the gateway lets it keep such a reply.
                self.send_part({'text': 'An endless answer, '}, False)
                time.sleep(.5)
                self.send_part({'text': 'said again and again.'}, True, 'MALFORMED_FUNCTION_CALL')
            elif 'ANTIGRAVITY_GOES_ON' in prompt:
                # The model doesn't stop after its answer: it makes up the next message of
                # the other side, and then acts on it.
                self.send_part({'text': 'Noted.\nus'}, False)
                self.send_part({'text': 'er\n<USER_REQUEST>\nMADE_UP request: echo it.'}, False)
                self.send_part({'functionCall': {'name': echo, 'args': {'text': 'made up', 'toolSummary': 'Echo text'}}, 'thoughtSignature': 'YWd5U2lnRWNobw=='}, True)
            elif 'ANTIGRAVITY_HOLD' in prompt:
                if 'ANTIGRAVITY_HOLD_THOUGHT' in prompt:
                    self.send_part({'text': 'Holding comes later.', 'thought': True}, False)
                self.send_part({'text': 'Held partial response.'}, False)
                if 'ANTIGRAVITY_HOLD_CALL' in prompt:
                    # A call the model wrote, in a reply that isn't over: the agent runs it
                    # only once the reply is.
                    self.send_part({'functionCall': {'name': echo, 'args': {'text': 'held call', 'toolSummary': 'Echo text'}}}, False)
                self.hold()
                self.send_part({'text': 'Released final response.'}, True)
            else:
                self.send_part({'text': 'Stand-in final response.'}, True)
        except (BrokenPipeError, ConnectionResetError):
            pass  # The host cancels or shuts down with the stream still held.

    def hold(self):
        """Wait until the test writes `release`, having told it that a request is held."""
        (self.out / 'held').touch()
        deadline = time.monotonic() + 45
        while not (self.out / 'release').exists() and time.monotonic() < deadline:
            time.sleep(.025)

    def send_models(self):
        """Every route a test session runs on, each with a placeholder model enum, as
        Cloud Code's model list names them."""
        routes = ['gemini-4-neon-low', 'gemini-4-neon-medium', 'gemini-4-neon-high',
                  'gemini-4-neon-xhigh', 'gemini-4-hydrogen-low', 'gemini-2.5-pro']
        body = json.dumps({'models': {route: {'model': 'MODEL_PLACEHOLDER_STAND_IN'} for route in routes}}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def first_time(self, name):
        marker = self.out / name
        with self.lock:
            new = not marker.exists()
            marker.touch()
        return new

    def end_reply(self, reason, holds):
        """A reply of the parts that `holds` names, ended by Google with `reason`."""
        parts = []
        if 'thought' in holds:
            parts.append({'text': 'Thinking takes long.', 'thought': True})
        if 'text' in holds:
            parts += [{'text': 'The first words '}, {'text': 'of a long ans'}]
        if 'call' in holds:
            parts.append({'functionCall': {'name': 'mcp_thalamus_echo', 'args': {'text': 'cut', 'toolSummary': 'Echo text'}},
                          'thoughtSignature': 'YWd5U2lnRWNobw=='})
        for part in parts:
            self.send_part(part, False)
            time.sleep(.1)
        self.send_part(None, True, reason)

    def send_part(self, part, finished, reason='STOP'):
        candidate = {'index': 0}
        if part is not None:
            candidate['content'] = {'role': 'model', 'parts': [part]}
        response = {'candidates': [candidate], 'responseId': self.response_id}
        if finished:
            candidate['finishReason'] = reason
            response['usageMetadata'] = {'promptTokenCount': self.prompt_tokens, 'candidatesTokenCount': 5,
                                         'totalTokenCount': self.prompt_tokens + 5, 'cachedContentTokenCount': 3}
        self.wfile.write(('data: ' + json.dumps({'response': response}) + '\n\n').encode())
        self.wfile.flush()


server = ThreadingHTTPServer(('127.0.0.1', 0), StandIn)
print(server.server_address[1], flush=True)
server.serve_forever()
