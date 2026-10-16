"""Scrub request bytes before the live gateway can record or forward them."""

import http.client
import http.server
import os
from pathlib import Path
import pwd
import re
import threading


EMAIL = re.compile(rb"(?<!\\)[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?")
USER_EMAIL = re.compile(rb"The user's email address is (" + EMAIL.pattern + rb")\.")


class RequestScrubber:
    def __init__(self):
        username = pwd.getpwuid(os.getuid()).pw_name.encode('utf-8')
        # JSON newlines are two raw bytes; their trailing `n` is not part of a name.
        self.username = re.compile(rb'(?:(?<=\\n)|(?<=\\r)|(?<=\\t)|\b)' + re.escape(username) + rb'\b')
        home = str(Path.home()).encode('utf-8')
        self.homes = (home, home.replace(b'/', rb'\/'))
        self.emails = set()
        self.lock = threading.Lock()

    def rewrite(self, body):
        with self.lock:
            self.emails.update(match.group(1) for match in USER_EMAIL.finditer(body))
            for email in sorted(self.emails, key=len, reverse=True):
                body = body.replace(email, b'user@example.com')
        body = EMAIL.sub(lambda match: match.group() if match.group().lower().endswith(b'@anthropic.com')
                         else b'user@example.com', body)
        for home in self.homes:
            body = body.replace(home, b'/home/user')
        return self.username.sub(b'user', body)


class PrivacyRelay:
    """Forward scrubbed requests and stream response bytes without editing them."""

    def __init__(self, gateway):
        self.scrubber = RequestScrubber()
        self.errors = []
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, format, *args):
                pass

            def forward(self):
                upstream = http.client.HTTPConnection(gateway, timeout=180)
                try:
                    # Claude sends uncompressed, length-delimited JSON. Refuse other
                    # encodings rather than accidentally forwarding private bytes.
                    if self.headers.get('transfer-encoding') or self.headers.get('content-encoding', 'identity') != 'identity':
                        raise ValueError('unsupported_private_request_encoding')
                    body = self.rfile.read(int(self.headers.get('content-length', '0')))
                    body = owner.scrubber.rewrite(body)
                    headers = dict(self.headers.items())
                    for key in list(headers):
                        if key.lower() == 'content-length':
                            del headers[key]
                    headers['Content-Length'] = str(len(body))
                    upstream.request(self.command, self.path, body, headers)
                    response = upstream.getresponse()
                    self.send_response_only(response.status, response.reason)
                    for key, value in response.getheaders():
                        self.send_header(key, value)
                    self.end_headers()
                    while chunk := response.read1(65536):
                        if response.chunked:
                            self.wfile.write(('%x\r\n' % len(chunk)).encode('ascii'))
                        self.wfile.write(chunk)
                        if response.chunked:
                            self.wfile.write(b'\r\n')
                        self.wfile.flush()
                    if response.chunked:
                        self.wfile.write(b'0\r\n\r\n')
                    if response.will_close:
                        self.close_connection = True
                except Exception as exc:
                    owner.errors.append(exc)
                    self.close_connection = True
                    self.send_error(502, 'private request relay failed')
                finally:
                    upstream.close()

            do_POST = do_GET = do_HEAD = do_PUT = do_PATCH = do_DELETE = forward

        self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.bound = '%s:%d' % self.server.server_address

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
