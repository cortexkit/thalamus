"""Does a running OpenCode 2.6.7 take new models from OPENCODE_MODELS_PATH + OPENCODE_MODELS_URL, and does that stall it?
usage: source.py <opencode> full|trimmed"""
import base64, gzip, hashlib, http.server, json, os, re, subprocess, sys, threading, time, urllib.parse, urllib.request
here, binary, kind = os.path.dirname(os.path.abspath(__file__)), sys.argv[1], sys.argv[2]
root = os.path.join(os.environ.get('TMPDIR', '/tmp'), f'source-{kind}-{os.getpid()}')
USED = ['anthropic', 'openai', 'google', 'moonshotai', 'kimi-code-plan-global', 'xai', 'zai', 'zai-coding-plan', 'fireworks-ai',
        'opencode-go', 'deepseek', 'openrouter', 'mistral', 'groq', 'cerebras', 'cloudflare-workers-ai', 'meta']
P, NEW = 'kimi-code-plan-global', 'k3.2-flash'
full = json.loads(gzip.open(f'{here}/models.json.gz').read())
if kind == 'trimmed': full = {p: full[p] for p in USED if p in full}
old = json.loads(json.dumps(full)); assert NEW in old[P]['models']; old[P]['models'].pop(NEW)
FOLDERS = [f'proj{i}' for i in range(20)]
for d in ('config', 'data', 'state', 'cache', 'plug', *FOLDERS): os.makedirs(f'{root}/{d}')
path = f'{root}/models.json'
def put(value):
    json.dump(value, open(path + '.new', 'w')); os.rename(path + '.new', path)
put(old)
print(kind, os.path.getsize(path), 'bytes', len(full), 'providers', flush=True)
asked, talking = [], threading.Event(); talking.set()
class Source(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    def log_message(self, *a): pass
    def do_POST(self):
        # The stand-in model: a word every 20 ms until it's told to stop.
        self.rfile.read(int(self.headers['content-length']))
        self.send_response(200); self.send_header('content-type', 'text/event-stream'); self.send_header('connection', 'close'); self.end_headers()
        def chunk(delta, end=None):
            self.wfile.write(('data: ' + json.dumps({'id': 'c', 'object': 'chat.completion.chunk', 'created': 1, 'model': 'm',
                'choices': [{'index': 0, 'delta': delta, 'finish_reason': end}]}) + '\n\n').encode()); self.wfile.flush()
        chunk({'role': 'assistant', 'content': ''}); n = 0
        while talking.is_set() and n < 20000:
            chunk({'content': f'w{n} '}); n += 1; time.sleep(.02)
        chunk({}, 'stop'); self.wfile.write(b'data: [DONE]\n\n'); self.wfile.flush(); self.close_connection = True
    def do_GET(self):
        body = open(path, 'rb').read(); tag = '"' + hashlib.sha256(body).hexdigest()[:16] + '"'
        given = self.headers.get('if-none-match')
        code = 404 if not self.path.endswith('/api.json') or 'experimental' in self.path else 304 if given == tag else 200
        asked.append((time.time(), self.path[:60], given, code))
        self.send_response(code); self.send_header('etag', tag)
        body = body if code == 200 else b''
        if code != 304: self.send_header('content-length', str(len(body)))
        self.end_headers(); self.wfile.write(body)
source = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Source)
threading.Thread(target=source.serve_forever, daemon=True).start()
open(f'{root}/plug/package.json', 'w').write('{"name":"probe","version":"1.0.0","type":"module","main":"index.js"}')
open(f'{root}/plug/index.js', 'w').write('''import { appendFileSync } from "node:fs";
const say = (word) => appendFileSync(process.env.PROBE_LOADS, word + "\\n");
export default { id: "probe", async setup(ctx) {
  say("setup");
  await ctx.provider.transform((providers) => { say("transform"); });
  return () => say("gone");
} };''')
json.dump({'automations': False, 'compaction': {'auto': False}, 'enabled_providers': [*USED, 'plain'], 'provider': {'plain': {'npm': '@ai-sdk/openai-compatible', 'name': 'Plain',
           'options': {'baseURL': f'http://127.0.0.1:{source.server_port}/v1', 'apiKey': 'x'}, 'models': {'m': {'name': 'M'}}}}, 'plugin': [f'file://{root}/plug'],
           'permission': {'*': 'deny'}}, open(f'{root}/opencode.json', 'w'))
env = {**os.environ, 'HOME': root, 'XDG_CONFIG_HOME': f'{root}/config', 'XDG_DATA_HOME': f'{root}/data', 'XDG_STATE_HOME': f'{root}/state',
       'XDG_CACHE_HOME': f'{root}/cache', 'OPENCODE_CONFIG': f'{root}/opencode.json', 'OPENCODE_DISABLE_AUTOUPDATE': '1',
       'OPENCODE_DISABLE_PROJECT_CONFIG': '1', 'OPENCODE_CONFIG_PROJECT_DISABLE': '1', 'OPENCODE_MODELS_PATH': path,
       'OPENCODE_MODELS_URL': f'http://127.0.0.1:{source.server_port}/list/token', 'OPENCODE_PASSWORD': 'pw', 'PROBE_LOADS': f'{root}/loads',
       'KIMI_API_KEY': 'sk-none', 'OPENAI_API_KEY': 'sk-none', 'ANTHROPIC_API_KEY': 'sk-none', 'OPENROUTER_API_KEY': 'sk-none'}
started = time.time()
server = subprocess.Popen([binary, 'serve', '--hostname', '127.0.0.1', '--port', '0', '--print-logs'], env=env, cwd=root,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
lines = []
threading.Thread(target=lambda: [lines.append(l) for l in server.stdout], daemon=True).start()
def url():
    for l in lines:
        m = re.search(r'http://127\.0\.0\.1:\d+', l)
        if m: return m.group(0)
while not url():
    if time.time() - started > 60: print(''.join(lines[-40:])); sys.exit('no address')
    time.sleep(.02)
print(f'address after {time.time()-started:.2f} s')
auth = 'Basic ' + base64.b64encode(b'opencode:pw').decode()
def raw(p):
    return urllib.request.urlopen(urllib.request.Request(url() + p, headers={'authorization': auth}), timeout=60).read()
def models(folder):
    d = json.loads(raw('/api/model?location[directory]=' + urllib.parse.quote(f'{root}/{folder}', safe='')))
    d = d.get('data', d) if isinstance(d, dict) else d
    return {m['id'] for m in d if m.get('providerID') == P}
for f in FOLDERS:
    while not models(f): time.sleep(.05)
rss = lambda: int(next(l for l in open(f'/proc/{server.pid}/status') if l.startswith('VmRSS')).split()[1]) // 1024
loads = lambda: {w: open(f'{root}/loads').read().split().count(w) for w in ('setup', 'transform', 'gone')}
print(f'20 folders open after {time.time()-started:.2f} s, new model listed: {NEW in models("proj0")}, plugin {loads()}, {rss()} MB', flush=True)
print('source asked so far', [(round(t-started, 1), p, g, c) for t, p, g, c in asked])
seen = []
def watch():
    while server.poll() is None:
        t = time.time()
        try: raw('/api/info')
        except Exception as e: print('health', e); return
        seen.append((t, time.time() - t)); time.sleep(.002)
threading.Thread(target=watch, daemon=True).start()
def worst(a, b, n=6):
    part = sorted((d for t, d in seen if a <= t < b), reverse=True)
    return [round(d * 1000) for d in part[:n]], 'median', round(sorted(part)[len(part)//2] * 1000, 2) if part else None
words, kinds = [], {}
def listen():
    stream = urllib.request.urlopen(urllib.request.Request(url() + '/api/event', headers={'authorization': auth}), timeout=900)
    for line in stream:
        if not line.startswith(b'data:'): continue
        event = json.loads(line[5:]); kind = event.get('type', '?'); kinds[kind] = kinds.get(kind, 0) + 1
        if 'delta' in kind: words.append(time.time())
threading.Thread(target=listen, daemon=True).start()
def post(p, body):
    request = urllib.request.Request(url() + p, json.dumps(body).encode(), {'authorization': auth, 'content-type': 'application/json'})
    return json.loads(urllib.request.urlopen(request, timeout=60).read())
def gaps(a, b):
    part = [t for t in words if a <= t < b]
    return sorted((round((y - x) * 1000) for x, y in zip(part, part[1:])), reverse=True)[:6], len(part)
time.sleep(15); a = time.time(); print('quiet: slowest answers in ms', worst(a - 12, a), flush=True)
post('/api/session', {'id': 'ses_probe', 'location': {'directory': f'{root}/proj0'}, 'model': {'providerID': 'plain', 'id': 'm'}})
post('/api/session/ses_probe/prompt', {'id': 'msg_probe', 'text': 'talk', 'delivery': 'queue'})
time.sleep(20); a = time.time(); print('a reply runs: longest pauses between two words in ms, words', gaps(a - 15, a), 'slowest answers', worst(a - 15, a), flush=True)
count = len(asked); put(full); changed = time.time()
print(f'list changed at {changed-started:.0f} s', flush=True)
while NEW not in models('proj0') and time.time() - changed < 400: time.sleep(.25)
got = time.time(); last = [t for t, *_ in asked[count:]]
print(f'new model listed: {NEW in models("proj0")}, {got-changed:.0f} s after the change, {got-last[-1]:.2f} s after the source was asked' if last else 'never asked')
while not all(NEW in models(f) for f in FOLDERS): time.sleep(.1)
print(f'in all 20 folders {time.time()-last[-1]:.2f} s after it was asked; plugin {loads()}, {rss()} MB')
time.sleep(5); print('while it was taken in: slowest answers in ms', worst(last[0] - 1, time.time()))
print('the reply meanwhile: longest pauses between two words in ms, words', gaps(last[0] - 1, time.time()))
talking.clear(); time.sleep(3); print('events', kinds)
print('source asked', [(round(t-started, 1), p, g, c) for t, p, g, c in asked[count:]], flush=True)
server.terminate()
