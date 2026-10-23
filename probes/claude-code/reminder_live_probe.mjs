// Mac-only: installed Claude Code + the unchanged plugin + a private real gateway.
// Both the Anthropic upstream and Magic Context are offline fixtures.
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import http from 'node:http'
import crypto from 'node:crypto'
import { spawn, execFileSync } from 'node:child_process'
import { createInterface } from 'node:readline'
import { fileURLToPath } from 'node:url'
import { startFakeProvider } from './fake_provider.mjs'

const repository = fileURLToPath(new URL('../../', import.meta.url))
const sha256 = (bytes) => crypto.createHash('sha256').update(bytes).digest('hex')
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

export function snapshotTree(root) {
  const entries = []
  function visit(name) {
    const full = path.join(root, name)
    if (!fs.existsSync(full) && !fs.lstatSync(path.dirname(full), { throwIfNoEntry: false })) return
    const stat = fs.lstatSync(full, { throwIfNoEntry: false })
    if (!stat) return
    if (stat.isSymbolicLink()) entries.push([name, 'symlink', fs.readlinkSync(full)])
    else if (stat.isDirectory()) {
      entries.push([name, 'directory', stat.mode])
      for (const child of fs.readdirSync(full).sort()) visit(path.join(name, child))
    } else if (stat.isFile()) entries.push([name, 'file', stat.mode, stat.size, stat.mtimeMs, sha256(fs.readFileSync(full))])
    else entries.push([name, 'special', stat.mode])
  }
  visit('')
  return sha256(JSON.stringify(entries))
}

function snapshotLauncher(file) {
  const stat = fs.statSync(file, { throwIfNoEntry: false })
  return sha256(JSON.stringify([snapshotTree(file), stat?.isFile() ? sha256(fs.readFileSync(file)) : null]))
}

export function locateBlocks(messages, expected) {
  const found = []
  for (const [messageIndex, message] of messages.entries()) {
    const blocks = typeof message.content === 'string' ? [{ type: 'text', text: message.content }] : message.content ?? []
    for (const [blockIndex, block] of blocks.entries()) {
      if (block.type !== 'text' || !block.text.includes(expected)) continue
      const results = blocks.flatMap((item, index) => item.type === 'tool_result' ? [index] : [])
      found.push({ messageIndex, blockIndex, role: message.role, exact: Buffer.from(block.text).equals(Buffer.from(expected)),
        position: results.length ? 'text_block_in_tool_result_message' : 'own_message', toolResultBlockIndices: results,
        text: block.text, utf8Base64: Buffer.from(block.text).toString('base64'), tagNumber: /§(\d+)§/.exec(block.text)?.[1] ?? null })
    }
  }
  return found
}

function assertLoopback(url) {
  const parsed = new URL(url)
  if (parsed.protocol !== 'http:' || parsed.hostname !== '127.0.0.1' || parsed.port === '9999') throw new Error('only a private loopback port other than 9999 is permitted')
  return parsed
}

async function until(predicate, description, milliseconds = 90_000) {
  const end = Date.now() + milliseconds
  while (!predicate()) {
    if (Date.now() > end) throw new Error(`timed out: ${description}`)
    await sleep(25)
  }
}

function privateEnvironment(root) {
  return { PATH: process.env.PATH, TMPDIR: path.join(root, 'tmp'), HOME: path.join(root, 'home'),
    XDG_CONFIG_HOME: path.join(root, 'config'), XDG_DATA_HOME: path.join(root, 'data'),
    XDG_RUNTIME_DIR: path.join(root, 'runtime'), XDG_CACHE_HOME: path.join(root, 'cache'), SUBC_PORT: '0',
    DISABLE_TELEMETRY: '1', DISABLE_AUTOUPDATER: '1', CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: '1' }
}

async function relayTo(gateway, observations) {
  const target = assertLoopback(gateway)
  const server = http.createServer((req, res) => {
    const chunks = []
    req.on('data', (chunk) => chunks.push(chunk))
    req.on('end', () => {
      const raw = Buffer.concat(chunks)
      const record = { path: req.url, body: raw.toString('utf8') }
      observations.push(record)
      const forwarded = http.request({ hostname: target.hostname, port: target.port, path: req.url, method: req.method,
        headers: { ...req.headers, host: target.host } }, (answer) => {
        res.writeHead(answer.statusCode, answer.headers)
        const output = []
        answer.on('data', (chunk) => output.push(chunk))
        answer.on('end', () => { record.response = Buffer.concat(output).toString('utf8') })
        answer.pipe(res)
      })
      forwarded.on('error', () => { res.writeHead(502); res.end('private gateway unavailable') })
      forwarded.end(raw)
    })
  })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  const url = `http://127.0.0.1:${server.address().port}`
  assertLoopback(url)
  return { url, close: () => new Promise((resolve) => { server.closeAllConnections(); server.close(resolve) }) }
}

export async function run(args) {
  if (process.platform !== 'darwin') throw new Error('live probe is Mac-only; use the unit tests on Linux')
  const required = ['daemon', 'gateway', 'control', 'bus', 'bus-launcher', 'fake-mc', 'claude', 'output']
  for (const name of required) if (!args[name]) throw new Error(`missing --${name}`)
  const root = path.resolve(args.output)
  if (fs.existsSync(root)) throw new Error('--output must name a new private directory')
  const operator = path.join(os.homedir(), '.claude')
  if (root === operator || root.startsWith(operator + path.sep)) throw new Error('output must not be under ~/.claude')
  const nativeHost = path.join(operator, 'chrome', 'chrome-native-host')
  const chromeManifests = path.join(os.homedir(), 'Library/Application Support/Google/Chrome/NativeMessagingHosts')
  const before = { claude: snapshotTree(operator), nativeHost: snapshotLauncher(nativeHost), chromeManifests: snapshotTree(chromeManifests) }
  fs.mkdirSync(root, { recursive: true, mode: 0o700 })
  for (const directory of ['tmp', 'home', 'config/cortexkit', 'data', 'runtime', 'cache', 'project', 'state', 'fixture', 'claude-config', 'bin']) {
    fs.mkdirSync(path.join(root, directory), { recursive: true, mode: 0o700 })
  }
  const env = privateEnvironment(root)
  const children = []
  const files = []
  const launch = (binary, argv, name, environment = env) => {
    const log = fs.openSync(path.join(root, `${name}.log`), 'w', 0o600)
    files.push(log)
    const child = spawn(binary, argv, { env: environment, cwd: path.join(root, 'project'), detached: true, stdio: ['ignore', 'pipe', log] })
    child.on('error', (error) => { child.launchError = error })
    children.push(child)
    return child
  }
  let fake, relay
  const report = { fakeProvidersOnly: true, privateRoot: root }
  try {
    for (const [name, binary] of [['ckdev-subc', args.daemon], ['ckdev-thalamus', args.gateway], ['ckdev-mc', args['fake-mc']]]) {
      fs.copyFileSync(path.resolve(binary), path.join(root, 'bin', name)); fs.chmodSync(path.join(root, 'bin', name), 0o700)
    }
    fake = await startFakeProvider()
    assertLoopback(fake.url)
    const fixture = path.join(root, 'fixture')
    const describe = JSON.parse(fs.readFileSync(path.join(repository, 'crates/thalamus-module/testdata/role-describe-compaction-provider.ck-mc-203fea8b.json'), 'utf8'))
    const template = describe.reminder_templates.sender.templates.find((item) => item.id === 'mc.ctx_reduce.gentle.zero.h0.v1')
    const declaration = describe.reminder_templates.templates.find((item) => item.id === template.id)
    const expected = template.text.replaceAll('{tokens_k}', '24')
    fs.writeFileSync(path.join(fixture, 'reminder-mode'), '')
    fs.writeFileSync(path.join(fixture, 'reminder-project'), path.join(root, 'project'))
    fs.writeFileSync(path.join(fixture, 'reminder-request.json'), JSON.stringify({ send_id: 'mac-probe-reminder', delivery: ['turn_system', 'tool_result', 'steer'],
      template: { id: template.id, digest: declaration.digest, slots: { tokens_k: 24 } } }))
    const connection = path.join(root, 'runtime/subc-connection.json')
    const bus = launch(path.resolve(args['bus-launcher']), [connection], 'bus', { ...env, CK_BUS_BIN: path.resolve(args.bus) })
    const lines = createInterface({ input: bus.stdout })
    let bootstrap
    let bootstrapTimer
    try {
      bootstrap = await Promise.race([
        (async () => { for await (const line of lines) return JSON.parse(line) })(),
        new Promise((_, reject) => { bootstrapTimer = setTimeout(() => reject(new Error('private bus bootstrap timeout')), 30_000) }),
      ])
    } finally { clearTimeout(bootstrapTimer); lines.close() }
    if (!bootstrap?.ckbus_env) throw new Error('private bus did not bootstrap')
    const config = { version: 1, storage: { backend: 'sqlite', data_home: path.join(root, 'data') }, modules: {
      'magic-context': { program: path.join(root, 'bin/ckdev-mc'), args: [], env: { ASYNC_FIXTURE_ROOT: fixture } },
      thalamus: { program: path.join(root, 'bin/ckdev-thalamus'), reserved: true, args: [], env: {
        AIPROXY_LISTEN: '127.0.0.1:0', AIPROXY_UPSTREAM_HTTP: new URL(fake.url).host,
        AIPROXY_STATE_DIR: path.join(root, 'state'), AIPROXY_TRANSFORM_TARGET: 'magic-context' } },
      ckbus: { program: path.resolve(args.bus), reserved: true, args: [], env: Array.isArray(bootstrap.ckbus_env) ? Object.fromEntries(bootstrap.ckbus_env) : bootstrap.ckbus_env },
    } }
    fs.writeFileSync(path.join(root, 'config/cortexkit/subc.jsonc'), JSON.stringify(config))
    const daemon = launch(path.join(root, 'bin/ckdev-subc'), [], 'daemon')
    daemon.stdout.resume()
    await until(() => fs.existsSync(connection) || daemon.exitCode !== null || daemon.launchError, 'private daemon')
    if (!fs.existsSync(connection)) throw new Error('private daemon did not start')
    const status = JSON.parse(execFileSync(path.resolve(args.control), ['status', connection, path.join(root, 'project')], { env, timeout: 150_000 }))
    const gateway = `http://${status.bound_addr}`
    assertLoopback(gateway)
    const observations = []
    relay = await relayTo(gateway, observations)
    const claudeEnv = { ...env, CLAUDE_CONFIG_DIR: path.join(root, 'claude-config'), ANTHROPIC_BASE_URL: relay.url,
      ENABLE_TOOL_SEARCH: 'false', DISABLE_ERROR_REPORTING: '1',
      ANTHROPIC_API_KEY: 'sk-ant-dummy-offline-probe', CK_INSTANCE_TOKEN: 'reminder-private-launch',
      CK_THALAMUS_PLUGIN_SECRET_FILE: path.join(root, 'state/plugin-auth.secret'),
      ANTHROPIC_CUSTOM_HEADERS: 'x-ck-instance: reminder-private-launch', CLAUDE_CODE_ENABLE_FUNCTION_HOOKS: '1' }
    fs.writeFileSync(path.join(root, 'claude-config/.claude.json'), JSON.stringify({ hasCompletedOnboarding: true, bypassPermissionsModeAccepted: true }))
    fs.writeFileSync(path.join(root, 'mcp.json'), '{"mcpServers":{}}')
    report.claudeVersion = execFileSync(path.resolve(args.claude), ['--version'], { env: claudeEnv, timeout: 15_000 }).toString().trim()
    const quote = (value) => `'${value.replaceAll("'", "'\\''")}'`
    const trigger = path.join(fixture, 'reminder-trigger')
    const accepted = path.join(fixture, 'reminder-accepted.json')
    const command = `touch ${quote(trigger)}; for i in $(seq 1 100); do test -f ${quote(accepted)} && break; sleep 0.1; done; test -f ${quote(accepted)} && printf 'private tool completed\\n'`
    const cli = launch(path.resolve(args.claude), ['-p', `MARK_BASH<<${command}>>`, '--plugin-dir', path.join(repository, 'claude-plugin/thalamus'),
      '--setting-sources', '', '--mcp-config', path.join(root, 'mcp.json'), '--strict-mcp-config', '--no-chrome',
      '--disable-slash-commands', '--tools', 'Bash', '--model', 'claude-sonnet-5-5', '--dangerously-skip-permissions', '--max-turns', '4'], 'claude', claudeEnv)
    const stdout = fs.createWriteStream(path.join(root, 'claude.stdout'), { mode: 0o600 })
    cli.stdout.pipe(stdout)
    await until(() => cli.exitCode !== null || cli.signalCode !== null || cli.launchError, 'Claude Code turn', 120_000)
    report.claudeExit = cli.exitCode
    fs.writeFileSync(path.join(fixture, 'reminder-read-trigger'), '')
    await until(() => fs.existsSync(path.join(fixture, 'reminder-read.json')), 'runner history read')
    const read = JSON.parse(fs.readFileSync(path.join(fixture, 'reminder-read.json'), 'utf8'))
    // The fixture then reads the same history with media descriptors through the daemon
    // and checks every digest against the inline page.
    await until(() => fs.existsSync(path.join(fixture, 'reminder-read-descriptors.json')), 'runner descriptors read')
    report.descriptorsRead = JSON.parse(fs.readFileSync(path.join(fixture, 'reminder-read-descriptors.json'), 'utf8'))
    const native = observations.filter((item) => item.path?.split('?')[0] === '/v1/messages').map((item) => JSON.parse(item.body))
    const model = fake.messageRequests().map((item) => item.body)
    const handoffs = observations.filter((item) => item.path === '/thalamus/v1/steers/take' && item.response)
      .flatMap((item) => JSON.parse(item.response).steers ?? [])
    const firstNative = native.find((item) => locateBlocks(item.messages ?? [], expected).length)
    const firstModel = model.find((item) => locateBlocks(item.messages ?? [], expected).length)
    report.handoffExact = handoffs.some((item) => Buffer.from(item.text).equals(Buffer.from(expected)))
    report.nativeBlocks = locateBlocks(firstNative?.messages ?? [], expected)
    report.modelFacingBlocks = locateBlocks(firstModel?.messages ?? [], expected)
    report.readBlocks = locateBlocks((read.messages ?? []).map((item) => item.message), expected)
    report.accepted = JSON.parse(fs.readFileSync(accepted, 'utf8'))
    report.noPluginRoutesForwarded = !fake.requests.some((item) => item.path.startsWith('/thalamus/'))
    report.expectedUtf8Base64 = Buffer.from(expected).toString('base64')
    fs.writeFileSync(path.join(root, 'native-requests.json'), JSON.stringify(native, null, 2))
    fs.writeFileSync(path.join(root, 'model-requests.json'), JSON.stringify(model, null, 2))
    fs.writeFileSync(path.join(root, 'session-read.json'), JSON.stringify(read, null, 2))
    report.passed = report.claudeExit === 0 && report.handoffExact && report.nativeBlocks.some((item) => item.exact)
      && report.readBlocks.some((item) => item.exact) && report.modelFacingBlocks.length > 0 && report.noPluginRoutesForwarded
      && report.descriptorsRead.checked > 0 && report.descriptorsRead.problems.length === 0
  } catch (error) { report.error = String(error); report.passed = false }
  finally {
    for (const child of children.reverse()) {
      // The ChildProcess handle reserves the pid until the exit is read back, so signalling
      // through it reaches this child only. Its process group is not signalled: descendants
      // were never created here, and after the exit comes back the pid may be someone else's.
      if (child.exitCode === null && child.signalCode === null && !child.launchError) {
        try { child.kill('SIGKILL') } catch {}
        await new Promise((resolve) => child.once('exit', resolve))
      }
    }
    await relay?.close()
    await fake?.close()
    for (const descriptor of files) fs.closeSync(descriptor)
    const after = { claude: snapshotTree(operator), nativeHost: snapshotLauncher(nativeHost), chromeManifests: snapshotTree(chromeManifests) }
    report.operatorClaudeUnchanged = before.claude === after.claude
    report.chromeNativeHostUnchanged = before.nativeHost === after.nativeHost && before.chromeManifests === after.chromeManifests
    report.passed &&= report.operatorClaudeUnchanged && report.chromeNativeHostUnchanged
    fs.writeFileSync(path.join(root, 'report.json'), JSON.stringify(report, null, 2))
  }
  return report
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const args = {}
  for (let index = 2; index < process.argv.length; index += 2) args[process.argv[index].replace(/^--/, '')] = process.argv[index + 1]
  const result = await run(args)
  console.log(JSON.stringify(result, null, 2))
  if (!result.passed) process.exitCode = 1
}
