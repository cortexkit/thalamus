#!/usr/bin/env node
// Record dummy-key requests with empty private HOME/config and a loopback fake provider.
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import readline from 'node:readline'
import { spawn, execFileSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { fileURLToPath } from 'node:url'
import { startFakeProvider } from './fake_provider.mjs'
import { startFakeMcp } from './fake_mcp.mjs'

const repo = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..')
const output = process.argv[2]
assert(output, 'usage: node probes/claude-code/record_credential_shape.mjs OUTPUT_DIRECTORY')
const claude = '/opt/homebrew/bin/claude'
const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'cc-credential-shape-')))
const dirs = Object.fromEntries(['home', 'config', 'tmp', 'project', 'mod'].map(name => [name, path.join(root, name)]))
for (const dir of Object.values(dirs)) fs.mkdirSync(dir, { recursive: true, mode: 0o700 })
fs.cpSync(path.join(repo, 'claude-plugin/thalamus'), dirs.mod, { recursive: true })
const settings = path.join(root, 'settings.json')
const mcpConfig = path.join(root, 'mcp.json')
fs.writeFileSync(settings, JSON.stringify({
  disableBundledSkills: true,
  enabledPlugins: { 'cc-plugin-agents-md@builtin': false, 'cc-plugin-plugin-authoring@builtin': false },
}), { mode: 0o600 })
const provider = await startFakeProvider()
const mcp = await startFakeMcp()
fs.writeFileSync(mcpConfig, JSON.stringify({ mcpServers: { probe: { type: 'http', url: mcp.url } } }), { mode: 0o600 })
const sessionId = randomUUID()
const env = {
  PATH: '/usr/bin:/bin:/usr/sbin:/sbin',
  HOME: dirs.home,
  CLAUDE_CONFIG_DIR: dirs.config,
  TMPDIR: dirs.tmp,
  ANTHROPIC_BASE_URL: provider.url,
  ANTHROPIC_API_KEY: 'thalamus-dummy-not-an-upstream-credential',
  ANTHROPIC_CUSTOM_HEADERS: 'x-ck-instance: credential-shape-probe',
  CLAUDE_CODE_ENABLE_FUNCTION_HOOKS: '1',
  CLAUDE_CODE_SUBPROCESS_ENV_SCRUB: '1',
  ENABLE_TOOL_SEARCH: 'false',
  DISABLE_TELEMETRY: '1',
  DISABLE_AUTOUPDATER: '1',
  CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: '1',
}
const version = execFileSync(claude, ['--version'], { env, cwd: dirs.project, encoding: 'utf8' }).trim()
assert.equal(version, '2.1.291 (Claude Code)', 'recording is pinned to the measured CLI')
const args = [
  '--output-format', 'stream-json', '--verbose', '--input-format', 'stream-json',
  '--permission-prompt-tool', 'stdio', '--model', 'claude-sonnet-4-5',
  '--setting-sources=', '--strict-mcp-config', '--plugin-dir', dirs.mod,
  '--settings', settings, '--mcp-config', mcpConfig, '--session-id', sessionId,
]
const child = spawn(claude, args, { env, cwd: dirs.project, stdio: ['pipe', 'pipe', 'pipe'], detached: true })
let stderr = ''
child.stderr.on('data', chunk => { stderr += chunk })
let exit
child.on('exit', (code, signal) => { exit = { code, signal } })
const frames = []
const send = frame => child.stdin.write(JSON.stringify(frame) + '\n')
const lines = readline.createInterface({ input: child.stdout })
lines.on('line', line => {
  const frame = JSON.parse(line)
  frames.push(frame)
  if (frame.type === 'control_request' && frame.request?.subtype === 'can_use_tool') {
    assert(['Bash', 'Agent', 'mcp__probe__echo'].includes(frame.request.tool_name), 'only synthetic probe tools may run')
    send({ type: 'control_response', response: { subtype: 'success', request_id: frame.request_id,
      response: { behavior: 'allow', updatedInput: frame.request.input } } })
  }
})
async function turn(text) {
  const before = frames.filter(frame => frame.type === 'result').length
  send({ type: 'user', uuid: randomUUID(), message: { role: 'user', content: text }, parent_tool_use_id: null, client_composed: true })
  await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => { clearInterval(poll); reject(new Error(`turn timed out: ${stderr}`)) }, 60000)
    const poll = setInterval(() => {
      const result = frames.filter(frame => frame.type === 'result')[before]
      if (result || exit) {
        clearInterval(poll)
        clearTimeout(timeout)
        if (exit || result.is_error) reject(new Error(`Claude failed: ${JSON.stringify(result ?? exit)} ${stderr}`))
        else resolve()
      }
    }, 50)
  })
}
function scrub(text) {
  return text.replaceAll(root, '/private/cc-credential-probe').replaceAll(sessionId, '00000000-0000-4000-8000-000000000001')
    .replaceAll(provider.url, 'http://127.0.0.1:19001').replaceAll(mcp.url, 'http://127.0.0.1:19002/mcp')
}
try {
  await turn('SYNTHETIC_MAIN: say hello.')
  await turn('SYNTHETIC_TOOL: MARK_BASH<<printf synthetic-tool>>')
  await turn('SYNTHETIC_AGENT: MARK_AGENT')
  const requests = provider.messageRequests()
  assert(requests.some(r => r.headers['x-claude-code-agent-id']), 'subagent must send a provider request')
  assert(requests.some(r => r.body.messages?.some(m => Array.isArray(m.content) && m.content.some(b => b.type === 'tool_result'))), 'tool result must reach provider')
  fs.mkdirSync(output, { recursive: true })
  for (const [index, request] of requests.entries()) {
    assert.equal(request.headers['x-api-key'], env.ANTHROPIC_API_KEY)
    assert.equal(request.headers.authorization, undefined)
    // Preserve the CLI-generated metadata.user_id. These IDs were generated in the empty private
    // config, not copied from an operator or invented to resemble an OAuth account.
    const safe = structuredClone(request)
    assert.equal(typeof safe.body.metadata?.user_id, 'string')
    const userId = JSON.parse(safe.body.metadata.user_id)
    assert.equal(userId.account_uuid, '')
    assert.equal(userId.session_id, sessionId)
    for (const name of ['host', 'content-length', 'x-claude-code-agent-id', 'x-claude-code-parent-agent-id']) {
      if (name in safe.headers) safe.headers[name] = '<local-probe-value>'
    }
    delete safe.at
    fs.writeFileSync(path.join(output, `request-${String(index + 1).padStart(2, '0')}.json`), JSON.stringify(safe, null, 2) + '\n')
  }
  fs.writeFileSync(path.join(output, 'recording.json'), JSON.stringify({ version, model: 'claude-sonnet-4-5',
    requests: requests.length, side_requests: requests.filter(r => !r.body.system).length,
    argv: args.map(scrub), env_keys: Object.keys(env).sort(),
    privacy: 'Synthetic messages and native system prompts only. Native body including private-config metadata preserved. Ephemeral framing/agent headers redacted; launch argv paths normalized.' }, null, 2) + '\n')
  console.log(`${version}: recorded ${requests.length} requests; ${requests.filter(r => !r.body.system).length} without system (side requests)`)
} finally {
  child.stdin.end()
  // Only this spawned child, through the handle that reserves its pid while it runs. The
  // process group is not signalled: the probe never created its other members.
  if (child.exitCode === null && child.signalCode === null) {
    try { child.kill('SIGTERM') } catch {}
  }
  if (!exit) await new Promise(resolve => child.once('exit', resolve))
  lines.close()
  await provider.close()
  await mcp.close()
  fs.rmSync(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 })
}
