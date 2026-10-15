// Give each fake-provider run its own home and settings, without an account login.
// Launch the installed /opt/homebrew/bin/claude, never a PATH-selected executable.
import fs from 'node:fs'
import http from 'node:http'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { spawn } from 'node:child_process'
import { startFakeProvider } from './fake_provider.mjs'

const here = path.dirname(fileURLToPath(import.meta.url))
const [name, ...flags] = process.argv.slice(2)
if (!name || !/^[a-z0-9-]+$/.test(name)) throw new Error('Supply a unique lowercase case name')
const option = (key, fallback) => flags.find(f => f.startsWith(`--${key}=`))?.slice(key.length + 3) ?? fallback
const root = path.join(here, '.ask-during-mcp-runtime', name)
if (fs.existsSync(root)) throw new Error(`Case already exists: ${root}`)
fs.mkdirSync(root, { recursive: true, mode: 0o700 })
const dirs = Object.fromEntries(['home', 'config', 'project', 'tmp', 'plugin'].map(key => [key, path.join(root, key)]))
for (const dir of Object.values(dirs)) fs.mkdirSync(dir, { mode: 0o700 })
for (const dir of ['.claude-plugin', 'hooks']) fs.mkdirSync(path.join(dirs.plugin, dir))
fs.writeFileSync(path.join(dirs.plugin, '.claude-plugin/plugin.json'), JSON.stringify({ name: 'ask-during-mcp', version: '1.0.0' }))
fs.writeFileSync(path.join(dirs.plugin, 'hooks/hooks.json'), JSON.stringify({ modules: ['./mod.ts'] }))
fs.copyFileSync(path.join(here, 'ask_during_mcp_mod.ts'), path.join(dirs.plugin, 'hooks/mod.ts'))
fs.writeFileSync(path.join(dirs.config, '.claude.json'), JSON.stringify({ hasCompletedOnboarding: true,
  customApiKeyResponses: { approved: ['-ant-ask-probe-dummy'], rejected: [] },
  projects: { [dirs.project]: { hasTrustDialogAccepted: true } },
}))
const event = (kind, data = {}) => fs.appendFileSync(path.join(root, 'events.jsonl'), `${JSON.stringify({ at: new Date().toISOString(), kind, ...data })}\n`)
let waiter, blocked, answer, callStarted = false
const control = http.createServer(async (req, res) => {
  let body = ''
  for await (const chunk of req) body += chunk
  const data = body ? JSON.parse(body) : {}
  const send = (response, value) => { response.setHeader('content-type', 'application/json'); response.end(JSON.stringify(value)) }
  if (req.url === '/wait') {
    event('wait-connected')
    if (callStarted) send(res, { pending: true })
    else waiter = res
  } else if (req.url === '/block') {
    event('mcp-blocked')
    callStarted = true
    if (waiter) { send(waiter, { pending: true }); waiter = undefined }
    if (answer !== undefined) send(res, { answer })
    else blocked = res
  } else if (req.url === '/answer') {
    answer = data.answer
    event('answer-delivered', data)
    if (blocked) { send(blocked, { answer }); blocked = undefined }
    send(res, { ok: true })
  } else if (req.url === '/event') {
    event(data.kind ?? 'mod-event', data)
    if (data.kind?.endsWith('-ask-start') && flags.some(f => f.startsWith('--answer-delay='))) {
      setTimeout(() => console.log('\r\nANSWER_DELAY_ELAPSED\r'), Number(option('answer-delay', '3')) * 1000).unref()
    }
    send(res, { ok: true })
  } else { res.writeHead(404); res.end() }
})
await new Promise(resolve => control.listen(0, '127.0.0.1', resolve))
const controlUrl = `http://127.0.0.1:${control.address().port}`
const mcp = path.join(root, 'mcp.json')
fs.writeFileSync(mcp, JSON.stringify({ mcpServers: { probe: {
  command: process.execPath, args: [path.join(here, flags.includes('--inspect') ? 'question_surface_mcp.mjs' : 'ask_during_mcp_server.mjs'),
    flags.includes('--inspect') ? path.join(root, 'mcp-calls.jsonl') : controlUrl],
} } }))
const provider = await startFakeProvider({ log: line => {
  fs.appendFileSync(path.join(root, 'provider.log'), `${line}\n`)
} })
const env = {
  PATH: '/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin', HOME: dirs.home,
  CLAUDE_CONFIG_DIR: dirs.config, TMPDIR: dirs.tmp, TERM: 'xterm-256color', LANG: 'en_US.UTF-8',
  GIT_CEILING_DIRECTORIES: root,
  ANTHROPIC_BASE_URL: provider.url, ANTHROPIC_API_KEY: 'sk-ant-ask-probe-dummy',
  CLAUDE_CODE_ENABLE_FUNCTION_HOOKS: '1', DISABLE_TELEMETRY: '1', DISABLE_AUTOUPDATER: '1',
  CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: '1', ASK_PROBE_URL: controlUrl,
  ASK_PROBE_PLACEMENT: option('placement', 'outside'),
}
const args = ['--setting-sources=', '--settings', JSON.stringify({ autoUpdates: false,
  enabledPlugins: { 'claude-code-guide@claude-code-plugins': false, 'agent-sdk-dev@claude-code-plugins': false },
  permissions: { allow: ['mcp__probe__echo'] } }),
  '--strict-mcp-config', '--mcp-config', mcp, '--plugin-dir', dirs.plugin,
  '--model', 'claude-sonnet-4-5', '--debug-file', path.join(root, 'debug.log')]
const tui = flags.includes('--tui')
if (tui) {
  args.push('--ax-screen-reader')
  if (flags.includes('--auto-prompt')) args.push('MARK_MCP=echo')
}
else args.push('-p', '--verbose', '--output-format', 'stream-json', 'MARK_MCP=echo')
event('claude-start', { executable: '/opt/homebrew/bin/claude', tui, placement: env.ASK_PROBE_PLACEMENT })
console.log(`CASE_READY ${name}`)
const child = spawn('/opt/homebrew/bin/claude', args, { cwd: dirs.project, env, stdio: tui ? 'inherit' : ['ignore', 'pipe', 'pipe'] })
if (!tui) for (const [stream, file] of [[child.stdout, 'stdout.jsonl'], [child.stderr, 'stderr.txt']]) {
  stream.on('data', chunk => fs.appendFileSync(path.join(root, file), chunk))
}
const seen = new Set()
const save = () => {
  fs.writeFileSync(path.join(root, 'requests.json'), JSON.stringify(provider.requests, null, 2))
  for (const request of provider.requests) {
    for (const message of request.body?.messages ?? []) {
      for (const block of Array.isArray(message.content) ? message.content : []) {
        if (block.type === 'tool_result' && !seen.has(block.tool_use_id)) {
          seen.add(block.tool_use_id)
          event('provider-result', { content: block.content, is_error: block.is_error ?? false })
        }
      }
    }
  }
}
const poll = setInterval(save, 100)
const timer = setTimeout(() => child.kill('SIGTERM'), Number(option('timeout', '130000')))
let stopping = false
const stop = async signal => {
  if (stopping) return
  stopping = true
  clearInterval(poll); clearTimeout(timer)
  child.kill(signal)
  save()
  event('runner-stop', { signal })
  control.closeAllConnections()
  await Promise.all([provider.close(), new Promise(resolve => control.close(resolve))])
}
for (const sig of ['SIGTERM', 'SIGINT']) process.on(sig, () => { void stop(sig) })
const result = await new Promise((resolve, reject) => {
  child.on('error', reject)
  child.on('exit', (code, signal) => resolve({ code, signal }))
})
event('claude-exit', result)
await stop('SIGTERM')
fs.writeFileSync(path.join(root, 'exit.json'), JSON.stringify(result))
console.log(`EXIT ${JSON.stringify(result)}`)
process.exitCode = result.code ?? 1
