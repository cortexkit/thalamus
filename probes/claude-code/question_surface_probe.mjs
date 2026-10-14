// Measures Claude Code mod UI and MCP permissions using only a loopback fake provider.
// Run with --tui in a PTY; each case keeps its private config, declarations and evidence.
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { spawn } from 'node:child_process'
import { startFakeProvider } from './fake_provider.mjs'

const here = path.dirname(fileURLToPath(import.meta.url))
const [name, ...flags] = process.argv.slice(2)
if (!name || !/^[a-z0-9-]+$/.test(name)) throw new Error('Supply a unique lowercase case name')
const option = (key, fallback) => flags.find((f) => f.startsWith(`--${key}=`))?.slice(key.length + 3) ?? fallback
const root = path.join(here, '.question-surface-runtime', name)
if (fs.existsSync(root)) throw new Error(`Case already exists: ${root}`)
fs.mkdirSync(root, { recursive: true, mode: 0o700 })
const dirs = Object.fromEntries(['home', 'config', 'project', 'tmp', 'plugin'].map((key) => [key, path.join(root, key)]))
for (const dir of Object.values(dirs)) fs.mkdirSync(dir, { mode: 0o700 })
for (const dir of ['.claude-plugin', 'hooks']) fs.mkdirSync(path.join(dirs.plugin, dir))
fs.writeFileSync(path.join(dirs.plugin, '.claude-plugin/plugin.json'), JSON.stringify({ name: 'question-surface', version: '1.0.0' }))
fs.writeFileSync(path.join(dirs.plugin, 'hooks/hooks.json'), JSON.stringify({ modules: ['./mod.ts'] }))
fs.copyFileSync(path.join(here, 'question_surface_mod.ts'), path.join(dirs.plugin, 'hooks/mod.ts'))
fs.writeFileSync(path.join(dirs.config, '.claude.json'), JSON.stringify({ hasCompletedOnboarding: true }))
const mcp = path.join(root, 'mcp.json')
fs.writeFileSync(mcp, JSON.stringify({ mcpServers: { probe: {
  command: process.execPath, args: [path.join(here, 'question_surface_mcp.mjs'), path.join(root, 'mcp-calls.jsonl')],
} } }))
let provider
const saveRequests = () => {
  if (provider) fs.writeFileSync(path.join(root, 'requests.json'), JSON.stringify(provider.requests, null, 2))
}
provider = await startFakeProvider({ log: (line) => {
  fs.appendFileSync(path.join(root, 'provider.log'), `${line}\n`)
  saveRequests()
} })
const env = {
  PATH: '/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin',
  HOME: dirs.home, CLAUDE_CONFIG_DIR: dirs.config, TMPDIR: dirs.tmp,
  TERM: 'xterm-256color', LANG: 'en_US.UTF-8',
  ANTHROPIC_BASE_URL: provider.url, ANTHROPIC_API_KEY: 'sk-ant-question-surface-dummy',
  CLAUDE_CODE_ENABLE_FUNCTION_HOOKS: '1', DISABLE_TELEMETRY: '1', DISABLE_AUTOUPDATER: '1',
  CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: '1',
  QUESTION_SURFACE_DECISION: option('decision', 'none'),
  QUESTION_SURFACE_UI: option('ui', 'none'),
}
const settings = {
  autoUpdates: false,
  enabledPlugins: { 'claude-code-guide@claude-code-plugins': false, 'agent-sdk-dev@claude-code-plugins': false },
  ...(flags.includes('--allow') ? { permissions: { allow: ['mcp__probe__echo'] } } : {}),
}
const args = [
  '--setting-sources=', '--settings', JSON.stringify(settings),
  '--strict-mcp-config', '--mcp-config', mcp, '--plugin-dir', dirs.plugin,
  '--model', 'claude-sonnet-4-5', '--permission-mode', option('permission-mode', 'default'),
  '--debug-file', path.join(root, 'debug.log'),
]
const tui = flags.includes('--tui')
const prompt = option('prompt', 'MARK_MCP=echo')
if (tui) {
  if (!flags.includes('--normal-tui')) args.push('--ax-screen-reader')
} else {
  args.push('-p', '--verbose', '--output-format', 'stream-json', prompt)
}
fs.writeFileSync(path.join(root, 'launch.json'), JSON.stringify({ executable: '/opt/homebrew/bin/claude', args, env, cwd: dirs.project }, null, 2))
console.log(`CASE ${name}\nEVIDENCE ${root}\nPROVIDER ${provider.url}`)
const child = spawn('/opt/homebrew/bin/claude', args, { cwd: dirs.project, env, stdio: tui ? 'inherit' : ['ignore', 'pipe', 'pipe'] })
if (!tui) {
  for (const [stream, file, output] of [[child.stdout, 'stdout.jsonl', process.stdout], [child.stderr, 'stderr.txt', process.stderr]]) {
    stream.on('data', (chunk) => { fs.appendFileSync(path.join(root, file), chunk); output.write(chunk) })
  }
}
const timeout = setTimeout(() => child.kill('SIGTERM'), Number(option('timeout', '120000')))
const result = await new Promise((resolve, reject) => {
  child.on('error', reject)
  child.on('exit', (code, signal) => resolve({ code, signal }))
})
clearTimeout(timeout)
saveRequests()
fs.writeFileSync(path.join(root, 'exit.json'), JSON.stringify(result))
await provider.close()
console.log(`EXIT ${JSON.stringify(result)}`)
process.exitCode = result.code ?? 1
