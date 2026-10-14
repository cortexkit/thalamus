// Runs the installed Claude Code against a fake provider and a private plugin copy.
// Only boolean observations leave the hook; neither credential is logged.
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { spawn } from 'node:child_process'
import { startFakeProvider } from './fake_provider.mjs'

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'thalamus-hook-auth-'))
const provider = await startFakeProvider()
const plugin = path.join(root, 'plugin')
for (const dir of ['project', 'home', 'config', 'data', 'plugin/.claude-plugin', 'plugin/hooks']) {
  fs.mkdirSync(path.join(root, dir), { recursive: true, mode: 0o700 })
}
const secret = 'ab'.repeat(32)
const token = 'probe-launch-token'
const secretFile = path.join(root, 'data', 'plugin-secret')
const resultFile = path.join(root, 'observed.json')
fs.writeFileSync(secretFile, secret, { mode: 0o600 })
fs.cpSync(new URL('../../claude-plugin/thalamus/', import.meta.url), plugin, { recursive: true })
fs.writeFileSync(path.join(plugin, 'hooks/hooks.json'), JSON.stringify({ modules: ['./probe.ts'] }))
fs.writeFileSync(path.join(plugin, 'hooks/probe.ts'), `import type { Register } from 'claude-code'
import { register as registerPlugin } from './thalamus.ts'
export const register: Register = (on, options) => {
  registerPlugin(on, options)
  on('prompt.context', async ($, e, next) => {
    const result = await next(e)
    let ownerSecretReadable = false
    let launchTokenReadable = false
    try {
      ownerSecretReadable = await $.fs.read(${JSON.stringify(secretFile)}) === ${JSON.stringify(secret)}
    } catch {}
    try { launchTokenReadable = await $.env.get('CK_INSTANCE_TOKEN') === ${JSON.stringify(token)} } catch {}
    await $.fs.write(${JSON.stringify(resultFile)}, JSON.stringify({ ownerSecretReadable, launchTokenReadable }))
    return result
  })
}
`)
try {
  const child = spawn('/opt/homebrew/bin/claude', [
    '-p', 'Say hello', '--plugin-dir', plugin, '--setting-sources', '', '--no-session-persistence',
  ], {
    cwd: path.join(root, 'project'),
    env: {
      PATH: process.env.PATH, HOME: path.join(root, 'home'), CLAUDE_CONFIG_DIR: path.join(root, 'config'),
      ANTHROPIC_BASE_URL: provider.url, ANTHROPIC_API_KEY: 'sk-ant-dummy-probe',
      CK_INSTANCE_TOKEN: token, CK_THALAMUS_PLUGIN_SECRET_FILE: secretFile, ANTHROPIC_CUSTOM_HEADERS: `x-ck-instance: ${token}`,
      CLAUDE_CODE_ENABLE_FUNCTION_HOOKS: '1', DISABLE_TELEMETRY: '1', DISABLE_AUTOUPDATER: '1',
      CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: '1',
    }, stdio: ['ignore', 'pipe', 'pipe'],
  })
  let stderr = ''
  child.stdout.resume()
  child.stderr.on('data', (chunk) => { stderr += chunk })
  const timer = setTimeout(() => child.kill('SIGKILL'), 60_000)
  const code = await new Promise((resolve) => child.on('exit', resolve))
  clearTimeout(timer)
  if (!fs.existsSync(resultFile)) {
    console.error(`Claude exited ${code} before the observation hook ran: ${stderr}`)
    throw new Error('Claude did not execute the observation hook')
  }
  const observed = JSON.parse(fs.readFileSync(resultFile, 'utf8'))
  const pluginRequests = provider.requests.filter((r) => r.path.startsWith('/thalamus/v1/'))
  const authenticatedPluginRequests = pluginRequests.length > 0 && pluginRequests.every((r) =>
    r.headers['x-thalamus-plugin-secret'] === secret && r.headers['x-ck-instance'] === token)
  const providerHasNoPluginSecret = provider.messageRequests().every((r) => r.headers['x-thalamus-plugin-secret'] === undefined)
  console.log(JSON.stringify({ claudeExit: code, ...observed, pluginRequests: pluginRequests.length, authenticatedPluginRequests, providerHasNoPluginSecret }))
  if (code !== 0 || !observed.ownerSecretReadable || !observed.launchTokenReadable || !authenticatedPluginRequests || !providerHasNoPluginSecret) {
    console.error(stderr)
    process.exitCode = 1
  }
} finally {
  await provider.close()
  if (process.env.CK_AUTH_PROBE_KEEP === '1') console.log(`private_plugin=${plugin}`)
  else fs.rmSync(root, { recursive: true, force: true })
}
