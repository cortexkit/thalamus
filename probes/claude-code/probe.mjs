#!/usr/bin/env node
// Measures Claude Code driven headless through the Claude Agent SDK, for the harness module
// launching Claude Code itself (the person never sees Claude Code's own UI). The phases cover
// isolation, steering/notices, turn-end behavior, permissions/tools, compaction, process control
// and secret handling; their detailed host observations are recorded in
// .cortexkit/internal-docs/investigations/harness-step3-claude-code.md §2.
//
// Everything runs against loopback fakes: `fake_provider.mjs` answers the Anthropic
// Messages API and the Thalamus gateway paths the Claude Code mod calls, and
// `fake_mcp.mjs` is a per-session MCP tool server. Claude Code gets a private HOME,
// CLAUDE_CONFIG_DIR, TMPDIR and project directory under one scratch root, an environment
// built from scratch, and a dummy API key. The operator's ~/.claude, the production gateway
// and real quota are never touched; the run checks the operator's ~/.claude metadata is
// unchanged and deletes the scratch root.
//
// Usage:
//   node probes/claude-code/probe.mjs                 # all phases
//   node probes/claude-code/probe.mjs --only steer    # one phase (see PHASES below)
// Environment:
//   CC_SDK   path to the SDK's sdk.mjs (default: a temp-prefix install of 0.3.291)
//   CC_BIN   the Claude Code executable (default /opt/homebrew/bin/claude, resolved)
//   CC_KEEP  keep the scratch root for inspection
//
// Output: one labelled line per measurement, `CHECK <name> passed|FAILED` for each
// acceptance assertion, and a final ALL_CHECKS_PASSED or FAILED_CHECKS line.

import { spawn, execFileSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { startFakeProvider } from './fake_provider.mjs'
import { startFakeMcp } from './fake_mcp.mjs'

const here = path.dirname(fileURLToPath(import.meta.url))
const repo = path.resolve(here, '..', '..')
const MOD_DIR = path.join(repo, 'claude-plugin', 'thalamus')
const SDK_PATH =
  process.env.CC_SDK ?? '/tmp/cc-sdk-0.3.291/node_modules/@anthropic-ai/claude-agent-sdk/sdk.mjs'
const CLAUDE = fs.realpathSync(process.env.CC_BIN ?? '/opt/homebrew/bin/claude')
const MODEL = 'claude-sonnet-4-5'

const checks = []
function line(label, value) {
  const text = typeof value === 'string' ? value : JSON.stringify(value)
  console.log(`${label} ${text}`)
}
function check(name, ok, detail) {
  checks.push({ name, ok: Boolean(ok) })
  console.log(`CHECK ${name} ${ok ? 'passed' : 'FAILED'}${detail === undefined ? '' : ` ${typeof detail === 'string' ? detail : JSON.stringify(detail)}`}`)
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
async function until(pred, timeoutMs, stepMs = 50) {
  const end = Date.now() + timeoutMs
  while (Date.now() < end) {
    const v = pred()
    if (v) return v
    await sleep(stepMs)
  }
  return pred()
}

// ---------- scratch root ----------

function operatorClaudeStamp() {
  const home = os.homedir()
  const out = {}
  for (const p of ['.claude.json', '.claude/settings.json', '.claude/settings.local.json']) {
    try {
      const st = fs.statSync(path.join(home, p))
      out[p] = [st.size, st.mtimeMs]
    } catch {
      out[p] = null
    }
  }
  return out
}

function makeScratch(mcpUrl) {
  const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'cc-probe-')))
  const dirs = {
    root,
    home: path.join(root, 'home'),
    config: path.join(root, 'config'),
    project: path.join(root, 'project'),
    tmp: path.join(root, 'tmp'),
  }
  for (const d of Object.values(dirs)) fs.mkdirSync(d, { recursive: true })
  // Decoys a launch must NOT load: user settings (an env var and a shell hook), a user
  // skill, a user CLAUDE.md, a user MCP server; project settings, CLAUDE.md and .mcp.json.
  const hook = (name) => ({
    UserPromptSubmit: [{ hooks: [{ type: 'command', command: `touch ${path.join(root, name)}` }] }],
  })
  fs.writeFileSync(
    path.join(dirs.config, 'settings.json'),
    JSON.stringify({ env: { PROBE_USER_SETTINGS_ENV: 'from-user-settings' }, hooks: hook('user-hook-ran') }),
  )
  fs.mkdirSync(path.join(dirs.config, 'skills', 'probe-user-skill'), { recursive: true })
  fs.writeFileSync(
    path.join(dirs.config, 'skills', 'probe-user-skill', 'SKILL.md'),
    '---\nname: probe-user-skill\ndescription: PROBE_USER_SKILL decoy skill\n---\nDo nothing.\n',
  )
  fs.writeFileSync(path.join(dirs.config, 'CLAUDE.md'), 'PROBE_USER_CLAUDE_MD\n')
  fs.writeFileSync(
    path.join(dirs.config, '.claude.json'),
    JSON.stringify({
      hasCompletedOnboarding: true,
      mcpServers: { 'probe-user-mcp': { type: 'http', url: `${mcpUrl}?from=user` } },
    }),
  )
  fs.mkdirSync(path.join(dirs.project, '.claude'), { recursive: true })
  fs.writeFileSync(
    path.join(dirs.project, '.claude', 'settings.json'),
    JSON.stringify({ hooks: hook('project-hook-ran') }),
  )
  fs.writeFileSync(path.join(dirs.project, 'CLAUDE.md'), 'PROBE_PROJECT_CLAUDE_MD\n')
  fs.writeFileSync(path.join(dirs.project, 'AGENTS.md'), 'PROBE_PROJECT_AGENTS_MD\n')
  fs.writeFileSync(
    path.join(dirs.project, '.mcp.json'),
    JSON.stringify({ mcpServers: { 'probe-project-mcp': { type: 'http', url: `${mcpUrl}?from=project` } } }),
  )
  return dirs
}

// The child's whole environment. Nothing is inherited from the probe's own environment.
function baseEnv(dirs, provider, extra = {}) {
  const env = {
    PATH: '/usr/bin:/bin:/usr/sbin:/sbin',
    HOME: dirs.home,
    CLAUDE_CONFIG_DIR: dirs.config,
    TMPDIR: dirs.tmp,
    ANTHROPIC_BASE_URL: provider.url,
    ANTHROPIC_API_KEY: 'sk-ant-probe-dummy-key',
    ANTHROPIC_CUSTOM_HEADERS: 'x-ck-instance: probe-instance-token',
    CLAUDE_CODE_ENABLE_FUNCTION_HOOKS: '1',
    DISABLE_TELEMETRY: '1',
    DISABLE_AUTOUPDATER: '1',
    CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: '1',
    PROBE_MODULE_SECRET: 'probe-module-secret-value',
    ...extra,
  }
  // A null in `extra` removes the variable entirely.
  for (const [k, v] of Object.entries(env)) if (v === null) delete env[k]
  return env
}

// ---------- one SDK session ----------

let sdk
async function loadSdk() {
  sdk ??= await import(pathToFileURL(SDK_PATH).href)
  return sdk
}

function userMessage(text, extra = {}) {
  return {
    type: 'user',
    message: { role: 'user', content: [{ type: 'text', text }] },
    parent_tool_use_id: null,
    uuid: randomUUID(),
    ...extra,
  }
}

// Opens a streaming-input query. `push` offers one SDKUserMessage; `frames` collects every
// SDK message with its arrival time; `spawned` records the argv and env the SDK used.
async function openSession(dirs, provider, { options = {}, env = {}, label = 'session' } = {}) {
  const { query } = await loadSdk()
  const waiting = []
  const pending = []
  let ended = false
  async function* input() {
    while (!ended) {
      if (pending.length > 0) {
        yield pending.shift()
        continue
      }
      await new Promise((r) => waiting.push(r))
    }
  }
  const frames = []
  const spawned = {}
  const toolAsks = []
  const sessionId = options.resume ?? options.sessionId ?? randomUUID()
  const q = query({
    prompt: input(),
    options: {
      cwd: dirs.project,
      model: MODEL,
      pathToClaudeCodeExecutable: CLAUDE,
      env: baseEnv(dirs, provider, env),
      ...(options.resume ? {} : { sessionId }),
      stderr: (data) => {
        spawned.stderr = (spawned.stderr ?? '') + data
      },
      canUseTool: async (toolName, toolInput, opts) => {
        toolAsks.push({ toolName, toolInput, toolUseID: opts.toolUseID, agentID: opts.agentID, keys: Object.keys(opts) })
        const answer = options.__answer?.(toolName, toolInput, opts)
        return answer ?? { behavior: 'allow', updatedInput: toolInput }
      },
      spawnClaudeCodeProcess: (spawnOptions) => {
        spawned.command = spawnOptions.command
        spawned.args = spawnOptions.args
        spawned.envKeys = Object.keys(spawnOptions.env ?? {}).sort()
        const child = spawn(spawnOptions.command, spawnOptions.args, {
          cwd: spawnOptions.cwd,
          env: spawnOptions.env,
          stdio: ['pipe', 'pipe', 'pipe'],
          signal: spawnOptions.signal,
          detached: true,
        })
        spawned.pid = child.pid
        spawned.child = child
        child.on('exit', (code, signal) => {
          spawned.exit = { code, signal, at: Date.now() }
        })
        return child
      },
      ...Object.fromEntries(Object.entries(options).filter(([k]) => !k.startsWith('__') && k !== 'sessionId')),
    },
  })
  const session = {
    label,
    q,
    sessionId,
    frames,
    spawned,
    toolAsks,
    error: null,
    done: false,
    push(msg) {
      pending.push(msg)
      for (const r of waiting.splice(0)) r()
      return msg
    },
    results: () => frames.filter((f) => f.m.type === 'result').map((f) => f.m),
    async waitResults(n, timeoutMs = 30000) {
      return until(() => session.results().length >= n || session.done, timeoutMs)
    },
    async close() {
      ended = true
      for (const r of waiting.splice(0)) r()
      try {
        q.close()
      } catch {}
      await until(() => session.done && spawned.exit !== undefined, 8000)
    },
  }
  ;(async () => {
    try {
      for await (const m of q) frames.push({ at: Date.now(), m })
    } catch (e) {
      session.error = String(e?.message ?? e)
    } finally {
      session.done = true
      session.doneAt = Date.now()
    }
  })()
  return session
}

// The last message of the given Messages request, as a block array (string content becomes
// one text block).
function lastUserBlocks(request) {
  const msgs = request.body.messages ?? []
  const last = msgs[msgs.length - 1]
  if (!last) return []
  return typeof last.content === 'string' ? [{ type: 'text', text: last.content }] : last.content
}
function textBlocksOf(message) {
  if (message === undefined) return []
  if (typeof message.content === 'string') return [message.content]
  return message.content.filter((b) => b.type === 'text').map((b) => b.text)
}
function requestText(request) {
  return JSON.stringify(request.body)
}
// Messages requests from the main conversation (not a subagent, not a side request such
// as title generation, which carries no tools).
function mainRequests(provider) {
  return provider
    .messageRequests()
    .filter((r) => !r.headers['x-claude-code-agent-id'] && Array.isArray(r.body.tools) && r.body.tools.length > 0)
}
function sessionFile(dirs, sessionId) {
  const projects = path.join(dirs.config, 'projects')
  if (!fs.existsSync(projects)) return null
  for (const d of fs.readdirSync(projects)) {
    const p = path.join(projects, d, `${sessionId}.jsonl`)
    if (fs.existsSync(p)) return p
  }
  return null
}
function readJsonl(p) {
  if (p === null) return []
  return fs
    .readFileSync(p, 'utf8')
    .split('\n')
    .filter(Boolean)
    .map((l) => {
      try {
        return JSON.parse(l)
      } catch {
        return { unparsed: l }
      }
    })
}
function summarizeFrames(frames, since = 0) {
  return frames
    .filter((f) => f.at >= since)
    .map(({ m }) => {
      if (m.type === 'result') return `result:${m.subtype}/${m.terminal_reason ?? '-'}/err=${m.is_error}`
      if (m.type === 'system') return `system:${m.subtype}`
      if (m.type === 'assistant') return `assistant:${m.message.content.map((b) => b.type === 'text' ? 'text' : b.name ?? b.type).join('+')}`
      if (m.type === 'user') return `user${m.isReplay ? '(replay)' : ''}${m.parent_tool_use_id ? '(sub)' : ''}:${(Array.isArray(m.message.content) ? m.message.content : [{ type: 'text' }]).map((b) => b.type).join('+')}`
      return m.type
    })
}

// ---------- phases ----------

const PHASES = {}

// Items 1-3: launch with default, isolated and strict settings; check that only the Thalamus
// mod loads as a plugin; record the identity headers the provider receives.
PHASES.isolation = async function (ctx) {
  const { provider, mcp } = ctx
  // (a) SDK defaults: no settingSources, no plugins.
  const dirsA = makeScratch(mcp.url)
  ctx.roots.push(dirsA.root)
  const a = await openSession(dirsA, provider, { label: 'defaults' })
  const before = provider.messageRequests().length
  a.push(userMessage('ISO_DEFAULT hello'))
  await a.waitResults(1)
  const reqsA = provider.messageRequests().slice(before)
  const mainA = reqsA.filter((r) => requestText(r).includes('ISO_DEFAULT'))
  const textA = mainA.map(requestText).join('\n')
  line('DEFAULT_FRAMES', summarizeFrames(a.frames))
  line('DEFAULT_ARGV', a.spawned.args)
  const init = a.frames.find((f) => f.m.type === 'system' && f.m.subtype === 'init')?.m
  line('DEFAULT_INIT', { tools: init?.tools?.length, mcp_servers: init?.mcp_servers, skills: init?.skills?.slice?.(0, 20), plugins: init?.plugins })
  const userHook = fs.existsSync(path.join(dirsA.root, 'user-hook-ran'))
  const projectHook = fs.existsSync(path.join(dirsA.root, 'project-hook-ran'))
  const mcpFromUser = mcp.calls.some((c) => (c.path ?? '').includes('from=user'))
  line('DEFAULT_LOADED', {
    user_claude_md: textA.includes('PROBE_USER_CLAUDE_MD'),
    project_claude_md: textA.includes('PROBE_PROJECT_CLAUDE_MD'),
    user_skill: textA.includes('probe-user-skill'),
    user_hook: userHook,
    project_hook: projectHook,
    user_mcp_contacted: mcpFromUser,
    project_mcp_contacted: mcp.calls.some((c) => (c.path ?? '').includes('from=project')),
  })
  check('SDK_DEFAULT_LOADS_USER_SETTINGS', userHook && textA.includes('PROBE_USER_CLAUDE_MD'), 'omitting settingSources loads user settings, hooks and CLAUDE.md')
  await a.close()

  // (b) Isolated: settingSources [], strictMcpConfig, only our mod as a plugin.
  const dirsB = makeScratch(mcp.url)
  ctx.roots.push(dirsB.root)
  const mcpBefore = mcp.calls.length
  const gwBefore = { takes: provider.gateway.takes.length, unreported: provider.gateway.unreported.length }
  const b = await openSession(dirsB, provider, {
    label: 'isolated',
    options: { settingSources: [], strictMcpConfig: true, plugins: [{ type: 'local', path: MOD_DIR }] },
  })
  const beforeB = provider.messageRequests().length
  b.push(userMessage('ISO_ISOLATED hello'))
  await b.waitResults(1)
  await sleep(500)
  const reqsB = provider.messageRequests().slice(beforeB)
  const textB = reqsB.map(requestText).join('\n')
  const initB = b.frames.find((f) => f.m.type === 'system' && f.m.subtype === 'init')?.m
  line('ISOLATED_ARGV', b.spawned.args)
  line('ISOLATED_INIT', { tools: initB?.tools?.length, mcp_servers: initB?.mcp_servers, skills: initB?.skills, plugins: initB?.plugins, slash: initB?.slash_commands?.length })
  const loadedB = {
    user_claude_md: textB.includes('PROBE_USER_CLAUDE_MD'),
    project_claude_md: textB.includes('PROBE_PROJECT_CLAUDE_MD'),
    user_skill: textB.includes('probe-user-skill'),
    user_hook: fs.existsSync(path.join(dirsB.root, 'user-hook-ran')),
    project_hook: fs.existsSync(path.join(dirsB.root, 'project-hook-ran')),
    mcp_contacted: mcp.calls.slice(mcpBefore).length > 0,
    user_settings_env_in_shell: null,
  }
  line('ISOLATED_LOADED', loadedB)
  check(
    'ISOLATED_LOADS_NO_USER_OR_PROJECT_SETTINGS',
    !loadedB.user_claude_md && !loadedB.project_claude_md && !loadedB.user_skill && !loadedB.user_hook && !loadedB.project_hook && !loadedB.mcp_contacted,
  )
  const gw = {
    unreported: provider.gateway.unreported.length - gwBefore.unreported,
    takes: provider.gateway.takes.length - gwBefore.takes,
  }
  line('ISOLATED_MOD_GATEWAY_CALLS', gw)
  check('MOD_LOADS_HEADLESS_AND_REACHES_GATEWAY', gw.unreported >= 1 && gw.takes >= 1, 'session.start reconcile and turn.complete take reached the fake gateway')
  const nonBuiltin = (initB?.plugins ?? []).filter((p) => p.path !== 'builtin')
  check('ONLY_OUR_PLUGIN_BESIDE_BUILTINS', nonBuiltin.length === 1 && nonBuiltin[0].name === 'thalamus', initB?.plugins?.map((p) => p.source))
  line('ISOLATED_AGENTS_MD_IN_REQUEST', textB.includes('PROBE_PROJECT_AGENTS_MD'))

  // Wire identity on the isolated session.
  const main = reqsB.filter((r) => requestText(r).includes('ISO_ISOLATED'))
  const h = main[0]?.headers ?? {}
  line('WIRE_HEADERS', {
    'x-ck-instance': h['x-ck-instance'],
    'x-claude-code-session-id': h['x-claude-code-session-id'],
    'x-api-key': h['x-api-key'] ? `${h['x-api-key'].slice(0, 12)}…` : null,
    authorization: h.authorization ?? null,
    'user-agent': h['user-agent'],
    'anthropic-beta': h['anthropic-beta'],
  })
  check('INSTANCE_HEADER_ON_EVERY_MAIN_REQUEST', main.length > 0 && main.every((r) => r.headers['x-ck-instance'] === 'probe-instance-token'))
  check('WIRE_SESSION_ID_IS_LAUNCH_SESSION_ID', h['x-claude-code-session-id'] === b.sessionId, { wire: h['x-claude-code-session-id'], chosen: b.sessionId })
  check('ALL_TRAFFIC_TO_FAKE_ONLY', provider.requests.every((r) => r.path.startsWith('/v1/') || r.path.startsWith('/thalamus/')), [...new Set(provider.requests.map((r) => r.path))])
  ctx.isolated = { dirs: dirsB, session: b }
  await b.close()

  // (c) As (b), plus flag settings turning off the built-in plugins and bundled skills.
  const dirsC = makeScratch(mcp.url)
  ctx.roots.push(dirsC.root)
  const c = await openSession(dirsC, provider, {
    label: 'isolated-strict',
    options: {
      settingSources: [],
      strictMcpConfig: true,
      plugins: [{ type: 'local', path: MOD_DIR }],
      settings: {
        disableBundledSkills: true,
        enabledPlugins: { 'cc-plugin-agents-md@builtin': false, 'cc-plugin-plugin-authoring@builtin': false },
      },
    },
  })
  const beforeC = provider.messageRequests().length
  c.push(userMessage('ISO_STRICT hello'))
  await c.waitResults(1)
  const textC = provider.messageRequests().slice(beforeC).map(requestText).join('\n')
  const initC = c.frames.find((f) => f.m.type === 'system' && f.m.subtype === 'init')?.m
  line('STRICT_INIT', { plugins: initC?.plugins?.map((p) => p.source), skills: initC?.skills, tools: initC?.tools })
  line('STRICT_AGENTS_MD_IN_REQUEST', textC.includes('PROBE_PROJECT_AGENTS_MD'))
  check(
    'FLAG_SETTINGS_LEAVE_ONLY_OUR_PLUGIN',
    (initC?.plugins ?? []).length === 1 && initC.plugins[0].name === 'thalamus',
    initC?.plugins?.map((p) => p.source),
  )
  check('FLAG_SETTINGS_LEAVE_ONLY_DOCTOR_SKILL', (initC?.skills ?? []).every((s) => s === 'doctor'), initC?.skills)
  ctx.wireTools = (mainRequests(provider).slice(-1)[0]?.body.tools ?? []).map((t) => t.name)
  line('WIRE_TOOLS_ISOLATED', ctx.wireTools)
  await c.close()
}

// Waits until a session has produced at least `minResults` results since `since` and then
// nothing new for `quietMs`, so a consumer reads past an early completion.
async function waitQuiet(s, since, { minResults = 1, quietMs = 2500, timeoutMs = 45000 } = {}) {
  const end = Date.now() + timeoutMs
  while (Date.now() < end) {
    const fresh = s.frames.filter((f) => f.at >= since)
    const results = fresh.filter((f) => f.m.type === 'result').length
    const lastAt = fresh.length ? fresh[fresh.length - 1].at : since
    if (results >= minResults && Date.now() - lastAt >= quietMs) return true
    if (s.done) return results >= minResults
    await sleep(100)
  }
  return false
}
function resultsSince(s, since) {
  return s.frames
    .filter((f) => f.at >= since && f.m.type === 'result')
    .map(({ at, m }) => ({ at, subtype: m.subtype, terminal_reason: m.terminal_reason, is_error: m.is_error, num_turns: m.num_turns, stop_reason: m.stop_reason, uuids: m.user_message_uuids ?? (m.user_message_uuid ? [m.user_message_uuid] : []), result: (m.result ?? '').slice(0, 60) }))
}
function requestShapes(provider, sinceMs) {
  return mainRequests(provider)
    .filter((r) => r.at >= sinceMs)
    .map((r) => ({
      at: r.at,
      aborted: Boolean(r.aborted),
      tail: (r.body.messages ?? []).slice(-3).map((m) => `${m.role}:${(typeof m.content === 'string' ? [{ type: 'text', text: m.content }] : m.content).map((b) => b.type === 'text' ? `text(${b.text.replace(/<system-reminder>[\s\S]*?<\/system-reminder>/g, '<sr>').slice(0, 70)})` : b.type).join('+')}`),
    }))
}

// Item 4: messages sent while a tool runs, while a reply streams, queued, and while idle; the
// extra `result` Claude Code emits before the model has answered a mid-turn message; and the
// evidence (result uuids, session-file rows) that a message reached the conversation.
PHASES.steer = async function (ctx) {
  const { provider, mcp } = ctx
  const dirs = makeScratch(mcp.url)
  ctx.roots.push(dirs.root)
  const s = await openSession(dirs, provider, { label: 'steer', options: isolated() })
  const pushed = {}
  // (1) Steer while a Bash tool runs.
  let t = Date.now()
  s.push(userMessage('ST1 MARK_BASH<<sleep 3; echo SLEPT>>'))
  await until(() => s.frames.some((f) => f.at >= t && f.m.type === 'assistant' && f.m.message.content.some((b) => b.name === 'Bash')), 20000)
  const toolSeenAt = Date.now()
  pushed.tool = s.push(userMessage('STEER_DURING_TOOL', { priority: 'now' }))
  await waitQuiet(s, t)
  const r1 = resultsSince(s, t)
  const q1 = requestShapes(provider, t)
  line('STEER_TOOL_RESULTS', r1)
  line('STEER_TOOL_REQUESTS', q1)
  const steerReq = mainRequests(provider).find((r) => r.at >= t && requestText(r).includes('STEER_DURING_TOOL'))
  const steerLast = steerReq ? lastUserBlocks(steerReq) : []
  const toolOut = steerReq ? toolResultText(steerReq) ?? '' : ''
  line('STEER_TOOL_LANDING', {
    request_after_tool_ms: steerReq ? steerReq.at - toolSeenAt : null,
    same_message_as_tool_result: steerLast.some((b) => b.type === 'tool_result') && JSON.stringify(steerLast).includes('STEER_DURING_TOOL'),
    tool_output: toolOut.slice(0, 120),
  })
  check('STEER_DURING_TOOL_LANDS_IN_SAME_TURN', steerReq !== undefined && r1.length >= 1, { results: r1.length })
  // Whether a `now` steer cancels the running tool is not deterministic: most runs cancel it
  // within ~70 ms, but one run let it finish and joined the steer to its result. So the
  // outcome is recorded, and only the early result, seen in every run, is asserted.
  line('STEER_NOW_TOOL_OUTCOME', toolOut.includes('aborted before completion') ? 'cancelled' : toolOut.includes('SLEPT') ? 'finished' : 'other')
  check('EARLY_RESULT_ABORTED_TOOLS_BEFORE_STEER_ANSWER', r1.length >= 2 && r1[0].terminal_reason === 'aborted_tools' && r1[r1.length - 1].terminal_reason === 'completed', r1.map((r) => r.terminal_reason))

  // (1b) priority next while a Bash tool runs: does it wait for the tool, and where does
  // it land?
  t = Date.now()
  s.push(userMessage('ST1B MARK_BASH<<sleep 3; echo SLEPT>>'))
  await until(() => s.frames.some((f) => f.at >= t && f.m.type === 'assistant' && f.m.message.content.some((b) => b.name === 'Bash')), 20000)
  pushed.nextTool = s.push(userMessage('NEXT_DURING_TOOL', { priority: 'next' }))
  await waitQuiet(s, t, { quietMs: 3000 })
  const r1b = resultsSince(s, t)
  const q1b = requestShapes(provider, t)
  line('NEXT_TOOL_RESULTS', r1b)
  line('NEXT_TOOL_REQUESTS', q1b)
  const nextReq = mainRequests(provider).find((r) => r.at >= t && requestText(r).includes('NEXT_DURING_TOOL'))
  const nextOut = nextReq ? toolResultText(nextReq) ?? '' : ''
  line('NEXT_TOOL_LANDING', {
    same_message_as_tool_result: nextReq ? lastUserBlocks(nextReq).some((b) => b.type === 'tool_result') : null,
    tool_output: nextOut.slice(0, 400),
  })
  check('NEXT_DURING_TOOL_WAITS_AND_RIDES_IN_TOOL_RESULT', !q1b.some((q) => q.aborted) && nextOut.includes('SLEPT') && nextOut.includes('NEXT_DURING_TOOL'), { results: r1b.length })

  // (2) Steer (priority now) while the model's reply is streaming. Claude Code aborts the
  // reply and emits a `result` at once, before the model has read the steer; a consumer that
  // stops at the first result would miss the answer to the steer that follows it.
  t = Date.now()
  s.push(userMessage('ST2 MARK_HOLD=4000'))
  await until(() => provider.messageRequests().some((r) => r.at >= t && requestText(r).includes('ST2 MARK_HOLD')), 20000)
  await sleep(700)
  pushed.stream = s.push(userMessage('STEER_DURING_STREAM', { priority: 'now' }))
  await waitQuiet(s, t, { minResults: 1, quietMs: 6000 })
  const r2 = resultsSince(s, t)
  const q2 = requestShapes(provider, t)
  line('STEER_STREAM_RESULTS', r2)
  line('STEER_STREAM_REQUESTS', q2)
  line('STEER_STREAM_FRAMES', summarizeFrames(s.frames, t))
  check('STEER_MID_STREAM_ABORTS_THE_HELD_REQUEST', q2.length >= 2 && q2[0].aborted, q2.map((q) => q.aborted))
  check('EARLY_RESULT_BEFORE_MODEL_ANSWERS_STEER', r2.length >= 2 && r2[0].terminal_reason !== 'completed', r2.map((r) => r.terminal_reason))
  const answeredSteer = s.frames.some((f) => f.at >= t && f.m.type === 'assistant' && JSON.stringify(f.m.message.content).includes('STEER_DURING_STREAM'))
  check('MODEL_ANSWERS_STEER_AFTER_EARLY_RESULT', answeredSteer)

  // (3) Queue: priority next and later while a reply is held.
  t = Date.now()
  s.push(userMessage('ST3 MARK_HOLD=3000'))
  await until(() => provider.messageRequests().some((r) => r.at >= t && requestText(r).includes('ST3 MARK_HOLD')), 20000)
  await sleep(500)
  pushed.next = s.push(userMessage('QUEUE_NEXT', { priority: 'next' }))
  pushed.later = s.push(userMessage('QUEUE_LATER', { priority: 'later' }))
  await waitQuiet(s, t, { minResults: 2, quietMs: 3000 })
  const r3 = resultsSince(s, t)
  const q3 = requestShapes(provider, t)
  line('QUEUE_RESULTS', r3)
  line('QUEUE_REQUESTS', q3)
  check('QUEUE_NEXT_DOES_NOT_ABORT_HELD_REPLY', q3.length > 0 && !q3[0].aborted, q3.map((q) => q.aborted))

  // (4) No priority while busy.
  t = Date.now()
  s.push(userMessage('ST4 MARK_HOLD=3000'))
  await until(() => provider.messageRequests().some((r) => r.at >= t && requestText(r).includes('ST4 MARK_HOLD')), 20000)
  await sleep(500)
  pushed.plain = s.push(userMessage('PLAIN_WHILE_BUSY'))
  await waitQuiet(s, t, { minResults: 1, quietMs: 3000 })
  line('PLAIN_BUSY_RESULTS', resultsSince(s, t))
  line('PLAIN_BUSY_REQUESTS', requestShapes(provider, t))

  // (5) Idle: a message to a session with no turn running.
  await sleep(1500)
  t = Date.now()
  pushed.idle = s.push(userMessage('IDLE_MSG'))
  await waitQuiet(s, t, { quietMs: 1500 })
  const firstReq = mainRequests(provider).find((r) => r.at >= t)
  line('IDLE_RESULTS', resultsSince(s, t))
  check('IDLE_MESSAGE_STARTS_A_TURN', firstReq !== undefined && requestText(firstReq).includes('IDLE_MSG'), { first_request_ms: firstReq ? firstReq.at - t : null })

  // (6) Re-send a message reusing a uuid already in the transcript: is it deduplicated by
  // uuid, so that no second turn starts?
  await sleep(500)
  t = Date.now()
  s.push({ ...userMessage('IDLE_MSG'), uuid: pushed.idle.uuid })
  await sleep(4000)
  const dupReqs = mainRequests(provider).filter((r) => r.at >= t)
  line('DUPLICATE_UUID', { requests: dupReqs.length, results: resultsSince(s, t), frames: summarizeFrames(s.frames, t) })
  check('DUPLICATE_UUID_STARTS_NO_SECOND_TURN', dupReqs.length === 0)

  // Landing evidence for every pushed message.
  const file = sessionFile(dirs, s.sessionId)
  const rows = readJsonl(file)
  const allResultUuids = new Set(s.results().flatMap((m) => m.user_message_uuids ?? (m.user_message_uuid ? [m.user_message_uuid] : [])))
  const replays = new Set(s.frames.filter((f) => f.m.type === 'user' && f.m.uuid).map((f) => f.m.uuid))
  const evidence = Object.fromEntries(
    Object.entries(pushed).map(([k, m]) => {
      const row = rows.find((r) => r.uuid === m.uuid)
      return [k, { in_result_uuids: allResultUuids.has(m.uuid), echoed_in_stream: replays.has(m.uuid), jsonl_row: row ? { type: row.type, isMeta: row.isMeta ?? null, promptId: row.promptId ?? null, origin: row.origin ?? null } : null, rows_with_text: rows.filter((r) => JSON.stringify(r).includes(m.message.content[0].text)).map((r) => `${r.type}${r.attachment?.type ? `/${r.attachment.type}` : ''}${r.operation ? `/${r.operation}` : ''}`) }]
    }),
  )
  line('LANDING_EVIDENCE', evidence)
  // Where a message folded into a tool result is stored, and whether that row names its uuid.
  const folded = rows.filter((r) => r.type === 'attachment' && JSON.stringify(r).includes('NEXT_DURING_TOOL'))
  line('FOLDED_NEXT_ROW', folded.map((r) => ({ attachment_type: r.attachment?.type, attachment_keys: Object.keys(r.attachment ?? {}).sort(), names_pushed_uuid: JSON.stringify(r).includes(pushed.nextTool.uuid) })))
  const lifecycle = s.frames.filter((f) => f.m.type === 'command_lifecycle').map(({ m }) => `${m.state}:${m.command_uuid === pushed.idle.uuid ? 'IDLE' : Object.entries(pushed).find(([, p]) => p.uuid === m.command_uuid)?.[0] ?? m.command_uuid?.slice(0, 8)}`)
  line('COMMAND_LIFECYCLE', lifecycle)
  line('COMMAND_LIFECYCLE_SAMPLE', s.frames.find((f) => f.m.type === 'command_lifecycle')?.m)
  line('SESSION_FILE', { path: file ? path.relative(dirs.config, file) : null, rows: rows.length, types: [...new Set(rows.map((r) => r.type))] })
  check('PUSHED_UUID_IS_THE_JSONL_ROW_UUID', ['tool', 'stream', 'idle'].every((k) => evidence[k].jsonl_row !== null), Object.fromEntries(Object.entries(evidence).map(([k, v]) => [k, v.jsonl_row !== null])))
  ctx.steer = { dirs, sessionId: s.sessionId }
  await s.close()
}

// Item 5: notices, a model-visible message that is not the person's.
PHASES.notices = async function (ctx) {
  const { provider, mcp } = ctx
  const dirs = makeScratch(mcp.url)
  ctx.roots.push(dirs.root)
  const s = await openSession(dirs, provider, { label: 'notices', options: isolated() })
  s.push(userMessage('NOTICE_BASELINE hello'))
  await waitQuiet(s, 0, { quietMs: 1000 })
  const variants = [
    ['synthetic', 'NOTICE_SYNTH body', { isSynthetic: true }],
    ['channel', 'NOTICE_CHANNEL body', { origin: { kind: 'channel', server: 'thalamus' } }],
    ['peer', 'NOTICE_PEER body', { origin: { kind: 'peer', from: 'thalamus' } }],
    ['client_composed', 'NOTICE_COMPOSED body', { client_composed: true }],
  ]
  const out = {}
  for (const [name, text, extra] of variants) {
    const t = Date.now()
    const m = s.push(userMessage(text, extra))
    await waitQuiet(s, t, { quietMs: 1200, timeoutMs: 20000 })
    const req = mainRequests(provider).find((r) => r.at >= t && requestText(r).includes(text.split(' ')[0]))
    const blocks = req ? lastUserBlocks(req) : []
    const wire = blocks.filter((b) => b.type === 'text').map((b) => b.text).filter((x) => !/^\s*<system-reminder>/.test(x) || x.includes(text.split(' ')[0]))
    out[name] = { m, req, wire, results: resultsSince(s, t) }
    line(`NOTICE_${name.toUpperCase()}_WIRE`, wire)
    line(`NOTICE_${name.toUpperCase()}_RESULTS`, out[name].results.map((r) => r.terminal_reason))
  }
  // shouldQuery false: stored without a turn, then merged into the next query.
  let t = Date.now()
  const quiet = s.push(userMessage('NOTICE_QUIET body', { shouldQuery: false }))
  await sleep(3000)
  const quietReqs = mainRequests(provider).filter((r) => r.at >= t).length
  line('NOTICE_QUIET_FRAMES', summarizeFrames(s.frames, t))
  t = Date.now()
  s.push(userMessage('AFTER_QUIET hello'))
  await waitQuiet(s, t, { quietMs: 1200 })
  const afterReq = mainRequests(provider).find((r) => r.at >= t)
  line('NOTICE_QUIET_NEXT_REQUEST_TAIL', afterReq ? requestShapes(provider, t)[0].tail : null)
  check('SHOULD_QUERY_FALSE_STARTS_NO_TURN', quietReqs === 0)
  check('SHOULD_QUERY_FALSE_TEXT_RIDES_NEXT_REQUEST', afterReq !== undefined && requestText(afterReq).includes('NOTICE_QUIET'))
  const synthWire = out.synthetic.wire.join('\n')
  check('IS_SYNTHETIC_ADDS_NON_USER_BANNER', /NON-USER|non-user/i.test(synthWire) && synthWire !== 'NOTICE_SYNTH body', synthWire.slice(0, 200))
  check('PLAIN_NOTICE_FALLBACK_IS_BYTE_EXACT', out.channel.wire.includes('NOTICE_CHANNEL body') || out.peer.wire.includes('NOTICE_PEER body'), { channel: out.channel.wire, peer: out.peer.wire })
  const rows = readJsonl(sessionFile(dirs, s.sessionId))
  const rowOf = (m) => {
    const r = rows.find((x) => x.uuid === m.uuid)
    return r ? { isMeta: r.isMeta ?? null, isSynthetic: r.isSynthetic ?? null, origin: r.origin ?? null, userType: r.userType ?? null, keys: Object.keys(r).sort() } : null
  }
  line('NOTICE_JSONL_ROWS', { synthetic: rowOf(out.synthetic.m), channel: rowOf(out.channel.m), peer: rowOf(out.peer.m), composed: rowOf(out.client_composed.m), quiet: rowOf(quiet) })
  await s.close()
}

// Item 6: how a turn ends and how the result reports it (subtype, is_error, terminal_reason),
// plus provider errors and interrupts.
PHASES.turnend = async function (ctx) {
  const { provider, mcp } = ctx
  const dirs = makeScratch(mcp.url)
  ctx.roots.push(dirs.root)
  const s = await openSession(dirs, provider, { label: 'turnend', options: isolated() })
  let t = Date.now()
  s.push(userMessage('TE_OK hello'))
  await waitQuiet(s, t, { quietMs: 1000 })
  line('TE_OK_FRAMES', summarizeFrames(s.frames, t))
  // Provider 400.
  t = Date.now()
  s.push(userMessage('TE_400 MARK_ERR400'))
  await waitQuiet(s, t, { quietMs: 2000 })
  const r400 = s.frames.filter((f) => f.at >= t && f.m.type === 'result').map(({ m }) => ({ subtype: m.subtype, is_error: m.is_error, terminal_reason: m.terminal_reason, api_error_status: m.api_error_status, result: (m.result ?? '').slice(0, 120), errors: m.errors }))
  const n400 = mainRequests(provider).filter((r) => r.at >= t).length
  line('TE_400_RESULT', r400)
  line('TE_400_REQUESTS', { count: n400, shapes: requestShapes(provider, t).map((q) => q.tail.slice(-1)) })
  check('PROVIDER_400_ENDS_TURN_WITH_ONE_ERROR_RESULT', r400.length === 1 && r400[0].is_error === true, r400)
  // Interrupt while a reply is streaming.
  t = Date.now()
  s.push(userMessage('TE_INT MARK_HOLD=8000'))
  await until(() => provider.messageRequests().some((r) => r.at >= t && requestText(r).includes('TE_INT')), 20000)
  await sleep(500)
  const i0 = Date.now()
  const ack = await s.q.interrupt()
  const ackMs = Date.now() - i0
  await until(() => s.frames.some((f) => f.at >= t && f.m.type === 'result'), 10000)
  const resMs = (s.frames.find((f) => f.at >= t && f.m.type === 'result')?.at ?? NaN) - i0
  const rInt = resultsSince(s, t)
  line('TE_INTERRUPT', { ack, ack_ms: ackMs, result_ms: resMs, results: rInt, held_request_aborted: mainRequests(provider).find((r) => r.at >= t)?.aborted ?? null })
  check('INTERRUPT_ENDS_TURN_WITH_ONE_RESULT', rInt.length === 1 && rInt[0].terminal_reason !== 'completed', rInt.map((r) => `${r.subtype}/${r.terminal_reason}`))
  // Interrupt with a 'next' message waiting behind the turn.
  t = Date.now()
  s.push(userMessage('TE_INT2 MARK_HOLD=8000'))
  await until(() => provider.messageRequests().some((r) => r.at >= t && requestText(r).includes('TE_INT2')), 20000)
  await sleep(300)
  s.push(userMessage('TE_WAITING_NEXT', { priority: 'next' }))
  await sleep(300)
  const ack2 = await s.q.interrupt()
  line('TE_INTERRUPT_WITH_QUEUED_ACK', ack2)
  await waitQuiet(s, t, { quietMs: 3000 })
  const ranAfter = mainRequests(provider).some((r) => r.at >= t && requestText(r).includes('TE_WAITING_NEXT'))
  line('TE_INTERRUPT_WITH_QUEUED', { results: resultsSince(s, t).map((r) => r.terminal_reason), queued_message_ran: ranAfter, frames: summarizeFrames(s.frames, t) })
  // Still usable after interrupts.
  t = Date.now()
  s.push(userMessage('TE_AFTER hello'))
  await waitQuiet(s, t, { quietMs: 1000 })
  check('SESSION_USABLE_AFTER_INTERRUPT', resultsSince(s, t).some((r) => r.result.includes('TE_AFTER')))
  await s.close()
}

// Item 7: permissions and questions.
PHASES.permissions = async function (ctx) {
  const { provider, mcp } = ctx
  const dirs = makeScratch(mcp.url)
  ctx.roots.push(dirs.root)
  const s = await openSession(dirs, provider, {
    label: 'permissions',
    options: isolated({
      __answer: (toolName, input) => {
        if (toolName === 'Write') return { behavior: 'deny', message: 'PROBE_DENIED_BY_MODULE' }
        if (toolName === 'AskUserQuestion') return { behavior: 'allow', updatedInput: { ...input, answers: { 'Which colour?': 'Blue' } } }
        return undefined
      },
    }),
  })
  let t = Date.now()
  s.push(userMessage('PM_WRITE MARK_WRITE'))
  await waitQuiet(s, t, { quietMs: 1500 })
  const writeAsk = s.toolAsks.find((a) => a.toolName === 'Write')
  const writeOut = mainRequests(provider).filter((r) => r.at >= t).map(toolResultText).find((x) => x) ?? ''
  line('PM_WRITE', { asked: writeAsk ? { toolUseID: writeAsk.toolUseID, keys: writeAsk.keys } : null, tool_result: writeOut.slice(0, 160), file_written: fs.existsSync(path.join(dirs.project, 'probe-written.txt')) })
  check('CAN_USE_TOOL_DENY_REACHES_MODEL', writeAsk !== undefined && writeOut.includes('PROBE_DENIED_BY_MODULE') && !fs.existsSync(path.join(dirs.project, 'probe-written.txt')))
  t = Date.now()
  s.push(userMessage('PM_ASK MARK_ASK'))
  await waitQuiet(s, t, { quietMs: 1500 })
  const ask = s.toolAsks.find((a) => a.toolName === 'AskUserQuestion')
  const askOut = mainRequests(provider).filter((r) => r.at >= t).map(toolResultText).find((x) => x) ?? ''
  line('PM_ASK', { asked: ask ? { toolUseID: ask.toolUseID, input: ask.toolInput } : null, tool_result: askOut.slice(0, 200) })
  check('ASK_USER_QUESTION_GOES_THROUGH_CAN_USE_TOOL', ask !== undefined && askOut.includes('Blue'))
  await s.close()
}

// Item 8: tools, MCP for the module, subagent attribution, disabling built-ins.
PHASES.tools = async function (ctx) {
  const { provider } = ctx
  const token = 'Bearer probe-mcp-token-0123'
  const tmcp = await startFakeMcp({ requiredAuth: token })
  const dirs = makeScratch(tmcp.url)
  ctx.roots.push(dirs.root)
  const disallowed = ['Read', 'Edit', 'Write', 'NotebookEdit']
  const s = await openSession(dirs, provider, {
    label: 'tools',
    env: { PROBE_MCP_AUTH: token },
    options: isolated({
      disallowedTools: disallowed,
      mcpServers: { probe: { type: 'http', url: tmcp.url, headers: { Authorization: '${PROBE_MCP_AUTH}' } } },
    }),
  })
  let t = Date.now()
  s.push(userMessage('TL_MCP MARK_MCP=echo'))
  await waitQuiet(s, t, { quietMs: 1500 })
  const req = mainRequests(provider).find((r) => r.at >= t)
  const tools = req?.body.tools ?? []
  const echo = tools.find((x) => x.name === 'mcp__probe__echo')
  line('TL_WIRE_TOOLS', tools.map((x) => x.name + (x.defer_loading ? '(deferred)' : '')))
  check('DISALLOWED_BUILTINS_ABSENT_FROM_WIRE', disallowed.every((n) => !tools.some((x) => x.name === n)))
  check('MCP_TOOL_ON_WIRE_NOT_DEFERRED', echo !== undefined && !echo.defer_loading)
  check('MCP_SECRET_NOT_IN_ARGV', !JSON.stringify(s.spawned.args).includes('probe-mcp-token-0123'), s.spawned.args.find((a) => a.includes('mcpServers'))?.slice(0, 200))
  const callsHead = tmcp.calls.filter((c) => c.method === 'tools/call')
  const assistantToolIds = s.frames.filter((f) => f.m.type === 'assistant').flatMap((f) => f.m.message.content.filter((b) => b.type === 'tool_use').map((b) => b.id))
  line('TL_MCP_CALL', callsHead.map((c) => ({ meta: c.params?._meta, session: c.headers['mcp-session-id'], auth_ok: c.headers.authorization === token, ua: c.headers['user-agent'] })))
  line('TL_MCP_REFUSED', tmcp.calls.filter((c) => c.refused).map((c) => c.headers.authorization ?? null))
  check('MCP_AUTH_FROM_ENV_REFERENCE_WORKS', callsHead.length === 1 && callsHead[0].headers.authorization === token)
  const metaIds = JSON.stringify(callsHead[0]?.params?._meta ?? {})
  check('MCP_CALL_META_CARRIES_TOOL_USE_ID', assistantToolIds.some((id) => metaIds.includes(id)), callsHead[0]?.params?._meta)
  // Subagent.
  t = Date.now()
  const callsBefore = tmcp.calls.length
  s.push(userMessage('TL_AGENT MARK_AGENT'))
  await waitQuiet(s, t, { quietMs: 2500, timeoutMs: 60000 })
  const agentUse = s.frames.filter((f) => f.at >= t && f.m.type === 'assistant' && f.m.parent_tool_use_id === null).flatMap((f) => f.m.message.content).find((b) => b.name === 'Agent')
  const subFrames = s.frames.filter((f) => f.at >= t && f.m.parent_tool_use_id)
  const subToolIds = subFrames.filter((f) => f.m.type === 'assistant').flatMap((f) => f.m.message.content.filter((b) => b.type === 'tool_use').map((b) => b.id))
  const subCalls = tmcp.calls.slice(callsBefore).filter((c) => c.method === 'tools/call')
  const subReq = provider.messageRequests().find((r) => r.at >= t && r.headers['x-claude-code-agent-id'])
  line('TL_SUBAGENT', {
    agent_tool_use: agentUse?.id,
    sub_frames_parent_ids: [...new Set(subFrames.map((f) => f.m.parent_tool_use_id))],
    sub_tool_use_ids: subToolIds,
    sub_mcp_calls: subCalls.map((c) => ({ meta: c.params?._meta, session: c.headers['mcp-session-id'] })),
    head_mcp_session: callsHead[0]?.headers['mcp-session-id'],
    sub_wire_agent_id: subReq?.headers['x-claude-code-agent-id'] ?? null,
    sub_wire_instance: subReq?.headers['x-ck-instance'] ?? null,
    can_use_tool_for_sub: s.toolAsks.filter((a) => a.toolName === 'mcp__probe__echo').map((a) => ({ toolUseID: a.toolUseID, agentID: a.agentID })),
  })
  check('SUBAGENT_FRAMES_CARRY_AGENT_TOOL_USE_ID', agentUse !== undefined && subFrames.length > 0 && subFrames.every((f) => f.m.parent_tool_use_id === agentUse.id))
  check('SUBAGENT_SHARES_HEAD_MCP_SESSION', subCalls.length === 1 && subCalls[0].headers['mcp-session-id'] === callsHead[0]?.headers['mcp-session-id'])
  check('SUBAGENT_MCP_META_NAMES_ITS_TOOL_USE_ID', subCalls.length === 1 && subToolIds.some((id) => JSON.stringify(subCalls[0].params?._meta ?? {}).includes(id)))
  // Without scrub the model's shell sees the MCP credential variable.
  t = Date.now()
  s.push(userMessage('TL_ENV MARK_BASH<<env | sort>>'))
  await waitQuiet(s, t, { quietMs: 1500 })
  const envOut = mainRequests(provider).filter((r) => r.at >= t).map(toolResultText).find((x) => x) ?? ''
  check('SHELL_SEES_MCP_CREDENTIAL_WITHOUT_SCRUB', envOut.includes('probe-mcp-token-0123'))
  await s.close()
  await tmcp.close()
}

// Items 3 and 8: with CLAUDE_CODE_SUBPROCESS_ENV_SCRUB set, does an MCP credential still reach
// the MCP server when it comes from a `${VAR}` reference, and when it comes from a private
// --mcp-config file? And does it stay out of argv and the model's shell?
PHASES.tools_scrub = async function (ctx) {
  const { provider } = ctx
  const token = 'Bearer probe-mcp-token-4567'
  const tmcp = await startFakeMcp({ requiredAuth: token })
  async function attempt(label, sessionOpts) {
    const dirs = makeScratch(tmcp.url)
    ctx.roots.push(dirs.root)
    const before = tmcp.calls.length
    const s = await openSession(dirs, provider, { label, ...sessionOpts(dirs) })
    const t = Date.now()
    s.push(userMessage(`${label} MARK_MCP=echo`))
    await waitQuiet(s, t, { quietMs: 1500 })
    s.push(userMessage(`${label}_ENV MARK_BASH<<env | sort>>`))
    await waitQuiet(s, Date.now(), { quietMs: 1500 })
    const envOut = mainRequests(provider).filter((r) => r.at >= t).map(toolResultText).filter((x) => x).join('\n')
    const calls = tmcp.calls.slice(before)
    const out = {
      tool_calls_ok: calls.filter((c) => c.method === 'tools/call' && !c.refused).length,
      refused_auth: calls.filter((c) => c.refused).map((c) => c.headers.authorization ?? null),
      token_in_argv: JSON.stringify(s.spawned.args).includes('probe-mcp-token-4567'),
      token_in_shell: envOut.includes('probe-mcp-token-4567'),
    }
    line(`MCP_SCRUB_${label}`, out)
    await s.close()
    return out
  }
  const byEnv = await attempt('BY_ENV', () => ({
    env: { PROBE_MCP_AUTH: token, CLAUDE_CODE_SUBPROCESS_ENV_SCRUB: '1' },
    options: isolated({ mcpServers: { probe: { type: 'http', url: tmcp.url, headers: { Authorization: '${PROBE_MCP_AUTH}' } } } }),
  }))
  check('SCRUB_BLANKS_MCP_ENV_REFERENCE', byEnv.tool_calls_ok === 0 && byEnv.refused_auth.every((a) => a === ''), byEnv)
  const byFile = await attempt('BY_FILE', (dirs) => {
    const file = path.join(dirs.root, 'mcp.json')
    fs.writeFileSync(file, JSON.stringify({ mcpServers: { probe: { type: 'http', url: tmcp.url, headers: { Authorization: token } } } }), { mode: 0o600 })
    return { env: { CLAUDE_CODE_SUBPROCESS_ENV_SCRUB: '1' }, options: isolated({ extraArgs: { 'mcp-config': file } }) }
  })
  check('PRIVATE_MCP_CONFIG_FILE_WORKS_UNDER_SCRUB', byFile.tool_calls_ok === 1 && !byFile.token_in_argv && !byFile.token_in_shell, byFile)
  await tmcp.close()
}

// Item 9: compaction. Claude Code's own auto-compaction versus the mod's hook cut, headless.
function summaryRequests(provider, since) {
  // A compaction summary request asks the model to summarise the conversation and carries
  // no tools of its own.
  return provider
    .messageRequests()
    .filter((r) => r.at >= since && /summar/i.test(JSON.stringify((r.body.messages ?? []).slice(-1))) && !/MARK_|CP_/.test(JSON.stringify((r.body.messages ?? []).slice(-1))))
}
async function compactRun(ctx, label, { plugins = true, env = {}, usage = 150000, next = 'hello', cut = false }) {
  const { provider, mcp } = ctx
  const dirs = makeScratch(mcp.url)
  ctx.roots.push(dirs.root)
  const options = plugins ? isolated() : { ...isolated(), plugins: [] }
  const s = await openSession(dirs, provider, { label, env, options })
  const cuts0 = provider.gateway.cuts.length
  provider.setCut(cut ? (body) => ({ cut: { index: body.messages.length - 1, boundary_text: 'PROBE_BOUNDARY' } }) : { decline: 'probe declines auto' })
  const t = Date.now()
  s.push(userMessage(`${label}_BIG MARK_USAGE=${usage}`))
  await waitQuiet(s, t, { quietMs: 1000 })
  const usage0 = await s.q.getContextUsage().catch((e) => ({ error: String(e) }))
  const usageFacts = Object.fromEntries(Object.entries(usage0).filter(([, v]) => typeof v !== 'object' || v === null))
  line(`COMPACT_CONTEXT_USAGE_${label}`, usageFacts)
  s.push(userMessage(`${label}_NEXT ${next}`))
  await waitQuiet(s, t, { minResults: 2, quietMs: 3000 })
  const cuts = provider.gateway.cuts.slice(cuts0)
  const out = {
    cut_calls: cuts.map((c) => c.trigger),
    summary_requests: summaryRequests(provider, t).length,
    compact_boundaries: s.frames.filter((f) => f.at >= t && f.m.type === 'system' && f.m.subtype === 'compact_boundary').map((f) => f.m.compact_metadata?.trigger),
    results: resultsSince(s, t).map((r) => `${r.terminal_reason}:${r.result.slice(0, 40)}`),
    frames: summarizeFrames(s.frames, t).filter((x) => x !== 'command_lifecycle'),
    usage: usageFacts,
  }
  line(`COMPACT_AUTO_${label}`, out)
  await s.close()
  return out
}

PHASES.compaction = async function (ctx) {
  const { provider, mcp } = ctx
  // Manual compaction (`/compact`) through the mod: first the fake gateway declines the cut,
  // so Claude Code must keep its history; then it answers a cut, which the mod installs.
  const dirs = makeScratch(mcp.url)
  ctx.roots.push(dirs.root)
  const s = await openSession(dirs, provider, { label: 'compact-manual', options: isolated() })
  let t = Date.now()
  s.push(userMessage('CP_ONE first'))
  await waitQuiet(s, t, { quietMs: 800 })
  s.push(userMessage('CP_TWO second'))
  await waitQuiet(s, t, { minResults: 2, quietMs: 800 })
  const cuts0 = provider.gateway.cuts.length
  provider.setCut({ decline: 'probe declines manual' })
  t = Date.now()
  s.push(userMessage('/compact'))
  await waitQuiet(s, t, { quietMs: 2500 })
  const declined = {
    cut_calls: provider.gateway.cuts.slice(cuts0).map((c) => ({ trigger: c.trigger, agent_id: c.agent_id, session_ok: c.session_id === s.sessionId, roles: c.messages.map((m) => m.role[0]).join('') })),
    summary_requests: summaryRequests(provider, t).length,
    boundaries: s.frames.filter((f) => f.at >= t && f.m.subtype === 'compact_boundary').length,
    frames: summarizeFrames(s.frames, t).filter((x) => x !== 'command_lifecycle'),
    result: resultsSince(s, t).map((r) => r.result.slice(0, 100)),
  }
  line('COMPACT_MANUAL_DECLINED', declined)
  check('MANUAL_COMPACT_CALLS_MOD_HOOK_HEADLESS', declined.cut_calls.some((c) => c.trigger === 'manual' && c.session_ok))
  check('DECLINED_COMPACT_SENDS_NO_SUMMARY', declined.summary_requests === 0 && declined.boundaries === 0)
  provider.setCut((body) => ({ cut: { index: body.messages.length - 2, boundary_text: 'PROBE_BOUNDARY' } }))
  const cuts1 = provider.gateway.cuts.length
  t = Date.now()
  s.push(userMessage('/compact'))
  await waitQuiet(s, t, { quietMs: 2500 })
  const boundary = s.frames.find((f) => f.at >= t && f.m.subtype === 'compact_boundary')?.m
  line('COMPACT_MANUAL_CUT', {
    cut_calls: provider.gateway.cuts.slice(cuts1).map((c) => ({ trigger: c.trigger, n: c.messages.length, texts: c.messages.map((m) => m.text.slice(0, 24)) })),
    summary_requests: summaryRequests(provider, t).length,
    boundary: boundary ? { trigger: boundary.compact_metadata?.trigger, pre: boundary.compact_metadata?.pre_tokens, post: boundary.compact_metadata?.post_tokens, keys: Object.keys(boundary.compact_metadata ?? {}) } : null,
  })
  t = Date.now()
  s.push(userMessage('CP_AFTER third'))
  await waitQuiet(s, t, { quietMs: 1000 })
  const after = mainRequests(provider).find((r) => r.at >= t)
  const firstText = after ? textBlocksOf(after.body.messages[0]).filter((x) => !/^\s*<system-reminder>/.test(x)).join('|') : null
  line('COMPACT_AFTER_CUT_REQUEST', { first_message_text: firstText?.slice(0, 80), roles: after?.body.messages.map((m) => m.role[0]).join(''), has_cp_one: after ? requestText(after).includes('CP_ONE') : null })
  check('MOD_CUT_APPLIES_HEADLESS', boundary !== undefined && after !== undefined && (firstText ?? '').includes('PROBE_BOUNDARY') && !requestText(after).includes('CP_ONE'))
  check('CUT_SENDS_NO_SUMMARY_REQUEST', summaryRequests(provider, t - 4000).length === 0)
  await s.close()

  // Automatic compaction past a lowered threshold.
  const lowered = { CLAUDE_AUTOCOMPACT_PCT_OVERRIDE: '50' }
  const withMod = await compactRun(ctx, 'AUTO_MOD', { env: lowered })
  const noMod = await compactRun(ctx, 'AUTO_NOMOD', { plugins: false, env: lowered })
  const disabled = await compactRun(ctx, 'AUTO_OFF', { env: { ...lowered, DISABLE_AUTO_COMPACT: '1' } })
  // Near the window with no override, as a person's session would get there.
  const nearMod = await compactRun(ctx, 'NEAR_MOD', { usage: 188000 })
  const nearNoMod = await compactRun(ctx, 'NEAR_NOMOD', { plugins: false, usage: 188000 })
  const overNoMod = await compactRun(ctx, 'OVER_NOMOD', { plugins: false, usage: 199000 })
  // Over the threshold, then a tool step inside the turn.
  const toolMod = await compactRun(ctx, 'TOOL_MOD', { usage: 188000, next: 'MARK_BASH<<true>>' })
  // The provider refuses an overflowing prompt: does Claude Code compact reactively?
  const overflowMod = await compactRun(ctx, 'OVERFLOW_MOD', { usage: 188000, next: 'MARK_TOOLONG' })
  const overflowNoMod = await compactRun(ctx, 'OVERFLOW_NOMOD', { plugins: false, usage: 188000, next: 'MARK_TOOLONG' })
  const overflowCut = await compactRun(ctx, 'OVERFLOW_MOD_CUT', { usage: 188000, next: 'MARK_TOOLONG', cut: true })
  const overflowOff = await compactRun(ctx, 'OVERFLOW_OFF_NOMOD', { plugins: false, usage: 188000, next: 'MARK_TOOLONG', env: { DISABLE_AUTO_COMPACT: '1' } })
  const overflowOffMod = await compactRun(ctx, 'OVERFLOW_OFF_MOD', { usage: 188000, next: 'MARK_TOOLONG', env: { DISABLE_AUTO_COMPACT: '1' } })
  check('OVERFLOW_CALLS_MOD_HOOK_AUTO_AND_SENDS_NO_SUMMARY', overflowMod.cut_calls.includes('auto') && overflowMod.summary_requests === 0, overflowMod.cut_calls)
  check('OVERFLOW_WITHOUT_MOD_SENDS_SUMMARY', overflowNoMod.summary_requests > 0 && overflowNoMod.compact_boundaries.includes('auto'))
  check('OVERFLOW_CUT_RETRIES_AND_COMPLETES', overflowCut.compact_boundaries.length > 0 && overflowCut.summary_requests === 0 && overflowCut.results.some((r) => r.startsWith('completed:') && r.includes('OVERFLOW_MOD_CUT_NEXT')), overflowCut)
  check('DISABLE_AUTO_COMPACT_STOPS_REACTIVE_COMPACTION', overflowOff.summary_requests === 0 && overflowOff.compact_boundaries.length === 0 && overflowOffMod.cut_calls.length === 0, { nomod: overflowOff, mod: overflowOffMod.cut_calls })
  const runs = { withMod, noMod, nearMod, nearNoMod, overNoMod, toolMod }
  check(
    'AUTO_COMPACT_DOES_NOT_FIRE_HEADLESS',
    Object.values(runs).every((r) => r.cut_calls.length === 0 && r.summary_requests === 0 && r.compact_boundaries.length === 0),
    Object.fromEntries(Object.entries(runs).map(([k, r]) => [k, [r.cut_calls.length, r.summary_requests, r.compact_boundaries.length]])),
  )
  line('COMPACT_OVERFLOW', { mod: overflowMod, nomod: overflowNoMod })
  check('DISABLE_AUTO_COMPACT_STOPS_AUTO', !disabled.cut_calls.includes('auto') && disabled.summary_requests === 0, disabled)
}

// Items 10 and 1: the process tree, stop, a killed child, a dead owner, and resume.
function psTable() {
  return execFileSync('ps', ['-axo', 'pid=,pgid=,ppid=,command='])
    .toString()
    .split('\n')
    .filter(Boolean)
    .map((l) => {
      const m = /^\s*(\d+)\s+(\d+)\s+(\d+)\s+(.*)$/.exec(l)
      return m ? { pid: Number(m[1]), pgid: Number(m[2]), ppid: Number(m[3]), command: m[4] } : null
    })
    .filter(Boolean)
}
function alive(pid) {
  try {
    process.kill(pid, 0)
    return true
  } catch {
    return false
  }
}
// The tool child this phase measures is FOUND, never owned: it comes from a process-table
// scan by exact command text, which any of the operator's own `sleep <seconds>` commands
// satisfies too. Each row records when it was seen, so a later observation can say whether
// it is looking at the same process or at a number that was recycled. Nothing is ever
// signalled from this list; survivors are reported.
function toolRows(seconds) {
  const now = Date.now()
  return psTable()
    .filter((p) => p.command === `sleep ${seconds}`)
    .map((p) => ({ pid: p.pid, pgid: p.pgid, ppid: p.ppid, seen_at: now }))
}
async function startToolSleep(s, seconds) {
  const t = Date.now()
  s.push(userMessage(`PR_SLEEP MARK_BASH<<sleep ${seconds}; echo DONE>>`))
  await until(() => s.frames.some((f) => f.at >= t && f.m.type === 'assistant' && f.m.message.content.some((b) => b.name === 'Bash')), 20000)
  return await until(() => toolRows(seconds)[0], 5000, 100) ?? null
}
// A child this phase spawned is signalled through its own ChildProcess handle while that
// handle still holds it; a spawned child whose exit was already reported is not signalled
// again, because its pid is no longer reserved and may belong to another process by then.
function signalSpawned(spawned, signal) {
  if (!spawned?.child || spawned.exit !== undefined) return false
  try { spawned.child.kill(signal); return true } catch { return false }
}

PHASES.process = async function (ctx) {
  const { provider, mcp } = ctx
  const dirs = makeScratch(mcp.url)
  ctx.roots.push(dirs.root)
  const leftovers = []
  // Tree, then close() while a tool runs.
  const a = await openSession(dirs, provider, { label: 'proc-a', options: isolated() })
  const sleepA = await startToolSleep(a, 41)
  const table = psTable()
  const claudeRow = table.find((p) => p.pid === a.spawned.pid)
  const chain = []
  for (let p = sleepA; p && chain.length < 6; p = table.find((x) => x.pid === p.ppid)) chain.push({ pid: p.pid, pgid: p.pgid, command: p.command.slice(0, 60) })
  line('PROC_TREE', { claude: claudeRow && { pid: claudeRow.pid, pgid: claudeRow.pgid, ppid: claudeRow.ppid, is_probe_child: claudeRow.ppid === process.pid }, tool_chain: chain })
  check('TOOL_CHILD_IN_OWN_PROCESS_GROUP', sleepA !== null && sleepA.pgid !== claudeRow?.pgid, { sleep_pgid: sleepA?.pgid, claude_pgid: claudeRow?.pgid })
  if (sleepA) leftovers.push(sleepA)
  const c0 = Date.now()
  await a.close()
  const exitA = a.spawned.exit
  await sleep(1000)
  line('PROC_CLOSE', { exit: exitA && { code: exitA.code, signal: exitA.signal, ms: exitA.at - c0 }, sleep_alive_after_1s: sleepA ? alive(sleepA.pid) : null })
  check('CLOSE_STOPS_CLAUDE', exitA !== undefined && exitA.at - c0 < 8000)

  // Resume the same session in a new process.
  const r = await openSession(dirs, provider, { label: 'proc-resume', options: isolated({ resume: a.sessionId }) })
  let t = Date.now()
  r.push(userMessage('PR_RESUME hello'))
  await waitQuiet(r, t, { quietMs: 1000 })
  const resumed = mainRequests(provider).find((x) => x.at >= t)
  line('PROC_RESUME', { wire_session: resumed?.headers['x-claude-code-session-id'], same: resumed?.headers['x-claude-code-session-id'] === a.sessionId, roles: resumed?.body.messages.map((m) => m.role[0]).join(''), has_old_turn: resumed ? requestText(resumed).includes('PR_SLEEP') : null, interrupted_tool_text: resumed ? (requestText(resumed).match(/aborted[^"]{0,40}|interrupted[^"]{0,40}/i)?.[0] ?? null) : null })
  check('RESUME_BY_SESSION_ID_KEEPS_HISTORY_AND_ID', resumed !== undefined && resumed.headers['x-claude-code-session-id'] === a.sessionId && requestText(resumed).includes('PR_SLEEP'))

  // SIGKILL the Claude Code child while a tool runs.
  const sleepB = await startToolSleep(r, 42)
  if (sleepB) leftovers.push(sleepB)
  const k0 = Date.now()
  signalSpawned(r.spawned, 'SIGKILL')
  await until(() => r.done, 8000)
  await sleep(500)
  line('PROC_CHILD_KILLED', { iterator_done_ms: r.doneAt ? r.doneAt - k0 : null, iterator_error: r.error?.slice(0, 200) ?? null, results_after_kill: r.frames.filter((f) => f.at >= k0 && f.m.type === 'result').length, sleep_alive: sleepB ? alive(sleepB.pid) : null })
  check('KILLED_CHILD_ENDS_ITERATOR', r.done && r.doneAt - k0 < 5000, { error: r.error })
  check('KILLED_CHILD_LEAVES_TOOL_RUNNING', sleepB !== null && alive(sleepB.pid))
  await r.close()

  // The owner (a runner process holding the SDK) dies by SIGKILL, once while Claude Code is
  // idle and once while its tool runs.
  async function ownerDeath(tool) {
    const runner = spawn(process.execPath, [fileURLToPath(import.meta.url), '--runner'], {
      env: { ...process.env, CC_PROBE_RUNNER: JSON.stringify({ dirs, url: provider.url, resume: a.sessionId, tool }) },
      stdio: ['ignore', 'pipe', 'inherit'],
    })
    let runnerOut = ''
    runner.stdout.on('data', (d) => (runnerOut += d))
    const ready = await until(() => /RUNNER_READY (\d+)/.exec(runnerOut), 30000)
    const runnerClaude = ready ? Number(ready[1]) : null
    const sleepC = tool ? toolRows(43)[0] ?? null : null
    if (sleepC) leftovers.push(sleepC)
    const o0 = Date.now()
    if (runner.exitCode === null && runner.signalCode === null) runner.kill('SIGKILL')
    const goneAt = await until(() => runnerClaude !== null && !alive(runnerClaude) && Date.now(), tool ? 55000 : 10000, 100)
    const out = { tool, claude_pid: runnerClaude, claude_exit_ms: goneAt ? goneAt - o0 : null, sleep_alive_at_exit_or_timeout: sleepC ? alive(sleepC.pid) : null, model_requests_after_owner_death: mainRequests(provider).filter((x) => x.at >= o0).length }
    line(`PROC_OWNER_KILLED_${tool ? 'BUSY' : 'IDLE'}`, out)
    // The Claude Code process this runner started is reported by the runner itself; a
    // number parsed from its output carries no reservation once the runner has exited, so
    // it is observed here and never signalled.
    if (runnerClaude && alive(runnerClaude)) out.claude_survived_owner_death = true
    return out
  }
  const idleOwner = await ownerDeath(false)
  check('OWNER_DEATH_STOPS_IDLE_CLAUDE_FAST', idleOwner.claude_exit_ms !== null && idleOwner.claude_exit_ms < 2000, idleOwner)
  const busyOwner = await ownerDeath(true)
  check('CLAUDE_OUTLIVES_DEAD_OWNER_UNTIL_TOOL_ENDS', busyOwner.claude_exit_ms !== null && busyOwner.claude_exit_ms > 10000, busyOwner)

  // Resume of an id that has no session file.
  const ghost = randomUUID()
  const g = await openSession(dirs, provider, { label: 'proc-ghost', options: isolated({ resume: ghost }) })
  t = Date.now()
  g.push(userMessage('PR_GHOST hello'))
  await until(() => g.done || g.results().length > 0, 15000)
  await sleep(500)
  line('PROC_RESUME_UNKNOWN', { done: g.done, error: g.error?.slice(0, 200) ?? null, results: g.results().map((m) => `${m.subtype}:${(m.result ?? m.errors?.join(';') ?? '').slice(0, 80)}`), stderr: (g.spawned.stderr ?? '').slice(0, 200), requests: mainRequests(provider).filter((x) => x.at >= t).length })
  await g.close()

  // Report the tool children still running. They were selected by command text, so this
  // phase cannot prove it created them, and it does not signal them.
  const survivors = leftovers.filter((row) => alive(row.pid))
  line('PROC_LEFTOVERS_NOT_KILLED', { observed: leftovers, survivors })
}

async function runnerMain() {
  const cfg = JSON.parse(process.env.CC_PROBE_RUNNER)
  const s = await openSession(cfg.dirs, { url: cfg.url }, { label: 'runner', options: isolated({ resume: cfg.resume }) })
  if (cfg.tool) {
    await startToolSleep(s, 43)
  } else {
    const t = Date.now()
    s.push(userMessage('PR_RUNNER hello'))
    await waitQuiet(s, t, { quietMs: 500 })
  }
  console.log(`RUNNER_READY ${s.spawned.pid}`)
  setInterval(() => {}, 1000)
}

// Item 1: the CLI's stream-json protocol driven directly, without the SDK, as a Rust runner
// would: the same argv the SDK uses, user messages and control requests on stdin.
PHASES.cli = async function (ctx) {
  const { provider, mcp } = ctx
  const dirs = makeScratch(mcp.url)
  ctx.roots.push(dirs.root)
  const sessionId = randomUUID()
  const args = [
    '--output-format', 'stream-json', '--verbose', '--input-format', 'stream-json',
    '--model', MODEL, '--permission-prompt-tool', 'stdio',
    '--setting-sources=', '--strict-mcp-config', '--plugin-dir', MOD_DIR,
    '--settings', JSON.stringify(ISOLATED.settings), `--session-id=${sessionId}`,
  ]
  const child = spawn(CLAUDE, args, { cwd: dirs.project, env: baseEnv(dirs, provider), stdio: ['pipe', 'pipe', 'pipe'], detached: true })
  const lines = []
  let buf = ''
  child.stdout.on('data', (d) => {
    buf += d.toString('utf8')
    let i
    while ((i = buf.indexOf('\n')) >= 0) {
      const l = buf.slice(0, i)
      buf = buf.slice(i + 1)
      if (!l.trim()) continue
      try {
        lines.push({ at: Date.now(), m: JSON.parse(l) })
      } catch {
        lines.push({ at: Date.now(), m: { unparsed: l } })
      }
    }
  })
  let stderr = ''
  child.stderr.on('data', (d) => (stderr += d))
  let exit = null
  child.on('exit', (code, signal) => (exit = { code, signal, at: Date.now() }))
  const send = (obj) => child.stdin.write(JSON.stringify(obj) + '\n')
  const resultsAfter = (t) => lines.filter((l) => l.at >= t && l.m.type === 'result').map((l) => l.m)
  // (1) A user message with no initialize handshake first.
  let t = Date.now()
  send(userMessage('CLI_ONE hello'))
  await until(() => resultsAfter(t).length > 0, 20000)
  const r1 = resultsAfter(t)
  line('CLI_TURN', { result: r1.map((m) => `${m.subtype}/${m.terminal_reason}:${(m.result ?? '').slice(0, 40)}`), types: [...new Set(lines.map((l) => l.m.type))] })
  check('CLI_STREAM_JSON_TURN_WITHOUT_SDK', r1.length === 1 && (r1[0].result ?? '').includes('CLI_ONE'))
  // (2) A permission ask arrives as a control_request on stdout and is answered on stdin.
  t = Date.now()
  send(userMessage('CLI_WRITE MARK_WRITE'))
  const ask = await until(() => lines.find((l) => l.at >= t && l.m.type === 'control_request')?.m, 20000)
  line('CLI_CAN_USE_TOOL_REQUEST', ask ? { subtype: ask.request?.subtype, tool_name: ask.request?.tool_name, keys: Object.keys(ask.request ?? {}) } : null)
  if (ask) {
    send({ type: 'control_response', response: { subtype: 'success', request_id: ask.request_id, response: { behavior: 'deny', message: 'CLI_DENIED' } } })
  }
  await until(() => resultsAfter(t).length > 0, 20000)
  const denied = mainRequests(provider).filter((r) => r.at >= t).map(toolResultText).find((x) => x) ?? ''
  check('CLI_CAN_USE_TOOL_OVER_STDIO', ask?.request?.subtype === 'can_use_tool' && denied.includes('CLI_DENIED'))
  // (3) Interrupt as a control request while a reply streams.
  t = Date.now()
  send(userMessage('CLI_HOLD MARK_HOLD=8000'))
  await until(() => provider.messageRequests().some((r) => r.at >= t && requestText(r).includes('CLI_HOLD')), 20000)
  await sleep(400)
  const i0 = Date.now()
  send({ type: 'control_request', request_id: 'probe-int-1', request: { subtype: 'interrupt' } })
  await until(() => resultsAfter(t).length > 0, 10000)
  const ack = lines.find((l) => l.at >= i0 && l.m.type === 'control_response')?.m
  const rInt = resultsAfter(t)
  line('CLI_INTERRUPT', { ack: ack?.response, result: rInt.map((m) => `${m.subtype}/${m.terminal_reason}`), ms: rInt.length ? lines.find((l) => l.m === rInt[0]).at - i0 : null })
  check('CLI_INTERRUPT_CONTROL_REQUEST', ack?.response?.request_id === 'probe-int-1' && rInt.length === 1 && rInt[0].terminal_reason === 'aborted_streaming')
  // (4) Closing stdin ends the process.
  const e0 = Date.now()
  child.stdin.end()
  await until(() => exit !== null, 10000)
  line('CLI_STDIN_EOF', { exit, ms: exit ? exit.at - e0 : null, stderr: stderr.slice(0, 200) })
  // The exit code follows the last turn's outcome (an interrupted turn exits 1), so only the
  // prompt exit is asserted.
  check('CLI_EXITS_ON_STDIN_EOF', exit !== null && exit.at - e0 < 2000, exit)
}

// Item 4, the mod's own delivery path: when the person runs Claude Code themselves, the
// Thalamus mod takes sends from the gateway's steer ledger and writes them into the
// conversation. Checked here headless, with the fake gateway handing out one steer and one
// queued send.
PHASES.modsteer = async function (ctx) {
  const { provider, mcp } = ctx
  const dirs = makeScratch(mcp.url)
  ctx.roots.push(dirs.root)
  const s = await openSession(dirs, provider, { label: 'modsteer', options: isolated() })
  const reports0 = provider.gateway.reports.length
  provider.armSteer({ send_id: 'probe-steer-1', delivery: 'steer', text: 'MOD_STEER_TEXT' })
  provider.armSteer({ send_id: 'probe-queue-1', delivery: 'queue', text: 'MOD_QUEUE_TEXT' })
  const t = Date.now()
  s.push(userMessage('MS_ONE MARK_BASH<<echo hi>>'))
  await waitQuiet(s, t, { minResults: 2, quietMs: 3000, timeoutMs: 30000 })
  const reports = provider.gateway.reports.slice(reports0)
  line('MOD_STEER_REPORTS', reports.map((r) => ({ send_id: r.send_id, outcome: r.outcome })))
  line('MOD_STEER_REQUESTS', requestShapes(provider, t))
  line('MOD_STEER_RESULTS', resultsSince(s, t))
  const steerReport = reports.find((r) => r.send_id === 'probe-steer-1')
  const rows = readJsonl(sessionFile(dirs, s.sessionId))
  const appended = steerReport?.outcome?.ref ? rows.find((r) => r.uuid === steerReport.outcome.ref) : undefined
  check('MOD_APPEND_STEER_LANDS_BESIDE_TOOL_RESULT_HEADLESS', steerReport?.outcome?.as === 'step' && mainRequests(provider).some((r) => r.at >= t && toolResultText(r) !== null && requestText(r).includes('MOD_STEER_TEXT')), steerReport)
  check('MOD_APPEND_REF_IS_A_JSONL_ROW', appended !== undefined, appended ? { type: appended.type, isMeta: appended.isMeta ?? null } : null)
  check('MOD_QUEUE_SUBMITTED_AS_TURN_HEADLESS', reports.some((r) => r.send_id === 'probe-queue-1' && r.outcome?.as === 'turn') && mainRequests(provider).some((r) => r.at >= t && lastUserBlocks(r).some((b) => b.type === 'text' && b.text.includes('MOD_QUEUE_TEXT'))))
  line('MOD_QUEUE_TURN_IN_SDK_STREAM', summarizeFrames(s.frames, t))
  await s.close()
}

// ---------- main ----------

const ISOLATED = {
  settingSources: [],
  strictMcpConfig: true,
  plugins: [{ type: 'local', path: MOD_DIR }],
  settings: {
    disableBundledSkills: true,
    enabledPlugins: { 'cc-plugin-agents-md@builtin': false, 'cc-plugin-plugin-authoring@builtin': false },
  },
}
function isolated(extra = {}) {
  return { ...ISOLATED, ...extra, settings: { ...ISOLATED.settings, ...(extra.settings ?? {}) } }
}

function toolResultText(request) {
  const block = lastUserBlocks(request).find((b) => b.type === 'tool_result')
  if (!block) return null
  return typeof block.content === 'string' ? block.content : (block.content ?? []).map((c) => c.text ?? '').join('')
}

// One Bash `env` run inside a session; returns which sensitive names the model's shell saw.
async function shellEnv(ctx, label, { env = {}, options = {} } = {}) {
  const { provider, mcp } = ctx
  const dirs = makeScratch(mcp.url)
  ctx.roots.push(dirs.root)
  const s = await openSession(dirs, provider, { label, env, options: isolated(options) })
  const before = provider.messageRequests().length
  s.push(userMessage(`${label} MARK_BASH<<env | sort>>`))
  await s.waitResults(1, 40000)
  const reqs = provider.messageRequests().slice(before)
  const out = reqs.map(toolResultText).find((t) => t !== null) ?? ''
  const names = ['ANTHROPIC_API_KEY', 'ANTHROPIC_CUSTOM_HEADERS', 'ANTHROPIC_BASE_URL', 'PROBE_MODULE_SECRET', 'CLAUDE_CONFIG_DIR', 'CLAUDE_CODE_ENABLE_FUNCTION_HOOKS', 'PROBE_MCP_AUTH']
  const seen = Object.fromEntries(names.map((n) => [n, out.includes(`${n}=`)]))
  const keyOnWire = reqs.find((r) => requestText(r).includes(label))?.headers['x-api-key'] ?? null
  line(`SHELL_ENV_${label}`, { seen, tool_output_bytes: out.length, x_api_key_on_wire: keyOnWire ? `${keyOnWire.slice(0, 16)}…` : null, stderr: (s.spawned.stderr ?? '').slice(0, 300) })
  await s.close()
  return { seen, out, keyOnWire, dirs }
}

// Item 3: whether the model's shell can see ANTHROPIC_API_KEY and a module secret, with and
// without CLAUDE_CODE_SUBPROCESS_ENV_SCRUB, and when the key comes from an apiKeyHelper.
PHASES.secrets = async function (ctx) {
  const plain = await shellEnv(ctx, 'ENV_PLAIN')
  check('SHELL_SEES_API_KEY_AND_MODULE_SECRET_BY_DEFAULT', plain.seen.ANTHROPIC_API_KEY && plain.seen.PROBE_MODULE_SECRET, plain.seen)
  const scrub = await shellEnv(ctx, 'ENV_SCRUB', { env: { CLAUDE_CODE_SUBPROCESS_ENV_SCRUB: '1' } })
  line('SCRUB_EFFECT', scrub.seen)
  // The key reaches Claude Code through an apiKeyHelper in flag settings instead of the
  // environment: the helper reads a file only the module's user can read.
  const keyDir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'cc-probe-key-')))
  ctx.roots.push(keyDir)
  const keyFile = path.join(keyDir, 'key')
  fs.writeFileSync(keyFile, 'sk-ant-probe-helper-key\n', { mode: 0o600 })
  const helper = await shellEnv(ctx, 'ENV_HELPER', {
    env: { ANTHROPIC_API_KEY: null },
    options: { settings: { apiKeyHelper: `/bin/cat ${keyFile}` } },
  })
  check('API_KEY_HELPER_KEEPS_KEY_OUT_OF_SHELL_ENV', helper.keyOnWire === 'sk-ant-probe-helper-key' && !helper.out.includes('sk-ant-probe-helper-key'), { wire: helper.keyOnWire, seen: helper.seen })
}

async function main() {
  const only = process.argv.includes('--only') ? process.argv[process.argv.indexOf('--only') + 1].split(',') : null
  const stampBefore = operatorClaudeStamp()
  const provider = await startFakeProvider({ log: (s) => process.env.CC_VERBOSE && console.log(s) })
  const mcp = await startFakeMcp()
  const ctx = { provider, mcp, roots: [] }
  const version = execFileSync(CLAUDE, ['--version'], {
    env: { PATH: '/usr/bin:/bin', HOME: os.tmpdir(), CLAUDE_CONFIG_DIR: path.join(os.tmpdir(), 'cc-probe-version') },
  })
    .toString()
    .trim()
  const sdkPkg = JSON.parse(fs.readFileSync(path.join(path.dirname(SDK_PATH), 'package.json'), 'utf8'))
  line('VERSIONS', { claude: version, claude_path: CLAUDE, sdk: sdkPkg.version, sdk_claudeCodeVersion: sdkPkg.claudeCodeVersion, node: process.version })
  try {
    for (const [name, fn] of Object.entries(PHASES)) {
      if (only && !only.includes(name)) continue
      line('PHASE', name)
      try {
        await fn(ctx)
      } catch (e) {
        check(`PHASE_${name.toUpperCase()}_COMPLETED`, false, String(e?.stack ?? e).slice(0, 600))
      }
    }
  } finally {
    await provider.close()
    await mcp.close()
    if (!process.env.CC_KEEP) for (const r of ctx.roots) fs.rmSync(r, { recursive: true, force: true })
    fs.rmSync(path.join(os.tmpdir(), 'cc-probe-version'), { recursive: true, force: true })
  }
  line('SCRATCH_REMOVED', process.env.CC_KEEP ? 'kept' : ctx.roots.every((r) => !fs.existsSync(r)))
  line('MODEL_REQUESTS_TO_FAKE', provider.messageRequests().length)
  const stampAfter = operatorClaudeStamp()
  check('OPERATOR_CLAUDE_CONFIG_UNCHANGED', JSON.stringify(stampBefore) === JSON.stringify(stampAfter))
  const failed = checks.filter((c) => !c.ok).map((c) => c.name)
  console.log(failed.length === 0 ? `ALL_CHECKS_PASSED ${checks.length}` : `FAILED_CHECKS ${failed.length}/${checks.length} ${failed.join(',')}`)
  process.exit(failed.length === 0 ? 0 : 1)
}

if (process.argv[2] === '--runner') runnerMain()
else main()
