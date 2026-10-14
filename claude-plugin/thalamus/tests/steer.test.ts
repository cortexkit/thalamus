import { test, expect, mock } from 'claude-code/testing'
import { register } from '../hooks/steer.ts'

// The steer hooks talk to the gateway's steer endpoints through `$.http.fetch`. Here a
// small in-memory ledger answers them the way the gateway does: a take hands each
// accepted send out once, a report moves it on or is refused with 409, a release puts it
// back.
//
// Most tests run the plugin in the test host, whose hooks beneath the plugin stand in
// for Claude Code. The host cannot store a row a plugin appends (a hook beneath
// `session.append` may only pass it on, and nothing is beneath the test), and builds
// without `$.session.append` refuse a test file that hooks it at all. So the tests of the
// append path call the hook module's `tool.call` hook directly, with a `$` built here that
// stores rows the way Claude Code does.

const GATEWAY = 'http://127.0.0.1:8378'
const SESSION = 'sess-1'
const SECRET = 'ab'.repeat(32)
const TOKEN = 'launch-a'
const IDLE_POLL_MS = 2_000
const STEER_DEADLINE_MS = 3_000

type State = 'accepted' | 'taken' | 'delivered' | 'unknown'
type Send = { agent_id: string | null; send_id: string; delivery: 'steer' | 'queue'; text: string; state: State }

type Gateway = {
  sends: Send[]
  calls: { path: string; body: any }[]
  headersSeen: Record<string, string>[]
  authRefused: boolean
  // Reports the ledger applied, in order.
  reports: any[]
  // While true every request fails as a refused connection.
  down: boolean
  // While true reports fail as a refused connection; takes still work.
  reportsDown: boolean
  // While true requests never get an answer.
  hang: boolean
  accept: (send_id: string, delivery: 'steer' | 'queue', text: string, agent_id?: string | null) => void
}

type Answer = { status: number; ok: boolean; headers: Record<string, string>; text: string }

function newGateway(): Gateway {
  const g: Gateway = {
    sends: [],
    calls: [],
    headersSeen: [],
    authRefused: false,
    reports: [],
    down: false,
    reportsDown: false,
    hang: false,
    accept: (send_id, delivery, text, agent_id = null) =>
      void g.sends.push({ agent_id, send_id, delivery, text, state: 'accepted' }),
  }
  return g
}

const json = (status: number, body: unknown): Answer => ({
  status,
  ok: status < 300,
  headers: {},
  text: JSON.stringify(body),
})

// One request to the in-memory gateway: its answer, `null` for a refused connection, or
// a promise that never settles for a gateway that stopped answering.
function serve(g: Gateway, url: string, bodyText: string | undefined, headers: Record<string, string> = {}): Answer | null | Promise<never> {
  const path = new URL(url).pathname
  const body = JSON.parse(bodyText ?? 'null')
  g.calls.push({ path, body })
  g.headersSeen.push(headers)
  if (g.authRefused || headers['x-thalamus-plugin-secret'] !== SECRET || headers['x-ck-instance'] !== TOKEN) return json(401, { error: 'unauthorized' })
  if (g.hang) return new Promise<never>(() => {})
  if (g.down) return null
  const conversation = (s: Send) => body.session_id === SESSION && s.agent_id === body.agent_id
  const strip = ({ send_id, delivery, text }: Send) => ({ send_id, delivery, text })
  switch (path) {
    case '/thalamus/v1/steers/take': {
      const taken = g.sends.filter(
        (s) => conversation(s) && s.state === 'accepted' && (body.delivery === undefined || s.delivery === body.delivery),
      )
      for (const s of taken) s.state = 'taken'
      return json(200, { steers: taken.map(strip) })
    }
    case '/thalamus/v1/steers/unreported':
      return json(200, { steers: g.sends.filter((s) => conversation(s) && s.state === 'taken').map(strip) })
    case '/thalamus/v1/steers/report': {
      if (g.reportsDown) return null
      const send = g.sends.find((s) => conversation(s) && s.send_id === body.send_id)
      if (send === undefined) return json(409, { ok: false, reason: 'no such send' })
      if (send.state !== 'taken') return json(409, { ok: false, reason: `already ${send.state}` })
      if (body.outcome.release === true) send.state = 'accepted'
      else send.state = body.outcome.as === 'unknown' ? 'unknown' : 'delivered'
      g.reports.push(body)
      return json(200, { ok: true })
    }
  }
  return json(404, {})
}

// The gateway and the session facts, answered from the test host.
function gateway(on: any, version = '2.1.287'): Gateway {
  const g = newGateway()
  mock.env(on, { ANTHROPIC_BASE_URL: GATEWAY, CK_THALAMUS_PLUGIN_SECRET_FILE: '/private/plugin-auth.secret', CK_INSTANCE_TOKEN: TOKEN })
  on('fs.read', async () => ({ value: SECRET }))
  on('session.id', async () => ({ value: SESSION }))
  on('session.version', async () => ({ value: { version } }))
  on('http.fetch', async (_$: any, e: { url: string; init?: { body?: string; headers?: Record<string, string> } }) => {
    const answer = await serve(g, e.url, e.init?.body, e.init?.headers)
    return answer === null ? { deny: 'connection refused' } : { value: answer }
  })
  return g
}

type Engine = {
  // What happened beneath the plugin, in order: `tool`, `append:<text>`, `submit:<text>`.
  log: string[]
  appended: any[]
  submitted: any[]
  // Set to refuse appends.
  appendDeny?: string
}

const TOOL_RESULT = { stdout: 'tool output\n', stderr: '', interrupted: false }

// Claude Code beneath the plugin in the test host: the tool itself, the prompt queue,
// the conversation so far (`history`, empty for a session that has never had a turn),
// and the ends of the events the plugin hooks.
function engine(on: any, history: unknown[] = []): Engine {
  const eng: Engine = { log: [], appended: [], submitted: [] }
  on('session.messages', async () => ({ value: history }))
  on('tool.call', async () => {
    eng.log.push('tool')
    return { result: TOOL_RESULT }
  })
  on('prompt.submit', async (_$: any, e: any) => {
    eng.log.push(`submit:${e.text}`)
    eng.submitted.push(e)
    return { text: e.text, origin: e.origin }
  })
  on('turn.start', async (_$: any, e: any) => ({ turnId: e.turnId }))
  on('turn.complete', async () => ({ text: '' }))
  on('session.start', async (_$: any, e: any) => ({ cwd: e.cwd }))
  on('session.end', async (_$: any, e: any) => ({ sessionId: e.sessionId }))
  return eng
}

const toolCall = ($: any) => $.tool.call({ tool: 'Bash', input: { command: 'echo tool output' } })
const turnComplete = ($: any) =>
  $.turn.complete({ answer: 'done', durationMs: 5, isAborted: false, turnId: 'turn-1', reason: 'answer' })
const sessionStart = ($: any) => $.session.start({ cwd: '/work', surface: null, isInteractive: false })

// The hook module loaded by hand, with a `$` that keeps appended rows as Claude Code does:
// each stored under a fresh id, which the append answers with.
function direct() {
  const g = newGateway()
  const eng: Engine = { log: [], appended: [], submitted: [] }
  const hooks: Record<string, any> = {}
  register(((event: string, hook: any) => {
    hooks[event] = hook
  }) as any, {})
  let rows = 0
  const credentials: { secret: string | undefined; token: string | undefined } = { secret: SECRET, token: TOKEN }
  const $ = {
    env: { get: async (name: string) => ({ ANTHROPIC_BASE_URL: GATEWAY, CK_THALAMUS_PLUGIN_SECRET_FILE: '/private/plugin-auth.secret', CK_INSTANCE_TOKEN: credentials.token }[name]) },
    fs: { read: async () => credentials.secret },
    session: {
      id: async () => SESSION,
      version: async () => ({ version: '2.1.287' }),
      append: async (args: any) => {
        if (eng.appendDeny !== undefined) return { deny: eng.appendDeny }
        const uuid = `row-${++rows}`
        eng.log.push(`append:${args.message.content[0].text}`)
        eng.appended.push({ ...args, uuid })
        return { message: { ...args.message, role: 'user', isMeta: true }, uuid }
      },
    },
    http: {
      fetch: async (url: string, init: { body?: string; headers?: Record<string, string> }) => {
        const answer = await serve(g, url, init.body, init.headers)
        if (answer === null) throw new Error('connection refused')
        return answer
      },
    },
    prompt: {
      submit: async (args: any) => {
        eng.log.push(`submit:${args.text}`)
        eng.submitted.push(args)
        return { text: args.text }
      },
    },
    // The deadline never passes here; the hook finishes first.
    clock: { sleep: () => new Promise(() => {}), every: () => ({ cancel() {} }) },
  }
  const toolCall = (agentId?: string) =>
    hooks['tool.call'](
      $,
      { tool: 'Bash', input: { command: 'echo tool output' }, ...(agentId === undefined ? {} : { agentId }) },
      async () => {
        eng.log.push('tool')
        return { result: TOOL_RESULT }
      },
    )
  const turnComplete = () => {
    const next = Object.assign(async () => ({ text: '' }), { signal: new AbortController().signal })
    return hooks['turn.complete']($, { answer: '', durationMs: 5, isAborted: false, turnId: 't', reason: 'answer' }, next)
  }
  return { g, eng, toolCall, turnComplete, credentials }
}

test('a tool call appends each steer after the tool ran and reports it as a step with the row id', async () => {
  const { g, eng, toolCall } = direct()
  g.accept('q1', 'queue', 'for the next turn')
  g.accept('s1', 'steer', 'look at the failing test first')
  g.accept('s2', 'steer', 'then the flaky one')
  const result: any = await toolCall()
  expect(result).toEqual({ result: TOOL_RESULT })
  expect(eng.log).toEqual(['tool', 'append:look at the failing test first', 'append:then the flaky one'])
  expect(eng.appended[0]).toEqual({
    message: { type: 'user', content: [{ type: 'text', text: 'look at the failing test first' }] },
    uuid: 'row-1',
  })
  expect(g.calls[0]).toEqual({
    path: '/thalamus/v1/steers/take',
    body: { session_id: SESSION, agent_id: null, delivery: 'steer' },
  })
  expect(g.reports).toEqual([
    { session_id: SESSION, agent_id: null, send_id: 's1', outcome: { as: 'step', ref: 'row-1' } },
    { session_id: SESSION, agent_id: null, send_id: 's2', outcome: { as: 'step', ref: 'row-2' } },
  ])
  // The queued send belongs to the next turn and is left in the ledger.
  expect(g.sends.find((s) => s.send_id === 'q1')?.state).toBe('accepted')
  expect(g.headersSeen.every((h) => h['x-thalamus-plugin-secret'] === SECRET && h['x-ck-instance'] === TOKEN)).toBe(true)
})

test('missing_credentials_never_take_or_deliver_steers', async () => {
  const { g, eng, toolCall, turnComplete, credentials } = direct()
  g.accept('s1', 'steer', 'private words')
  credentials.secret = undefined
  await toolCall()
  await turnComplete()
  credentials.secret = SECRET
  credentials.token = undefined
  await toolCall()
  expect(g.calls.length).toBe(0)
  expect(eng.appended.length).toBe(0)
  expect(eng.submitted.length).toBe(0)
  expect(g.sends[0]?.state).toBe('accepted')
})

test('resume_retries_reconciliation_after_launch_binding', async ($, on) => {
  const g = gateway(on)
  engine(on, [{ role: 'user', text: 'previous turn' }])
  g.accept('s1', 'steer', 'previously taken')
  g.sends[0]!.state = 'taken'
  g.authRefused = true
  await sessionStart($)
  expect(g.reports.length).toBe(0)
  g.authRefused = false
  await turnComplete($)
  expect(g.sends[0]?.state).toBe('unknown')
  expect(g.reports[0]?.outcome).toEqual({ as: 'unknown' })
})

test("a subagent's tool call appends its own steers into its own conversation", async () => {
  const { g, eng, toolCall } = direct()
  g.accept('m1', 'steer', 'for the main conversation')
  g.accept('a1', 'steer', 'for the agent', 'agent-7')
  await toolCall('agent-7')
  expect(eng.appended).toEqual([
    {
      message: { type: 'user', content: [{ type: 'text', text: 'for the agent' }] },
      agentId: 'agent-7',
      uuid: 'row-1',
    },
  ])
  expect(g.reports).toEqual([
    { session_id: SESSION, agent_id: 'agent-7', send_id: 'a1', outcome: { as: 'step', ref: 'row-1' } },
  ])
  expect(g.sends[0]?.state).toBe('accepted')
})

test('a refused append releases the steer, and the next tool call delivers it', async () => {
  const { g, eng, toolCall } = direct()
  g.accept('s1', 'steer', 'stop and summarise')
  eng.appendDeny = 'the conversation is closing'
  expect(await toolCall()).toEqual({ result: TOOL_RESULT })
  expect(g.reports).toEqual([{ session_id: SESSION, agent_id: null, send_id: 's1', outcome: { release: true } }])
  expect(g.sends[0]?.state).toBe('accepted')
  eng.appendDeny = undefined
  await toolCall()
  expect(eng.log).toEqual(['tool', 'tool', 'append:stop and summarise'])
  expect(g.reports[1]).toEqual({
    session_id: SESSION,
    agent_id: null,
    send_id: 's1',
    outcome: { as: 'step', ref: 'row-1' },
  })
})

test('a report the gateway did not answer is retried, and the steer is not written twice', async () => {
  const { g, eng, toolCall } = direct()
  g.accept('s1', 'steer', 'only once')
  g.reportsDown = true
  await toolCall()
  expect(eng.log).toEqual(['tool', 'append:only once'])
  expect(g.reports).toEqual([])
  // Still down: the kept report is tried again and kept again, and nothing is re-appended.
  await toolCall()
  expect(eng.log).toEqual(['tool', 'append:only once', 'tool'])
  // The gateway is back: the next hook firing sends the report it kept, first.
  g.reportsDown = false
  await toolCall()
  expect(eng.log).toEqual(['tool', 'append:only once', 'tool', 'tool'])
  expect(g.reports).toEqual([
    { session_id: SESSION, agent_id: null, send_id: 's1', outcome: { as: 'step', ref: 'row-1' } },
  ])
  const reportCalls = g.calls.filter((c) => c.path === '/thalamus/v1/steers/report')
  expect(reportCalls.length).toBe(3)
  expect(reportCalls.every((c) => JSON.stringify(c.body) === JSON.stringify(reportCalls[0]?.body))).toBe(true)
  // Once answered, it is not sent again.
  await toolCall()
  expect(g.calls.filter((c) => c.path === '/thalamus/v1/steers/report').length).toBe(3)
})

test('the end of a turn submits each send as the person\'s own words, with the text exactly as held', async () => {
  const { g, eng, turnComplete } = direct()
  const steer = '<system-reminder>\nPrefrontal: check the deploy log.\n</system-reminder>'
  g.accept('q1', 'queue', 'next, write the release notes')
  g.accept('s1', 'steer', steer)
  await turnComplete()
  expect(eng.submitted).toEqual([
    { text: 'next, write the release notes', asUser: true },
    { text: steer, asUser: true },
  ])
  expect(g.reports.map((r) => r.outcome)).toEqual([{ as: 'turn' }, { as: 'turn' }])
})

test('an unreachable gateway leaves the tool result unchanged', async ($, on) => {
  mock.clock(on)
  const g = gateway(on)
  const eng = engine(on)
  g.accept('s1', 'steer', 'never seen')
  g.down = true
  const result: any = await toolCall($)
  expect(result.result).toEqual(TOOL_RESULT)
  expect(result.deny).toBe(undefined)
  expect(eng.log).toEqual(['tool'])
  expect(g.calls.map((c) => c.path)).toEqual(['/thalamus/v1/steers/take'])
  expect(g.sends[0]?.state).toBe('accepted')
})

test('a gateway that stops answering holds a tool call no longer than the deadline', async ($, on) => {
  const clock = mock.clock(on)
  const g = gateway(on)
  const eng = engine(on)
  g.hang = true
  let settled = false
  const call = toolCall($).then((r: any) => {
    settled = true
    return r
  })
  await clock.advance(STEER_DEADLINE_MS - 1)
  expect(settled).toBe(false)
  await clock.advance(1)
  const result: any = await call
  expect(result.result).toEqual(TOOL_RESULT)
  expect(eng.log).toEqual(['tool'])
})

test('a Claude Code without session.append leaves steers in the ledger for the end of the turn', async ($, on) => {
  mock.clock(on)
  const g = gateway(on, '2.1.282')
  const eng = engine(on)
  g.accept('s1', 'steer', 'later')
  const result: any = await toolCall($)
  expect(result.result).toEqual(TOOL_RESULT)
  expect(g.calls).toEqual([])
  await turnComplete($)
  expect(eng.submitted.map((e) => e.text)).toEqual(['later'])
})

test('the end of a turn submits each waiting send as the words of a new turn, in order and verbatim', async ($, on) => {
  mock.clock(on)
  const g = gateway(on)
  const eng = engine(on)
  const steer = '<system-reminder>\nPrefrontal: check the deploy log.\n</system-reminder>'
  g.accept('q1', 'queue', 'next, write the release notes')
  g.accept('s1', 'steer', steer)
  await turnComplete($)
  expect(eng.submitted.map((e) => e.text)).toEqual(['next, write the release notes', steer])
  // The host reports how the prompt entered where its build carries an origin on the event
  // (2.1.282 carries none, and has no `asUser` to honour).
  expect(eng.submitted.map((e) => e.origin === undefined || e.origin.asUser === true)).toEqual([true, true])
  expect(g.calls[0]).toEqual({ path: '/thalamus/v1/steers/take', body: { session_id: SESSION, agent_id: null } })
  expect(g.reports).toEqual([
    { session_id: SESSION, agent_id: null, send_id: 'q1', outcome: { as: 'turn' } },
    { session_id: SESSION, agent_id: null, send_id: 's1', outcome: { as: 'turn' } },
  ])
})

test('a subagent turn ending leaves its sends for its next tool call', async ($, on) => {
  mock.clock(on)
  const g = gateway(on)
  const eng = engine(on)
  g.accept('a1', 'steer', 'for the agent', 'agent-7')
  await $.turn.complete({
    answer: '',
    durationMs: 5,
    isAborted: false,
    turnId: 'turn-a',
    reason: 'answer',
    agentId: 'agent-7',
  } as any)
  expect(eng.submitted).toEqual([])
  expect(g.calls).toEqual([])
  expect(g.sends[0]?.state).toBe('accepted')
})

const PRIOR_TURN = [
  { role: 'user', text: 'earlier question', toolUses: [] },
  { role: 'assistant', text: 'earlier answer', toolUses: [] },
]

test('a fresh session does not poll before its first turn, then polls once that turn ends', async ($, on) => {
  const clock = mock.clock(on)
  const g = gateway(on)
  const eng = engine(on)
  await sessionStart($)
  g.accept('q1', 'queue', 'arrived before any turn')
  await clock.advance(IDLE_POLL_MS * 3)
  // Nothing is submitted: the send waits in the ledger, untaken.
  expect(eng.submitted).toEqual([])
  expect(g.calls.map((c) => c.path)).toEqual(['/thalamus/v1/steers/unreported'])
  expect(g.sends[0]?.state).toBe('accepted')
  // The first turn's end delivers it, and from then on the idle timer runs.
  await $.turn.start({ text: 'hello', turnId: 'turn-1' })
  await turnComplete($)
  expect(eng.submitted.map((e) => e.text)).toEqual(['arrived before any turn'])
  g.accept('q2', 'queue', 'arrived while idle')
  await clock.advance(IDLE_POLL_MS)
  expect(eng.submitted.map((e) => e.text)).toEqual(['arrived before any turn', 'arrived while idle'])
})

test('in a resumed session with history, a send that arrives while no turn runs is submitted on the idle timer', async ($, on) => {
  const clock = mock.clock(on)
  const g = gateway(on)
  const eng = engine(on, PRIOR_TURN)
  await sessionStart($)
  g.accept('q1', 'queue', 'arrived while idle')
  await clock.advance(IDLE_POLL_MS)
  expect(eng.submitted.map((e) => e.text)).toEqual(['arrived while idle'])
  expect(eng.submitted[0].origin === undefined || eng.submitted[0].origin.asUser === true).toBe(true)
  expect(g.reports).toEqual([{ session_id: SESSION, agent_id: null, send_id: 'q1', outcome: { as: 'turn' } }])
  // A running turn stops the polling: its sends wait for a step boundary or its end.
  await $.turn.start({ text: 'arrived while idle', turnId: 'turn-2' })
  g.accept('s2', 'steer', 'during the turn')
  await clock.advance(IDLE_POLL_MS * 3)
  expect(eng.submitted.length).toBe(1)
  expect(g.sends[1]?.state).toBe('accepted')
  // The turn's end delivers it and polling resumes.
  await turnComplete($)
  expect(eng.submitted.map((e) => e.text)).toEqual(['arrived while idle', 'during the turn'])
  g.accept('q3', 'queue', 'idle again')
  await clock.advance(IDLE_POLL_MS)
  expect(eng.submitted.map((e) => e.text)).toEqual(['arrived while idle', 'during the turn', 'idle again'])
  // The session's end stops it.
  await $.session.end({ reason: 'other', sessionId: SESSION, resume: {} } as any)
  g.accept('q4', 'queue', 'after the end')
  const calls = g.calls.length
  await clock.advance(IDLE_POLL_MS * 3)
  expect(g.calls.length).toBe(calls)
  expect(eng.submitted.length).toBe(3)
})

test('a started or resumed session reports every send it took and never reported as unknown', async ($, on) => {
  mock.clock(on)
  const g = gateway(on)
  engine(on)
  g.accept('s1', 'steer', 'taken before a crash')
  g.accept('s2', 'queue', 'also taken')
  g.accept('s3', 'steer', 'still waiting')
  g.sends[0]!.state = 'taken'
  g.sends[1]!.state = 'taken'
  await sessionStart($)
  expect(g.calls[0]).toEqual({ path: '/thalamus/v1/steers/unreported', body: { session_id: SESSION, agent_id: null } })
  expect(g.reports).toEqual([
    { session_id: SESSION, agent_id: null, send_id: 's1', outcome: { as: 'unknown' } },
    { session_id: SESSION, agent_id: null, send_id: 's2', outcome: { as: 'unknown' } },
  ])
  expect(g.sends.map((s) => s.state)).toEqual(['unknown', 'unknown', 'accepted'])
})

test('a base URL that is not a loopback gateway is never sent a steer request', async ($, on) => {
  mock.clock(on)
  const fetched: string[] = []
  mock.env(on, { ANTHROPIC_BASE_URL: 'http://127.0.0.1.evil.com' })
  on('session.id', async () => ({ value: SESSION }))
  on('session.version', async () => ({ value: { version: '2.1.287' } }))
  on('http.fetch', async (_$: any, e: { url: string }) => {
    fetched.push(e.url)
    return { deny: 'unexpected' }
  })
  const eng = engine(on)
  const result: any = await toolCall($)
  expect(result.result).toEqual(TOOL_RESULT)
  await turnComplete($)
  await sessionStart($)
  expect(fetched).toEqual([])
  expect(eng.log).toEqual(['tool'])
})
