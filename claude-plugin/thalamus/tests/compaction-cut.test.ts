import { test, expect } from 'claude-code/testing'

// The hook reads the gateway address, the session id and the network through `$`. The
// test host answers those calls from hooks the test registers itself: a hook answering a
// call on `$` returns `{ value }`, or `{ deny }` to refuse it. Nothing here reaches a real
// gateway.

const GATEWAY = 'http://127.0.0.1:8378'

type Fetched = { url: string; init?: { method?: string; headers?: Record<string, string>; body?: string } }

type Host = { baseUrl?: string; answer?: (body: any) => { status: number; text: string } | { deny: string } }

// Hooks answering `$` must be registered before the test first calls `$`, so a test that
// varies the answers registers once and changes `opts` between calls.
function host(on: any, opts: Host): Fetched[] {
  const fetched: Fetched[] = []
  on('env.get', async (_$: any, e: { name: string }) =>
    e.name === 'ANTHROPIC_BASE_URL' ? { value: opts.baseUrl } : { value: undefined },
  )
  on('session.id', async () => ({ value: 'sess-1' }))
  on('http.fetch', async (_$: any, e: Fetched) => {
    fetched.push(e)
    const answer = opts.answer ? opts.answer(JSON.parse(e.init?.body ?? 'null')) : { deny: 'no gateway' }
    if ('deny' in answer) return answer
    return { value: { status: answer.status, ok: answer.status < 300, headers: {}, text: answer.text } }
  })
  return fetched
}

// Stands in for Claude Code's own compaction beneath the hook. The hook must never let
// a compaction fall through to it.
function core(on: any) {
  on('session.compact', async () => ({
    messages: [{ role: 'user' as const, text: 'CORE SUMMARY', toolUses: [] }],
  }))
}

const transcript = [
  { role: 'user' as const, text: 'u1', toolUses: [], handle: 'h1' },
  { role: 'assistant' as const, text: '', toolUses: [{ tool_use_id: 't1', tool: 'Read', input: {} }], handle: 'h2' },
  {
    role: 'user' as const,
    text: '',
    toolUses: [],
    toolResults: [{ tool_use_id: 't1', text: 'file', isError: false }],
    handle: 'h3',
  },
  { role: 'assistant' as const, text: 'a1', toolUses: [], handle: 'h4' },
  { role: 'user' as const, text: 'u2', toolUses: [], handle: 'h5' },
  { role: 'assistant' as const, text: 'a2', toolUses: [], handle: 'h6' },
]

const cutAt = (index: number, boundary: string) => () => ({
  status: 200,
  text: JSON.stringify({ cut: { index, boundary_text: boundary } }),
})

test('a cut returns the boundary and every message from the cut, with their handles', async ($, on) => {
  const fetched = host(on, { baseUrl: GATEWAY, answer: cutAt(4, 'BOUNDARY') })
  core(on)
  const result: any = await $.session.compact({ trigger: 'auto', messages: transcript })
  expect(result.messages.map((m: any) => m.text)).toEqual(['BOUNDARY', 'u2', 'a2'])
  expect(result.messages.map((m: any) => m.handle ?? null)).toEqual([null, 'h5', 'h6'])
  expect(result.messages[0].role).toBe('user')
  expect(fetched.length).toBe(1)
  expect(fetched[0].url).toBe('http://127.0.0.1:8378/thalamus/v1/compaction-cut')
  expect(fetched[0].init?.method).toBe('POST')
  const sent = JSON.parse(fetched[0].init?.body ?? '{}')
  expect(sent.session_id).toBe('sess-1')
  expect(sent.agent_id).toBe(null)
  expect(sent.trigger).toBe('auto')
  expect(sent.messages[1]).toEqual({ role: 'assistant', text: '', tool_use_ids: ['t1'], tool_result_ids: [] })
  expect(sent.messages[2]).toEqual({ role: 'user', text: '', tool_use_ids: [], tool_result_ids: ['t1'] })
  expect(sent.messages[3]).toEqual({ role: 'assistant', text: 'a1', tool_use_ids: [], tool_result_ids: [] })
})

test('a subagent compaction sends its agent id', async ($, on) => {
  const fetched = host(on, { baseUrl: GATEWAY, answer: cutAt(3, 'B') })
  core(on)
  const result: any = await $.session.compact({ trigger: 'manual', agentId: 'agent-9', messages: transcript } as any)
  expect(result.messages.map((m: any) => m.text)).toEqual(['B', 'a1', 'u2', 'a2'])
  expect(JSON.parse(fetched[0].init?.body ?? '{}').agent_id).toBe('agent-9')
})

test('a decline keeps the history and says why', async ($, on) => {
  host(on, { baseUrl: GATEWAY, answer: () => ({ status: 200, text: JSON.stringify({ decline: 'nothing_served' }) }) })
  core(on)
  const result: any = await $.session.compact({ trigger: 'manual', messages: transcript })
  expect(result.messages).toBe(undefined)
  expect(result.skip).toBe('Thalamus declined this compaction: nothing_served')
})

test('precompute is skipped without asking the gateway', async ($, on) => {
  const fetched = host(on, { baseUrl: GATEWAY, answer: cutAt(4, 'B') })
  core(on)
  const result: any = await $.session.compact({ trigger: 'precompute', messages: transcript })
  expect(result.messages).toBe(undefined)
  expect(result.skip).toBe('Thalamus cuts when a compaction applies, not ahead of time')
  expect(fetched.length).toBe(0)
})

test('a failed fetch declines instead of letting core compact', async ($, on) => {
  const fetched = host(on, { baseUrl: GATEWAY, answer: () => ({ deny: 'connection refused' }) })
  core(on)
  const result: any = await $.session.compact({ trigger: 'auto', messages: transcript })
  expect(fetched.length).toBe(1)
  expect(result.messages).toBe(undefined)
  expect(result.skip).toBe('Thalamus compaction hook failed; compaction declined and history kept')
})

test('an answer the hook cannot read declines instead of letting core compact', async ($, on) => {
  const opts: Host = { baseUrl: GATEWAY }
  host(on, opts)
  core(on)
  for (const answer of [
    { status: 200, text: 'not json' },
    { status: 503, text: '{}' },
    { status: 200, text: JSON.stringify({ cut: { index: 0, boundary_text: 'B' } }) },
    { status: 200, text: JSON.stringify({ cut: { index: 6, boundary_text: 'B' } }) },
    { status: 200, text: JSON.stringify({ something: 'else' }) },
  ]) {
    opts.answer = () => answer
    const result: any = await $.session.compact({ trigger: 'auto', messages: transcript })
    expect(result.messages).toBe(undefined)
    expect(result.skip).toBe('Thalamus compaction hook failed; compaction declined and history kept')
  }
})

test('a base URL that is not a loopback gateway is never called', async ($, on) => {
  const opts: Host = { answer: cutAt(4, 'B') }
  const fetched = host(on, opts)
  core(on)
  for (const baseUrl of [undefined, 'https://api.anthropic.com', 'http://10.0.0.5:8378', 'http://127.0.0.1.evil.com']) {
    opts.baseUrl = baseUrl
    const result: any = await $.session.compact({ trigger: 'auto', messages: transcript })
    expect(fetched.length).toBe(0)
    expect(result.skip).toBe('Thalamus compaction hook failed; compaction declined and history kept')
  }
})
