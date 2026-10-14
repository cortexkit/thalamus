import { test, expect } from 'claude-code/testing'

const GATEWAY = 'http://127.0.0.1:8378'
type Fetched = { url: string; init?: { method?: string; headers?: Record<string, string>; body?: string } }
const SECRET = 'ab'.repeat(32)
type Host = { baseUrl?: string; secret?: string | null; answer?: (body: any) => { status: number; text: string } | { deny: string } }

// These hooks answer the same host calls the installed hook uses, without a network.
function host(on: any, opts: Host): Fetched[] {
  const fetched: Fetched[] = []
  on('env.get', async (_$: any, e: { name: string }) => ({ value: e.name === 'ANTHROPIC_BASE_URL' ? opts.baseUrl : e.name === 'CK_THALAMUS_PLUGIN_SECRET_FILE' ? '/private/plugin-auth.secret' : undefined }))
  on('fs.read', async () => opts.secret === null ? { deny: 'unreadable' } : { value: opts.secret ?? SECRET })
  on('session.id', async () => ({ value: 'sess-1' }))
  on('http.fetch', async (_$: any, e: Fetched) => {
    fetched.push(e)
    const answer = opts.answer ? opts.answer(JSON.parse(e.init?.body ?? 'null')) : { deny: 'no gateway' }
    if ('deny' in answer) return answer
    return { value: { status: answer.status, ok: answer.status < 300, headers: {}, text: answer.text } }
  })
  return fetched
}

// This stands in for the default host handler. If the plugin falls through,
// CORE SUMMARY appears in the result, making unintended summarization observable.
function core(on: any) {
  on('session.compact', async () => ({ messages: [{ role: 'user' as const, text: 'CORE SUMMARY', toolUses: [] }] }))
}

const transcript = [
  { role: 'user' as const, text: 'u1', toolUses: [], handle: 'h1' },
  { role: 'assistant' as const, text: '', toolUses: [{ tool_use_id: 't1', tool: 'Read', input: {} }], handle: 'h2' },
  { role: 'user' as const, text: '', toolUses: [], toolResults: [{ tool_use_id: 't1', text: 'file', isError: false }], handle: 'h3' },
  { role: 'assistant' as const, text: 'done', toolUses: [], handle: 'h4' },
  { role: 'user' as const, text: 'tail', toolUses: [], handle: 'h5' },
]

function replacement(index = 4) {
  return {
    replacement: {
      protocol_version: 2, receipt: 'cc-cut-receipt',
      view: { view_id: 'v1', version: 7, byte_length: 34, sha256: '03ec95f3439527a5f74c8c011471d15f1325fa6e3c497b75518980fb44ebb6ff' },
      endpoint: { message_id: 'ccs-exact-mid', part_index: 0 }, index,
      kept_handles: transcript.slice(index).map((m) => m.handle),
      messages: [{ role: 'user', text: 'HEAD' }],
    },
  }
}

const answer = (body: unknown) => () => ({ status: 200, text: JSON.stringify(body) })

test('exact replacement retains tail engine objects and sends paired protocol', async ($, on) => {
  const fetched = host(on, { baseUrl: GATEWAY, answer: answer(replacement()) })
  core(on)
  const result: any = await $.session.compact({ trigger: 'auto', messages: transcript })
  expect(result.messages.map((m: any) => m.text)).toEqual(['HEAD', 'tail'])
  expect(result.messages.map((m: any) => m.handle ?? null)).toEqual([null, 'h5'])
  expect(fetched.length).toBe(1)
  expect(fetched[0]?.url).toBe(`${GATEWAY}/thalamus/v1/compaction-cut`)
  expect(fetched[0]?.init?.headers?.['x-thalamus-plugin-secret']).toBe(SECRET)
  const sent = JSON.parse(fetched[0]?.init?.body ?? '{}')
  expect(sent.protocol_version).toBe(2)
  expect(sent.session_id).toBe('sess-1')
  expect(sent.agent_id).toBe(null)
  expect(sent.messages[1]).toEqual({ role: 'assistant', text: '', tool_use_ids: ['t1'], tool_result_ids: [], handle: 'h2' })
  expect(sent.messages[2]).toEqual({ role: 'user', text: '', tool_use_ids: [], tool_result_ids: ['t1'], handle: 'h3' })
})

test('subagent and explicit empty retained tail are supported', async ($, on) => {
  const fetched = host(on, { baseUrl: GATEWAY, answer: answer(replacement(transcript.length)) })
  core(on)
  const result: any = await $.session.compact({ trigger: 'manual', agentId: 'agent-9', messages: transcript } as any)
  expect(result.messages.map((m: any) => m.text)).toEqual(['HEAD'])
  expect(JSON.parse(fetched[0]?.init?.body ?? '{}').agent_id).toBe('agent-9')
})

test('no change keeps host history without core summarization', async ($, on) => {
  host(on, { baseUrl: GATEWAY, answer: answer({ decline: 'no exact replacement' }) })
  core(on)
  const result: any = await $.session.compact({ trigger: 'manual', messages: transcript })
  expect(result.messages).toBe(undefined)
  expect(result.skip).toBe('Thalamus declined this compaction: no exact replacement')
})

test('precompute never asks the gateway', async ($, on) => {
  const fetched = host(on, { baseUrl: GATEWAY, answer: answer(replacement()) })
  core(on)
  const result: any = await $.session.compact({ trigger: 'precompute', messages: transcript })
  expect(result.messages).toBe(undefined)
  expect(result.skip).toBe('Thalamus cuts when a compaction applies, not ahead of time')
  expect(fetched.length).toBe(0)
})

test('endpoint_errors_fail_closed_before_core_compaction', async ($, on) => {
  const opts: Host = { baseUrl: GATEWAY }
  const fetched = host(on, opts)
  core(on)
  const wrongHandle = replacement(); wrongHandle.replacement.kept_handles = ['wrong-handle']
  const badPart = replacement(); badPart.replacement.endpoint.part_index = -1
  const oldProtocol = replacement(); oldProtocol.replacement.protocol_version = 1
  for (const response of [
    { status: 200, text: 'not json' }, { status: 503, text: '{}' },
    { status: 200, text: JSON.stringify({ cut: { index: 4, boundary_text: 'OLD' } }) },
    ...[replacement(0), replacement(6), wrongHandle, badPart, oldProtocol, {}].map((body) => ({ status: 200, text: JSON.stringify(body) })),
    { deny: 'connection refused' },
  ]) {
    opts.answer = () => response
    const result: any = await $.session.compact({ trigger: 'auto', messages: transcript })
    expect(result.messages).toBe(undefined)
    expect(result.skip).toBe('Thalamus compaction hook failed; compaction declined and history kept')
  }
  const count = fetched.length
  for (const baseUrl of [undefined, 'https://api.anthropic.com', 'http://10.0.0.5:8378', 'http://127.0.0.1.evil.com']) {
    opts.baseUrl = baseUrl
    const result: any = await $.session.compact({ trigger: 'auto', messages: transcript })
    expect(result.messages).toBe(undefined)
    expect(result.skip).toBe('Thalamus compaction hook failed; compaction declined and history kept')
  }
  expect(fetched.length).toBe(count)
})

test('credential_errors_decline_without_http_or_host_summary', async ($, on) => {
  const opts: Host = { baseUrl: GATEWAY, answer: answer(replacement()) }
  const fetched = host(on, opts)
  core(on)
  for (const secret of [null, '', 'not a credential']) {
    opts.secret = secret
    const result: any = await $.session.compact({ trigger: 'manual', messages: transcript })
    expect(result.messages).toBe(undefined)
    expect(result.skip).toBe('Thalamus compaction hook failed; compaction declined and history kept')
    expect(fetched.length).toBe(0)
  }
})
