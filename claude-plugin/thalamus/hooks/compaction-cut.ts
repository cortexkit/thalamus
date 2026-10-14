import type { Register } from 'claude-code'

// Claude Code owns its transcript, but Magic Context (MC) owns replacement policy. The gateway
// translates one exact native endpoint and freezes the replacement before replying.
// Every failure returns skip (see .catch below): throwing or falling through would invoke the host's
// summarizer and erase immutable source history without MC's replacement evidence.

type ToolUse = { tool_use_id: string }
type Message = {
  role: 'user' | 'assistant'
  text: string
  toolUses: readonly ToolUse[]
  toolResults?: readonly ToolUse[]
  handle?: string
}

const PROTOCOL_VERSION = 2
const CUT_PATH = '/thalamus/v1/compaction-cut'

type CredentialHost = {
  env: { get(name: string): Promise<string | undefined> }
  fs: { read(path: string): Promise<string | undefined> }
}

// Read on every request: a gateway restart rotates the file. Only its path is handed
// through the launcher environment; the owner-only credential never enters settings.
async function gatewayHeaders($: CredentialHost): Promise<Record<string, string>> {
  const path = await $.env.get('CK_THALAMUS_PLUGIN_SECRET_FILE')
  if (!path) throw new Error('gateway credential path is unavailable')
  const secret = await $.fs.read(path)
  if (typeof secret !== 'string' || !/^[a-f0-9]{64}$/.test(secret)) {
    throw new Error('gateway credential is unavailable')
  }
  const headers: Record<string, string> = {
    'content-type': 'application/json',
    'x-thalamus-plugin-secret': secret,
  }
  return headers
}

// The gateway's address comes from the variable the launcher points Claude Code at it
// with. The hook sends the whole transcript, so it refuses to send it anywhere but a
// plain-HTTP loopback listener: an unset or remote base URL means this session is not
// running through a local gateway, and the compaction is declined. The steer hook
// sends conversation text too and holds to the same rule through `loopbackUrl`.
const LOOPBACK_BASE = /^http:\/\/(localhost|127(?:\.\d{1,3}){3}|\[::1\])(:\d{1,5})?\/?$/

export function loopbackUrl(base: string | undefined, path: string): string {
  const match = base === undefined ? null : LOOPBACK_BASE.exec(base.trim())
  if (match === null) {
    throw new Error(`ANTHROPIC_BASE_URL ${JSON.stringify(base ?? null)} is not a loopback gateway`)
  }
  return `http://${match[1]}${match[2] ?? ''}${path}`
}

export function cutUrl(base: string | undefined): string {
  return loopbackUrl(base, CUT_PATH)
}

// What the gateway needs to align Claude Code's transcript with the requests it has
// seen: role, exact text, and the tool ids that pair calls with results.
export function cutRequestMessages(messages: readonly Message[]) {
  return messages.map((m) => ({
    role: m.role,
    text: m.text,
    tool_use_ids: m.toolUses.map((t) => t.tool_use_id),
    tool_result_ids: (m.toolResults ?? []).map((r) => r.tool_use_id),
    handle: m.handle ?? '',
  }))
}

export const register: Register = (on) => {
  on('session.compact', async ($, e) => {
    // Precompute can finish after its snapshot changes. Cut only when the host
    // is actually applying compaction, rather than installing a stale result.
    if (e.trigger === 'precompute') {
      return { skip: 'Thalamus cuts when a compaction applies, not ahead of time' }
    }
    const url = cutUrl(await $.env.get('ANTHROPIC_BASE_URL'))
    const messages = e.messages as readonly Message[]
    const response = await $.http.fetch(url, {
      method: 'POST',
      headers: await gatewayHeaders($),
      body: JSON.stringify({
        protocol_version: PROTOCOL_VERSION,
        session_id: await $.session.id(),
        agent_id: e.agentId ?? null,
        trigger: e.trigger,
        messages: cutRequestMessages(messages),
      }),
    })
    if (!response.ok) throw new Error(`gateway HTTP ${response.status}`)
    const answer = JSON.parse(response.text)
    if (answer !== null && typeof answer === 'object' && typeof answer.decline === 'string' && !answer.replacement) {
      return { skip: `Thalamus declined this compaction: ${answer.decline}` }
    }
    const r = answer?.replacement
    if (
      !r || r.protocol_version !== PROTOCOL_VERSION || typeof r.receipt !== 'string' || !r.receipt ||
      typeof r.view?.view_id !== 'string' || !r.view.view_id ||
      !Number.isSafeInteger(r.view.version) || r.view.version < 0 ||
      !Number.isSafeInteger(r.view.byte_length) || r.view.byte_length < 0 ||
      typeof r.view.sha256 !== 'string' || !/^[a-f0-9]{64}$/.test(r.view.sha256) ||
      typeof r.endpoint?.message_id !== 'string' || !r.endpoint.message_id ||
      !Number.isSafeInteger(r.endpoint.part_index) || r.endpoint.part_index < 0 ||
      !Number.isInteger(r.index) || r.index < 1 || r.index > messages.length ||
      !Array.isArray(r.kept_handles) || r.kept_handles.length !== messages.length - r.index ||
      !r.kept_handles.every((h: unknown, i: number) => typeof h === 'string' && h.length > 0 && h === messages[r.index + i]?.handle) ||
      !Array.isArray(r.messages) || r.messages.length === 0 ||
      !r.messages.every((m: any) => m && (m.role === 'user' || m.role === 'assistant') && typeof m.text === 'string' && Object.keys(m).length === 2)
    ) {
      throw new Error('gateway endpoint or replacement cannot be installed exactly')
    }
    // Only synthetic text is new. The original tail objects keep their engine
    // handles; the host representation is never used to re-encode MC's wire view.
    return {
      messages: [
        ...r.messages.map((m: { role: 'user' | 'assistant'; text: string }) => ({ ...m, toolUses: [] })),
        ...messages.slice(r.index),
      ],
    }
  }).catch(async () => {
    return { skip: 'Thalamus compaction hook failed; compaction declined and history kept' }
  })
}
