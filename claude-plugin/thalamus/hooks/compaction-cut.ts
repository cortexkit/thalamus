import type { Register } from 'claude-code'

// Claude Code compaction through the Thalamus gateway.
//
// Claude Code keeps its own copy of the conversation and compacts it at its own
// threshold. Summarising would drop the newest messages, which Magic Context (behind
// the gateway) has not folded into its history yet. So this hook never summarises: it
// asks the gateway where to cut, and returns one boundary message followed by every
// message from the cut onward. The gateway only cuts at or before Magic Context's fold
// boundary, so nothing is dropped that Magic Context does not already hold.
//
// Anything short of a cut declines the compaction with `{ skip }`: Claude Code then
// keeps its whole history, which loses nothing. That includes every failure, through
// the `.catch` below; a hook that throws without it would hand the compaction to Claude
// Code's own summariser, which is exactly what this plugin exists to prevent.
//
// The plugin never starts a compaction itself. Claude Code's threshold decides when.

type ToolUse = { tool_use_id: string }
type Message = {
  role: 'user' | 'assistant'
  text: string
  toolUses: readonly ToolUse[]
  toolResults?: readonly ToolUse[]
  handle?: string
}

const CUT_PATH = '/thalamus/v1/compaction-cut'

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
  }))
}

export const register: Register = (on) => {
  on('session.compact', async ($, e) => {
    // A precompute runs ahead of the compaction it is for, over a conversation that may
    // have moved on by then. Cuts are computed when they apply instead.
    if (e.trigger === 'precompute') {
      return { skip: 'Thalamus cuts when a compaction applies, not ahead of time' }
    }
    const url = cutUrl(await $.env.get('ANTHROPIC_BASE_URL'))
    const messages = e.messages as readonly Message[]
    const response = await $.http.fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        session_id: await $.session.id(),
        agent_id: e.agentId ?? null,
        trigger: e.trigger,
        messages: cutRequestMessages(messages),
      }),
    })
    if (!response.ok) {
      throw new Error(`the gateway answered HTTP ${response.status}`)
    }
    const answer = JSON.parse(response.text)
    if (answer !== null && typeof answer === 'object' && answer.cut) {
      const { index, boundary_text: boundaryText } = answer.cut
      // A cut must remove something and keep something; anything else is not a cut this
      // hook can install safely.
      if (
        !Number.isInteger(index) ||
        index < 1 ||
        index >= messages.length ||
        typeof boundaryText !== 'string' ||
        boundaryText.length === 0
      ) {
        throw new Error(`the gateway answered an unusable cut: ${response.text}`)
      }
      // The kept messages keep their engine handles, so Claude Code keeps them as its own,
      // whole. The boundary is new and plain text; the gateway recognises it by its bytes.
      return {
        messages: [{ role: 'user' as const, text: boundaryText, toolUses: [] }, ...messages.slice(index)],
      }
    }
    if (answer !== null && typeof answer === 'object' && typeof answer.decline === 'string') {
      return { skip: `Thalamus declined this compaction: ${answer.decline}` }
    }
    throw new Error(`the gateway answered neither a cut nor a decline: ${response.text}`)
  }).catch(async () => {
    return { skip: 'Thalamus compaction hook failed; compaction declined and history kept' }
  })
}
