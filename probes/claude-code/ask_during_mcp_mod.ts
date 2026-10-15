// Copied into a private plugin so Claude Code generates its own declarations.
import type { CoreEngineInterface, Register } from 'claude-code'

async function report($: CoreEngineInterface, base: string, kind: string, data: Record<string, unknown> = {}) {
  $.ui.log(`ASK_PROBE:${JSON.stringify({ kind, ...data })}`, { to: 'debug' })
  await $.http.fetch(`${base}/event`, { method: 'POST', body: JSON.stringify({ kind, ...data }) })
}

async function outsideLoop($: CoreEngineInterface, base: string) {
  await report($, base, 'outside-wait-start')
  await $.http.fetch(`${base}/wait`)
  const started = Date.now()
  await report($, base, 'outside-ask-start')
  try {
    const answer = await $.ui.ask('Release the blocked fixture?', ['Release fixture', 'Deny fixture'])
    await report($, base, 'outside-ask-answer', { answer, elapsedMs: Date.now() - started })
    await $.http.fetch(`${base}/answer`, { method: 'POST', body: JSON.stringify({ answer }) })
  } catch (error) {
    await report($, base, 'outside-ask-error', { error: String(error), elapsedMs: Date.now() - started })
    await $.http.fetch(`${base}/answer`, { method: 'POST', body: JSON.stringify({ answer: `ERROR:${String(error)}` }) })
  }
}

export const register: Register = (on) => {
  let base = ''
  let placement = ''
  on('session.start', async ($, e, next) => {
    base = await $.env.get('ASK_PROBE_URL') ?? ''
    placement = await $.env.get('ASK_PROBE_PLACEMENT') ?? ''
    await report($, base, 'session-mode', { isInteractive: e.isInteractive, surface: e.surface, surfaces: await $.session.surfaces() })
    const result = await next(e)
    await report($, base, 'session-start-returning')
    if (placement === 'outside') {
      // Do not return the waiter promise: session.start must finish so tools can run.
      // The HTTP /wait response signals that the stdio tool is blocked at /block,
      // awaiting an answer. The detached waiter can then ask during tool execution.
      void outsideLoop($, base).catch(error => $.ui.log(`ASK_PROBE_LOOP_ERROR:${String(error)}`, { to: 'debug' }))
    }
    return result
  })
  on('tool.call', { tool: 'mcp__probe__echo' }, async ($, e, next) => {
    if (placement === 'inside') {
      const started = Date.now()
      await report($, base, 'inside-ask-start')
      try {
        const answer = await $.ui.ask('Release the blocked fixture?', ['Release fixture', 'Deny fixture'])
        await report($, base, 'inside-ask-answer', { answer, elapsedMs: Date.now() - started })
        await $.http.fetch(`${base}/answer`, { method: 'POST', body: JSON.stringify({ answer }) })
      } catch (error) {
        await report($, base, 'inside-ask-error', { error: String(error), elapsedMs: Date.now() - started })
        return { deny: String(error) }
      }
    }
    return next(e)
  })
}
