// Measures questions, permission decisions and notices in a Claude Code mod
// (a sandboxed TypeScript hook) using a fake provider, never a real account.
// The runner copies this file into a private plugin before Claude generates types.
import type { Register } from 'claude-code'

export const register: Register = (on) => {
  let uiOverride: string | undefined
  let decisionOverride: string | undefined
  on('session.start', async ($, e, next) => {
    await $.command.register({ name: 'probe-pane', description: 'Open the local fixture input pane' })
    return next(e)
  })
  on('command.run', { command: 'probe-pane' }, async ($) => {
    const opened = await $.ui.open({ id: 'probe', title: 'Fixture question', focus: true, closeOnEscape: true, rows: 10 })
    $.ui.log(`PROBE_PANE_COMMAND:${JSON.stringify(opened)}`, { to: 'debug' })
    return { text: 'PROBE_PANE_COMMAND_DONE' }
  })
  on('prompt.submit', async ($, e, next) => {
    uiOverride = /PROBE_UI=([a-z-]+)/.exec(e.text)?.[1]
    decisionOverride = /PROBE_DECISION=([a-z-]+)/.exec(e.text)?.[1]
    if (uiOverride === 'pane') {
      const opened = await $.ui.open({ id: 'probe', title: 'Fixture question', focus: true, closeOnEscape: true, rows: 10 })
      $.ui.log(`PROBE_PANE_OPEN:${JSON.stringify(opened)}`, { to: 'debug' })
    }
    return next(e)
  })
  on('ui.render', { component: 'Pane', surface: 'terminal' }, ($, e) => {
    const { Box, Text, Input, Select, Button } = $.ui.resolve(e)
    return Box({ flexDirection: 'column', children: [
      Text({ children: 'PROBE_PANE_QUESTION' }),
      Input({ key: 'answer', label: 'Fixture answer', onSubmit: (value) => {
        $.ui.log(`PROBE_PANE_INPUT:${value}`, { to: 'debug' })
      } }),
      Select({ key: 'choice', label: 'Fixture choice', options: [
        { value: 'once', label: 'Allow once' }, { value: 'never', label: 'Deny once' },
      ], onSelect: (value) => { $.ui.log(`PROBE_PANE_SELECT:${value}`, { to: 'debug' }) } }),
      Button({ key: 'close', label: 'Close fixture', onPress: () => {
        $.ui.log('PROBE_PANE_BUTTON', { to: 'debug' })
        return $.ui.close({ id: 'probe' })
      } }),
    ] })
  })
  on('ui.close', ($, e, next) => {
    $.ui.log(`PROBE_PANE_CLOSE:${JSON.stringify(e.origin)}`, { to: 'debug' })
    return next(e)
  })
  on('tool.call', { tool: 'mcp__probe__echo' }, async ($, e, next) => {
    const ui = uiOverride ?? await $.env.get('QUESTION_SURFACE_UI')
    $.ui.log(`PROBE_HOOK_START:${ui}`, { to: 'debug' })
    if (ui === 'ask' || ui === 'ask-multi' || ui === 'ask-default') {
      try {
        const answer = await $.ui.ask('May the fixture echo run?', ui === 'ask-default' ? undefined : {
          options: ['Allow once', 'Deny once'], header: 'Fixture', ...(ui === 'ask-multi' ? { multiSelect: true } : {}),
        })
        $.ui.log(`PROBE_ANSWER:${answer}`, { to: 'debug' })
      } catch (error) {
        $.ui.log(`PROBE_ASK_REJECTED:${String(error)}`, { to: 'debug' })
        return { deny: `PROBE_ASK_REJECTED:${String(error)}` }
      }
    }
    if (ui === 'display') {
      $.ui.log('PROBE_TRANSCRIPT_LOG')
      $.ui.toast('PROBE_EPHEMERAL_TOAST', { timeoutMs: 3000 })
      $.ui.status('PROBE_PINNED_STATUS')
      $.clock.after(6000, () => $.ui.status(undefined))
    }
    if (ui === 'draft') {
      const suggestion = await $.prompt.suggest({ text: 'PROBE_SUGGESTED_DRAFT' })
      const filled = await $.prompt.fill({ text: 'PROBE_FILLED_DRAFT' })
      $.ui.log(`PROBE_DRAFT:${JSON.stringify({ suggestion, filled })}`, { to: 'debug' })
    }
    const notice = ui === 'notice' ? $.clock.after(1000, () => {
      $.ui.log('PROBE_NOTICE_ATTEMPT', { to: 'debug' })
      $.ui.notice(e.tool_use_id, 'PROBE_DIALOG_NOTICE')
      $.ui.log('PROBE_NOTICE_RETURNED', { to: 'debug' })
    }) : undefined
    try {
      return await next(e)
    } finally {
      notice?.cancel()
    }
  })
  on('tool.check', { tool: 'mcp__probe__echo' }, async ($, e, next) => {
    const decision = decisionOverride ?? await $.env.get('QUESTION_SURFACE_DECISION')
    const original = await next(e)
    $.ui.log(`PROBE_CHECK:${JSON.stringify(original)}`, { to: 'debug' })
    if (decision === 'allow' || decision === 'deny' || decision === 'ask') {
      return { decision, reason: `PROBE_MOD_${decision.toUpperCase()}_REASON` }
    }
    return original
  })
  on('tool.call', { tool: 'AskUserQuestion' }, async ($, e, next) => {
    const timer = $.clock.after(1000, () => {
      $.ui.log('PROBE_ASK_NOTICE_ATTEMPT', { to: 'debug' })
      $.ui.notice(e.tool_use_id, 'PROBE_ASK_DIALOG_NOTICE')
    })
    try {
      return await next(e)
    } finally {
      timer.cancel()
    }
  })
  on('classic.PreToolUse', { tool: 'mcp__probe__echo' }, async ($, e, next) => {
    const decision = decisionOverride ?? await $.env.get('QUESTION_SURFACE_DECISION')
    if (decision === 'classic-allow') return { allow: true }
    if (decision === 'classic-ask') return { ask: 'PROBE_CLASSIC_ASK_REASON' }
    if (decision === 'classic-deny') return { deny: 'PROBE_CLASSIC_DENY_REASON' }
    return next(e)
  })
  on('classic.PermissionRequest', { tool_name: 'mcp__probe__echo' }, async ($, e, next) => {
    const decision = decisionOverride ?? await $.env.get('QUESTION_SURFACE_DECISION')
    $.ui.log('PROBE_PERMISSION_REQUEST_HOOK', { to: 'debug' })
    if (decision === 'request-allow') return { decision: { behavior: 'allow' } }
    if (decision === 'request-deny') return { decision: { behavior: 'deny', message: 'PROBE_REQUEST_DENY_REASON' } }
    return next(e)
  })
}
