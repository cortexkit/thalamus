import type { Register } from 'claude-code'
import { loopbackUrl } from './compaction-cut.ts'

// Messages sent into a running Claude Code conversation through the Thalamus gateway.
//
// Prefrontal can send an agent a message while it works. The gateway keeps each one in a
// durable ledger, and this hook collects them and writes them into Claude Code's own
// history, so they persist, survive a resume, and read like any other row:
//
// - after a tool call, a `steer` is appended as a hidden user row. The very next model
//   request carries it beside the tool result, and a tool result is always followed by
//   another request, so the model reads it inside the running turn. Appending anywhere
//   earlier in a step could leave it unread until the next user turn, if that step's
//   reply turns out to be final;
// - when a turn ends, or while no turn runs, every waiting send is submitted as the
//   words of a new turn, text exactly as the gateway holds it.
//
// Each send is handed to this hook once, and the hook reports what became of it: where
// it went (with the stored row's id after an append), that Claude Code refused it so it
// can be handed out again, or that its fate is unknown. A report the gateway did not
// answer is kept and sent again later; the send it is about is never written twice.
//
// None of this may disturb the conversation: every failure is swallowed, and the work
// done around a tool call is cut off after a fixed time, so a tool call always returns
// its own result, unchanged and on time.

type Delivery = 'steer' | 'queue'
type Steer = { send_id: string; delivery: Delivery; text: string }
type Outcome = { as: 'step'; ref: string } | { as: 'turn' } | { as: 'unknown' } | { release: true }
type Report = { session_id: string; agent_id: string | null; send_id: string; outcome: Outcome }

// The parts of `$` this hook uses. Declared here so the helpers below can take the `$`
// of whichever hook is running.
type Host = {
  env: { get(name: string): Promise<string | undefined> }
  fs: { read(path: string): Promise<string | undefined> }
  session: {
    id(): Promise<string>
    version(): Promise<{ version: string }>
    append(args: {
      message: { type: 'user'; content: { type: 'text'; text: string }[] }
      agentId?: string
    }): Promise<{ uuid?: string; deny?: string }>
  }
  http: {
    fetch(
      url: string,
      init: { method: string; headers: Record<string, string>; body: string },
    ): Promise<{ status: number; text: string }>
  }
  prompt: { submit(args: { text: string; asUser: true }): Promise<{ drop?: string } | undefined> }
  clock: {
    sleep(ms: number, options?: { signal?: AbortSignal }): Promise<void>
    every(ms: number, fn: () => void): { cancel(): void }
  }
}

const TAKE_PATH = '/thalamus/v1/steers/take'
const REPORT_PATH = '/thalamus/v1/steers/report'
const UNREPORTED_PATH = '/thalamus/v1/steers/unreported'

// How often a session with no turn running asks the gateway for sends that arrived
// meanwhile. Short, because an idle agent should not sit on a message, and the ask is
// one loopback request that usually finds nothing.
export const IDLE_POLL_MS = 2_000

// The longest steer handling may hold up a tool call, a turn's end or a session start. A
// gateway that stops answering must not stall the agent, so past this the hook returns
// and any send it took but had not yet written is handed back.
export const STEER_DEADLINE_MS = 3_000

class GatewayRefused extends Error {}

// The loader follows `$` only within a module, so credential reads live here as well
// as in the compaction module. Re-read the file to survive gateway credential rotation.
async function gatewayHeaders($: Host): Promise<Record<string, string>> {
  const path = await $.env.get('CK_THALAMUS_PLUGIN_SECRET_FILE')
  if (!path) throw new Error('gateway credential path is unavailable')
  const secret = await $.fs.read(path)
  if (typeof secret !== 'string' || !/^[a-f0-9]{64}$/.test(secret)) {
    throw new Error('gateway credential is unavailable')
  }
  const token = await $.env.get('CK_INSTANCE_TOKEN')
  if (!token) throw new Error('launch credential is unavailable')
  return {
    'content-type': 'application/json',
    'x-thalamus-plugin-secret': secret,
    'x-ck-instance': token,
  }
}

async function post($: Host, path: string, body: unknown): Promise<unknown> {
  const url = loopbackUrl(await $.env.get('ANTHROPIC_BASE_URL'), path)
  const response = await $.http.fetch(url, {
    method: 'POST',
    headers: await gatewayHeaders($),
    body: JSON.stringify(body),
  })
  if (response.status === 409) {
    throw new GatewayRefused(response.text)
  }
  if (response.status < 200 || response.status >= 300) {
    throw new Error(`the gateway answered HTTP ${response.status}`)
  }
  return JSON.parse(response.text)
}

function readSteers(answer: unknown): Steer[] {
  const steers = (answer as { steers?: unknown })?.steers
  if (!Array.isArray(steers)) {
    throw new Error('the gateway answered without a list of steers')
  }
  return steers.filter(
    (s): s is Steer =>
      typeof s?.send_id === 'string' &&
      typeof s?.text === 'string' &&
      (s?.delivery === 'steer' || s?.delivery === 'queue'),
  )
}

function reportKey(sessionId: string, agentId: string | null, sendId: string): string {
  return JSON.stringify([sessionId, agentId, sendId])
}

// What one load of the plugin remembers between hook firings.
type SteerState = {
  // Reports the gateway has not answered yet, oldest first.
  unsent: Report[]
  // Whether a main-conversation turn is running. Sends wait for a step boundary or the
  // turn's end while one is; otherwise the idle timer delivers them.
  turnRunning: boolean
  idleTimer: { cancel(): void } | null
  idleTickRunning: boolean
  // Steer work runs one piece at a time. A report being retried and a take must never
  // overlap: a retried release that lands after a fresh take of the same send would hand
  // that send back while it is being written, and it could then be written twice.
  queue: Promise<unknown>
  // Whether this Claude Code has `$.session.append`, once its version has been read.
  canAppend: boolean | undefined
  // A resumed launch may not be bound until its first provider request.
  needsReconcile: boolean
}

// The earliest Claude Code release `$.session.append` is known in. The hooks module may
// not test for the call itself (Claude Code's loader refuses `$` read as a value), so the
// engine's version decides.
const APPEND_SINCE = [2, 1, 287] as const

export function versionAtLeast(version: string, least: readonly number[]): boolean {
  const parts = /^(\d+)\.(\d+)\.(\d+)/.exec(version)
  if (parts === null) return false
  for (let i = 0; i < least.length; i++) {
    const part = Number(parts[i + 1])
    if (part !== least[i]) return part > least[i]!
  }
  return true
}

async function canAppend(state: SteerState, $: Host): Promise<boolean> {
  if (state.canAppend === undefined) {
    try {
      state.canAppend = versionAtLeast((await $.session.version()).version, APPEND_SINCE)
    } catch {
      // Unknown this time; asked again at the next tool call.
      return false
    }
  }
  return state.canAppend
}

function exclusive<T>(state: SteerState, work: () => Promise<T>): Promise<T> {
  const run = state.queue.then(work, work)
  state.queue = run.catch(() => undefined)
  return run
}

function hasUnsentReport(state: SteerState, sessionId: string, agentId: string | null, sendId: string): boolean {
  const key = reportKey(sessionId, agentId, sendId)
  return state.unsent.some((r) => reportKey(r.session_id, r.agent_id, r.send_id) === key)
}

// Send one report. A refusal (409) is final, since the gateway changed nothing and a
// retry would be refused the same way; anything else that is not an answer keeps the
// report for a later retry.
async function sendReport($: Host, entry: Report): Promise<boolean> {
  try {
    await post($, REPORT_PATH, entry)
    return true
  } catch (error) {
    return error instanceof GatewayRefused
  }
}

async function report(state: SteerState, $: Host, entry: Report): Promise<void> {
  if (!(await sendReport($, entry))) {
    state.unsent.push(entry)
  }
}

// Retry the reports still waiting, in order, stopping at the first the gateway does not
// answer: it is unreachable, and the rest would fail the same way.
async function flushReports(state: SteerState, $: Host): Promise<void> {
  while (state.unsent.length > 0) {
    if (!(await sendReport($, state.unsent[0]!))) {
      return
    }
    state.unsent.shift()
  }
}

async function take($: Host, sessionId: string, agentId: string | null, only?: Delivery): Promise<Steer[]> {
  const body: Record<string, unknown> = { session_id: sessionId, agent_id: agentId }
  if (only !== undefined) body.delivery = only
  return readSteers(await post($, TAKE_PATH, body))
}

// Append each waiting steer of one conversation beside the tool result just produced.
// Queued sends are left for the end of the turn: they belong to the next turn, not this
// one.
async function deliverAtStep(
  state: SteerState,
  $: Host,
  agentId: string | null,
  abandoned: () => boolean,
): Promise<void> {
  if (state.needsReconcile) await reconcile(state, $, abandoned)
  await flushReports(state, $)
  // Older Claude Code builds (2.1.282, for one) have no `$.session.append`. There a steer
  // is left in the ledger for the turn's end rather than taken and lost to a call that
  // cannot run.
  if (abandoned() || !(await canAppend(state, $))) return
  const sessionId = await $.session.id()
  const steers = await take($, sessionId, agentId, 'steer')
  for (const steer of steers) {
    const base = { session_id: sessionId, agent_id: agentId, send_id: steer.send_id }
    if (hasUnsentReport(state, sessionId, agentId, steer.send_id)) continue
    if (abandoned()) {
      await report(state, $, { ...base, outcome: { release: true } })
      continue
    }
    let outcome: Outcome
    try {
      const stored = await $.session.append({
        message: { type: 'user', content: [{ type: 'text', text: steer.text }] },
        ...(agentId === null ? {} : { agentId }),
      })
      if (typeof stored?.deny === 'string') {
        // Refused before anything was stored: the send can go out again.
        outcome = { release: true }
      } else if (typeof stored?.uuid === 'string') {
        outcome = { as: 'step', ref: stored.uuid }
      } else {
        outcome = { as: 'unknown' }
      }
    } catch {
      // The append may or may not have stored the row; only `unknown` is honest.
      outcome = { as: 'unknown' }
    }
    await report(state, $, { ...base, outcome })
  }
}

// Submit every waiting send of the main conversation as a new turn, in the order the
// gateway accepted them.
async function deliverAsTurns(state: SteerState, $: Host, abandoned: () => boolean): Promise<void> {
  if (state.needsReconcile) await reconcile(state, $, abandoned)
  await flushReports(state, $)
  if (abandoned()) return
  const sessionId = await $.session.id()
  const steers = await take($, sessionId, null)
  for (const steer of steers) {
    const base = { session_id: sessionId, agent_id: null, send_id: steer.send_id }
    if (hasUnsentReport(state, sessionId, null, steer.send_id)) continue
    if (abandoned()) {
      await report(state, $, { ...base, outcome: { release: true } })
      continue
    }
    let outcome: Outcome
    try {
      const entered = await $.prompt.submit({ text: steer.text, asUser: true })
      outcome = typeof entered?.drop === 'string' ? { release: true } : { as: 'turn' }
    } catch {
      outcome = { as: 'unknown' }
    }
    await report(state, $, { ...base, outcome })
  }
}

// After a start or a resume: settle the sends a previous run of this hook took and never
// reported. Claude Code's `$.session.messages()` entries carry no row id, so a row cannot
// be tied to the send it came from with the certainty a `ref` claims, and every such send
// is reported `unknown`.
async function reconcile(state: SteerState, $: Host, abandoned: () => boolean): Promise<void> {
  await flushReports(state, $)
  if (abandoned()) return
  const sessionId = await $.session.id()
  const steers = readSteers(await post($, UNREPORTED_PATH, { session_id: sessionId, agent_id: null }))
  for (const steer of steers) {
    if (abandoned()) return
    if (hasUnsentReport(state, sessionId, null, steer.send_id)) continue
    await report(state, $, {
      session_id: sessionId,
      agent_id: null,
      send_id: steer.send_id,
      outcome: { as: 'unknown' },
    })
  }
  state.needsReconcile = false
}

// The pieces of steer work a hook can ask for. Named rather than passed as functions:
// Claude Code's loader follows `$` only into functions declared at the top of the file.
type SteerWork = { kind: 'step'; agentId: string | null } | { kind: 'turns' } | { kind: 'reconcile' }

function runWork(state: SteerState, $: Host, work: SteerWork, abandoned: () => boolean): Promise<void> {
  switch (work.kind) {
    case 'step':
      return deliverAtStep(state, $, work.agentId, abandoned)
    case 'turns':
      return deliverAsTurns(state, $, abandoned)
    case 'reconcile':
      return reconcile(state, $, abandoned)
  }
}

// Run one piece of steer work for at most STEER_DEADLINE_MS of the calling hook's time.
// Past it the hook goes on; the work sees `abandoned()` and hands back what it has not
// written. Failures are swallowed: steering never changes what a hook returns.
async function bounded(state: SteerState, $: Host, work: SteerWork): Promise<void> {
  let abandoned = false
  const stop = new AbortController()
  const done = exclusive(state, () => runWork(state, $, work, () => abandoned)).catch(() => undefined)
  // A wait the host refuses never ends the race; only the deadline passing does.
  let deadline: Promise<void>
  try {
    deadline = $.clock.sleep(STEER_DEADLINE_MS, { signal: stop.signal }).then(
      () => {
        abandoned = true
      },
      () => new Promise<void>(() => {}),
    )
  } catch {
    deadline = new Promise<void>(() => {})
  }
  await Promise.race([done, deadline])
  stop.abort()
}

function stopIdlePolling(state: SteerState, timer: { cancel(): void } | null = state.idleTimer): void {
  if (timer === null) return
  timer.cancel()
  if (state.idleTimer === timer) state.idleTimer = null
}

// While no turn runs, ask the gateway for waiting sends every IDLE_POLL_MS and submit
// them as turns. The timer belongs to the hook that started it and stops when that
// hook's work is abandoned, as well as at a turn's start and the session's end.
function startIdlePolling(state: SteerState, $: Host, signal: AbortSignal): void {
  if (state.idleTimer !== null) return
  const timer = $.clock.every(IDLE_POLL_MS, () => {
    if (state.turnRunning || state.idleTickRunning) return
    state.idleTickRunning = true
    exclusive(state, () => deliverAsTurns(state, $, () => false))
      .catch(() => undefined)
      .finally(() => {
        state.idleTickRunning = false
      })
  })
  state.idleTimer = timer
  signal.addEventListener('abort', () => stopIdlePolling(state, timer), { once: true })
}

export const register: Register = (on) => {
  const state: SteerState = {
    unsent: [],
    turnRunning: false,
    idleTimer: null,
    idleTickRunning: false,
    queue: Promise.resolve(),
    canAppend: undefined,
    needsReconcile: false,
  }

  on('tool.call', async ($, e, next) => {
    const result = await next(e)
    const agentId = e.agentId ?? null
    await bounded(state, $ as unknown as Host, { kind: 'step', agentId })
    return result
  })

  on('turn.start', async ($, e, next) => {
    state.turnRunning = true
    stopIdlePolling(state)
    return next(e)
  })

  on('turn.complete', async ($, e, next) => {
    const result = await next(e)
    // A subagent's turn cannot be continued from here: `$.prompt.submit` starts a turn of
    // the main conversation. A subagent's steers wait for its next tool call; a send
    // queued for a subagent has no turn this hook can start, and stays pending.
    if (e.agentId === undefined) {
      state.turnRunning = false
      await bounded(state, $ as unknown as Host, { kind: 'turns' })
      startIdlePolling(state, $ as unknown as Host, next.signal)
    }
    return result
  })

  on('session.start', async ($, e, next) => {
    const started = await next(e)
    state.turnRunning = false
    state.needsReconcile = true
    await bounded(state, $ as unknown as Host, { kind: 'reconcile' })
    // A session that has never had a turn does not poll yet. Claude Code sends that
    // session's first plugin-submitted turn without the working-directory line the
    // gateway resolves the project from, so the gateway refuses it, while the send was
    // already reported delivered. A resumed session has history and its submitted turns
    // carry the line. A fresh one starts polling at its first turn's end, and sends that
    // arrive before then stay waiting in the ledger.
    let hasHistory = false
    try {
      hasHistory = (await $.session.messages()).length > 0
    } catch {
      // Unknown: wait for the first turn's end, as for a fresh session.
    }
    if (hasHistory) {
      startIdlePolling(state, $ as unknown as Host, next.signal)
    } else {
      stopIdlePolling(state)
    }
    return started
  })

  on('session.end', async ($, e, next) => {
    stopIdlePolling(state)
    return next(e)
  })
}
