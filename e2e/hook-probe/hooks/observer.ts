import type { Register } from 'claude-code'

// Records that a compaction reached a function hook, and returns the engine's own result
// untouched.
//
// This exists to answer one question the offline spike could not: whether `session.compact`
// fires in a REAL session, with the trigger, the subagent identity and the message handles
// the declarations promise. Everything else about the hooks split waits on that.
//
// Delegating to `next` and returning what it produced is what makes it safe to leave
// installed while other stages run. The conversation compacts exactly as it would without
// the plugin, so assertions about compaction elsewhere in this suite still measure the
// engine. A probe that returned its own `{messages}` would be measuring a compaction it
// had itself replaced, and would silently invalidate every stage beside it.
//
// Written through `$.fs.write` because a hooks module may import only `claude-code` and
// its own relative files; `node:fs` is refused at validation. Anything a hook reports to
// another process therefore travels on a channel the engine provides, which is a property
// of the whole split rather than a detail of this probe.
export const register: Register = (on) => {
  on('session.compact', async ($, e, next) => {
    const core = await next(e)
    const sink = '/state/work/hook-probe.jsonl'
    const record = {
      saw: 'session.compact',
      trigger: e.trigger,
      agentId: e.agentId ?? null,
      hasInstructions: typeof e.instructions === 'string',
      messageCount: e.messages.length,
      // Identity handed over rather than synthesised from content: the property the whole
      // split rests on. Counted here from a live session rather than a test fixture,
      // where the handles were ones the test itself supplied.
      handlesPresent: e.messages.filter((m) => m.handle != null).length,
      // What the engine would have done unaided. Recorded so the run can show the probe
      // returned exactly this, rather than asserting non-interference from the source.
      coreSkipped: 'skip' in core ? core.skip : null,
      coreMessages: 'messages' in core ? core.messages.length : null,
      coreHandles:
        'messages' in core ? core.messages.map((m: { handle?: string }) => m.handle ?? null) : [],
      // Enough of each returned message to find it again in a provider request body.
      //
      // The question this run exists to settle is not only whether the hook fires, but
      // whether the array it returns is the array the successor conversation runs on --
      // a different property, one call later, and the one the preservation contract
      // turns on. Recording a prefix and a length makes that checkable from outside
      // without copying whole conversations into a log.
      //
      // A prefix rather than a digest because a hooks module cannot import `node:crypto`
      // any more than it can import `node:fs`; the engine's surface is all there is.
      coreShape:
        'messages' in core
          ? core.messages.map((m: { role?: string; text?: string }) => ({
              role: m.role ?? null,
              len: (m.text ?? '').length,
              head: (m.text ?? '').slice(0, 64),
            }))
          : [],
      atMs: Date.now(),
    }
    // Read-modify-write, because the engine offers whole-file writes rather than appends.
    // Safe only while one harness process compacts at a time; a second concurrent writer
    // would lose records here. Stated at the write because nothing at the reader could
    // distinguish a lost record from a compaction that never happened.
    let prior = ''
    try {
      prior = (await $.fs.read(sink)).text ?? ''
    } catch {
      prior = ''
    }
    await $.fs.write(sink, prior + JSON.stringify(record) + '\n')
    return core
  })
}
