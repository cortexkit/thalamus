// A loopback stand-in for the Anthropic Messages API and for the parts of the Thalamus
// gateway the Claude Code mod calls, so a real Claude Code can be measured offline and
// without quota.
//
// It records every request (path, headers, body) and answers /v1/messages from markers in
// the newest user message's text:
//
//   MARK_ERR400            answer HTTP 400 (invalid_request_error), no retry expected
//   MARK_TOOLONG           answer the provider's 400 "prompt is too long" overflow refusal,
//                          once per session and text
//   MARK_HOLD=<ms>         hold the response that long before streaming it
//   MARK_BASH<<cmd>>       answer a Bash tool_use running `cmd`
//   MARK_WRITE             answer a Write tool_use (a permission-gated built-in)
//   MARK_ASK               answer an AskUserQuestion tool_use
//   MARK_MCP=<name>        answer a tool_use of `mcp__probe__<name>`
//   MARK_AGENT             answer an Agent (subagent) tool_use whose prompt is
//                          "SUBTASK MARK_MCP=echo"
//   MARK_USAGE=<tokens>    report that many input tokens in the usage block
//   (anything else)        answer text "ECHO: <tail of the text>"
//
// A message that carries tool results and no marker gets "AFTER_TOOL[<texts>]", where
// <texts> are the plain text blocks that rode in the same user message. That shows where a
// steer landed relative to a tool result.
//
// Gateway paths the mod calls are answered too: /thalamus/v1/steers/{take,report,unreported}
// and /thalamus/v1/compaction-cut. `armSteer` makes the next `take` hand out one send; a
// compaction-cut answer can be set with `setCut`.

import http from 'node:http'

const SYSTEM_REMINDER = /^\s*<system-reminder>/

function textBlocks(message) {
  if (message === undefined) return []
  if (typeof message.content === 'string') return [message.content]
  return message.content.filter((b) => b.type === 'text').map((b) => b.text)
}

function plainTexts(message) {
  return textBlocks(message).filter((t) => !SYSTEM_REMINDER.test(t))
}

function hasToolResult(message) {
  return Array.isArray(message?.content) && message.content.some((b) => b.type === 'tool_result')
}

export function markerDropCall(body, marker) {
  const tools = (body.tools ?? []).filter((t) => /(?:^|__)magic-context_ctx_reduce$/.test(t.name))
  const tags = new Set()
  function visit(value) {
    if (typeof value === 'string' && value.includes(marker)) {
      const tag = /^\s*§(\d+)§ /.exec(value)
      if (!tag) throw new Error('missing_rendered_tag')
      tags.add(tag[1])
    } else if (Array.isArray(value)) value.forEach(visit)
    else if (value && typeof value === 'object') Object.values(value).forEach(visit)
  }
  for (const message of body.messages ?? []) {
    if (Array.isArray(message.content)) {
      for (const block of message.content) if (block.type === 'tool_result') visit(block.content)
    }
  }
  if (tags.size !== 1 || tools.length !== 1) throw new Error('missing_rendered_tag')
  return { name: tools[0].name, input: { drop: [...tags][0] } }
}

export function startFakeProvider({ port = 0, log = () => {}, liveStep = null, observeRequest = () => {} } = {}) {
  const requests = []
  const gateway = { takes: [], reports: [], unreported: [], cuts: [] }
  let armedSteers = []
  let cutAnswer = { decline: 'probe declines' }
  let counter = 0
  const holds = new Set()
  const tooLongRefused = new Set()
  let markerRead = null
  let markerReadObserved = false
  let markerDropped = false

  function respondMessage(res, body, req, record) {
    // A client that drops the connection before the reply ended aborted this request.
    res.on('close', () => {
      if (!res.writableEnded) record.aborted = true
    })
    const messages = body.messages ?? []
    // Claude Code 2.1.291 sends its environment block as an in-array system message after
    // the prompt on 5.x models, so the newest user message carries the markers.
    const last = [...messages].reverse().find((m) => m.role === 'user') ?? messages[messages.length - 1]
    const texts = plainTexts(last)
    // Markers are read from the newest text block only: Claude Code merges a user message
    // that got no reply (after a provider error, say) into the next one, and an old marker
    // must not fire again.
    const joined = texts.length > 0 ? texts[texts.length - 1] : ''
    const allText = textBlocks(last).join('\n')
    const n = ++counter
    const usageMatch = /MARK_USAGE=(\d+)/.exec(allText)
    // The gateway estimates each request's token count from the bytes-per-token ratio of
    // the conversation's previous usage, and Magic Context schedules rewriting passes from
    // that estimate. A fixed 50 would make every request look tiny, so the drop scenario
    // never reaches a rewriting pass. It reports about 4 bytes per token instead, roughly
    // what real Claude Code requests measure; other scenarios keep the fixed value.
    const inputTokens = usageMatch ? Number(usageMatch[1])
      : liveStep?.marker ? Math.ceil(JSON.stringify(body).length / 4) : 50
    let content
    let stop = 'end_turn'
    if (/MARK_ERR400/.test(joined)) {
      res.writeHead(400, { 'content-type': 'application/json' })
      res.end(
        JSON.stringify({
          type: 'error',
          error: { type: 'invalid_request_error', message: 'PROBE_FAILURE requested by marker' },
        }),
      )
      return
    }
    const tooLongKey = `${req.headers['x-claude-code-session-id'] ?? ''}\u241f${joined}`
    if (/MARK_TOOLONG/.test(joined) && !hasToolResult(last) && !tooLongRefused.has(tooLongKey)) {
      // Refused once per session and text, so a retry after a compaction can succeed.
      tooLongRefused.add(tooLongKey)
      // The provider's context-overflow refusal, in its real wording.
      res.writeHead(400, { 'content-type': 'application/json' })
      res.end(
        JSON.stringify({
          type: 'error',
          error: { type: 'invalid_request_error', message: 'prompt is too long: 210000 tokens > 200000 maximum' },
        }),
      )
      return
    }
    const bash = /MARK_BASH<<([\s\S]*?)>>/.exec(joined)
    const mcp = /MARK_MCP=([a-z_]+)/.exec(joined)
    const toolId = `toolu_probe_${String(n).padStart(4, '0')}`
    if (liveStep) {
      const calls = messages.flatMap((m) => Array.isArray(m.content) ? m.content : [])
        .filter((b) => b.type === 'tool_use')
      const read = calls.find((b) => b.name === 'Read')
      const reduced = calls.some((b) => b.name === 'mcp__subc__magic-context_ctx_reduce')
      // The gateway can put a system message after the user's prompt or tool result.
      // Scenario dispatch must inspect the newest user, not the last array element.
      const scenarioUser = [...messages].reverse().find((m) => m.role === 'user')
      const scenarioText = textBlocks(scenarioUser).join('\n')
      const result = messages.flatMap((m) => Array.isArray(m.content) ? m.content : [])
        .find((b) => b.type === 'tool_result' && b.tool_use_id === markerRead)
      if (liveStep.marker && result && JSON.stringify(result).includes(liveStep.marker)) markerReadObserved = true
      if (liveStep.marker && markerRead && !markerReadObserved) {
        res.writeHead(422, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ type: 'error', error: { type: 'missing_marker_read_result' } }))
        return
      }
      if (liveStep.marker && !markerRead && /LIVE_STEP_CHECK_READ/.test(scenarioText)) {
        const tools = (body.tools ?? []).filter((t) => t.name === 'Read')
        if (tools.length !== 1) {
          res.writeHead(422, { 'content-type': 'application/json' })
          res.end(JSON.stringify({ type: 'error', error: { type: 'missing_read_tool' } }))
          return
        }
        markerRead = toolId
        content = [{ type: 'tool_use', id: toolId, name: tools[0].name, input: { file_path: liveStep.filePath } }]
        stop = 'tool_use'
      } else if (liveStep.marker && !markerDropped && /LIVE_DROP_CHECK_DROP/.test(scenarioText)) {
        try {
          content = [{ type: 'tool_use', id: toolId, ...markerDropCall(body, liveStep.marker) }]
          markerDropped = true
          stop = 'tool_use'
        } catch {
          res.writeHead(422, { 'content-type': 'application/json' })
          res.end(JSON.stringify({ type: 'error', error: { type: 'missing_rendered_tag' } }))
          return
        }
      } else if (liveStep.marker && /LIVE_DROP_FILLER_READ/.test(scenarioText)
          && !calls.some((b) => b.input?.file_path?.endsWith('/' + /read only the file (\S+) once/.exec(scenarioText)?.[1]))) {
        // A filler turn reads its one named file. Magic Context protects the newest
        // three tool calls from drops, so these reads let a queued drop of the earlier
        // marker read apply.
        const name = /read only the file (\S+) once/.exec(scenarioText)[1]
        content = [{ type: 'tool_use', id: toolId, name: 'Read',
          input: { file_path: liveStep.filePath.replace(/[^/]+$/, name) } }]
        stop = 'tool_use'
      } else if (!liveStep.marker && !read && /LIVE_STEP_CHECK_READ/.test(JSON.stringify(messages))) {
        content = [{ type: 'tool_use', id: toolId, name: 'Read', input: { file_path: liveStep.filePath } }]
        stop = 'tool_use'
      } else if (!liveStep.marker && liveStep.withDrop && read && !reduced) {
        const result = messages.flatMap((m) => Array.isArray(m.content) ? m.content : [])
          .find((b) => b.type === 'tool_result' && b.tool_use_id === read.id)
        const tag = /§(\d+)§/.exec(JSON.stringify(result))
        if (!tag) {
          res.writeHead(422, { 'content-type': 'application/json' })
          res.end(JSON.stringify({ type: 'error', error: { type: 'missing_rendered_tag' } }))
          return
        }
        content = [{ type: 'tool_use', id: toolId, name: 'mcp__subc__magic-context_ctx_reduce', input: { drop: tag[1] } }]
        stop = 'tool_use'
      } else {
        // Later requests replay this signature after the Read result. Rewriting that
        // result must therefore either preserve the signature or deliberately omit it.
        content = [{ type: 'thinking', thinking: 'Private synthetic reasoning.', signature: 'fake-signature-not-anthropic' },
          { type: 'text', text: 'Private synthetic answer.' }]
      }
    } else if (bash) {
      content = [{ type: 'tool_use', id: toolId, name: 'Bash', input: { command: bash[1], description: 'probe' } }]
      stop = 'tool_use'
    } else if (/MARK_WRITE/.test(joined)) {
      content = [
        { type: 'tool_use', id: toolId, name: 'Write', input: { file_path: `${body.__cwd ?? '/tmp'}/probe-written.txt`, content: 'probe\n' } },
      ]
      stop = 'tool_use'
    } else if (/MARK_ASK/.test(joined)) {
      content = [
        {
          type: 'tool_use',
          id: toolId,
          name: 'AskUserQuestion',
          input: {
            questions: [
              {
                question: 'Which colour?',
                header: 'Colour',
                multiSelect: false,
                options: [
                  { label: 'Red', description: 'red' },
                  { label: 'Blue', description: 'blue' },
                ],
              },
            ],
          },
        },
      ]
      stop = 'tool_use'
    } else if (mcp) {
      content = [{ type: 'tool_use', id: toolId, name: `mcp__probe__${mcp[1]}`, input: { text: `call-${n}` } }]
      stop = 'tool_use'
    } else if (/MARK_AGENT/.test(joined)) {
      content = [
        {
          type: 'tool_use',
          id: toolId,
          name: 'Agent',
          input: { description: 'probe sub', prompt: 'SUBTASK MARK_MCP=echo', subagent_type: 'general-purpose' },
        },
      ]
      stop = 'tool_use'
    } else if (hasToolResult(last)) {
      content = [{ type: 'text', text: `AFTER_TOOL[${texts.join(' | ')}]` }]
    } else {
      content = [{ type: 'text', text: `ECHO: ${joined.slice(-80)}` }]
    }
    const hold = /MARK_HOLD=(\d+)/.exec(joined)
    const delay = hold && !hasToolResult(last) ? Number(hold[1]) : 0
    const message = {
      id: `msg_probe_${n}`,
      type: 'message',
      role: 'assistant',
      model: body.model,
      content,
      stop_reason: stop,
      stop_sequence: null,
      usage: { input_tokens: inputTokens, output_tokens: 5, cache_creation_input_tokens: 0, cache_read_input_tokens: 0 },
    }
    const send = () => {
      holds.delete(res)
      if (res.destroyed) return
      if (!body.stream) {
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end(JSON.stringify(message))
        return
      }
      res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' })
      const ev = (type, data) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`)
      ev('message_start', { message: { ...message, content: [], stop_reason: null, usage: { ...message.usage, output_tokens: 1 } } })
      content.forEach((block, index) => {
        if (block.type === 'text') {
          ev('content_block_start', { index, content_block: { type: 'text', text: '' } })
          ev('content_block_delta', { index, delta: { type: 'text_delta', text: block.text } })
        } else if (block.type === 'thinking') {
          ev('content_block_start', { index, content_block: { type: 'thinking', thinking: '' } })
          ev('content_block_delta', { index, delta: { type: 'thinking_delta', thinking: block.thinking } })
          ev('content_block_delta', { index, delta: { type: 'signature_delta', signature: block.signature } })
        } else {
          ev('content_block_start', { index, content_block: { type: 'tool_use', id: block.id, name: block.name, input: {} } })
          ev('content_block_delta', { index, delta: { type: 'input_json_delta', partial_json: JSON.stringify(block.input) } })
        }
        ev('content_block_stop', { index })
      })
      ev('message_delta', { delta: { stop_reason: stop, stop_sequence: null }, usage: { ...message.usage, output_tokens: 5 } })
      ev('message_stop', {})
      res.end()
    }
    if (delay > 0 && body.stream && content.length === 1 && content[0].type === 'text') {
      // Start streaming at once and hold the rest, so the client is mid-stream (receiving a
      // reply) for the whole hold, which is when a steer is most likely to arrive.
      holds.add(res)
      res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' })
      const ev = (type, data) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`)
      ev('message_start', { message: { ...message, content: [], stop_reason: null, usage: { ...message.usage, output_tokens: 1 } } })
      ev('content_block_start', { index: 0, content_block: { type: 'text', text: '' } })
      ev('content_block_delta', { index: 0, delta: { type: 'text_delta', text: 'HELD ' } })
      setTimeout(() => {
        holds.delete(res)
        if (res.destroyed || res.writableEnded) return
        ev('content_block_delta', { index: 0, delta: { type: 'text_delta', text: content[0].text } })
        ev('content_block_stop', { index: 0 })
        ev('message_delta', { delta: { stop_reason: stop, stop_sequence: null }, usage: { ...message.usage, output_tokens: 5 } })
        ev('message_stop', {})
        res.end()
      }, delay)
    } else if (delay > 0) {
      holds.add(res)
      setTimeout(send, delay)
    } else {
      send()
    }
    log(`REQ ${n} ${req.url} last=${JSON.stringify(joined.slice(0, 120))} -> ${content.map((b) => b.type === 'text' ? 'text' : b.name).join(',')}${delay ? ` held ${delay}ms` : ''}`)
  }

  function gatewayAnswer(path, body, res) {
    let answer
    if (path.endsWith('/steers/take')) {
      gateway.takes.push(body)
      const wanted = body.delivery
      const out = armedSteers.filter((s) => wanted === undefined || s.delivery === wanted)
      armedSteers = armedSteers.filter((s) => !out.includes(s))
      answer = { steers: out }
    } else if (path.endsWith('/steers/report')) {
      gateway.reports.push(body)
      answer = { ok: true }
    } else if (path.endsWith('/steers/unreported')) {
      gateway.unreported.push(body)
      answer = { steers: [] }
    } else if (path.endsWith('/compaction-cut')) {
      gateway.cuts.push(body)
      answer = typeof cutAnswer === 'function' ? cutAnswer(body) : cutAnswer
    } else {
      res.writeHead(404)
      res.end('{}')
      return
    }
    res.writeHead(200, { 'content-type': 'application/json' })
    res.end(JSON.stringify(answer))
  }

  const server = http.createServer((req, res) => {
    const chunks = []
    req.on('data', (c) => chunks.push(c))
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8')
      let body = {}
      try {
        body = raw.length > 0 ? JSON.parse(raw) : {}
      } catch {
        body = { __unparsed: raw }
      }
      const path = (req.url ?? '').split('?')[0]
      const record = { at: Date.now(), method: req.method, path, headers: req.headers, body }
      requests.push(record)
      observeRequest(record, raw)
      if (path.startsWith('/thalamus/')) return gatewayAnswer(path, body, res)
      if (path === '/v1/messages/count_tokens') {
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ input_tokens: 50 }))
        return
      }
      if (path === '/v1/messages' && req.method === 'POST') return respondMessage(res, body, req, record)
      res.writeHead(404, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ type: 'error', error: { type: 'not_found_error', message: 'probe fake' } }))
    })
  })

  return new Promise((resolve) => {
    server.listen(port, '127.0.0.1', () => {
      const address = server.address()
      resolve({
        url: `http://127.0.0.1:${address.port}`,
        port: address.port,
        requests,
        gateway,
        messageRequests: () => requests.filter((r) => r.path === '/v1/messages'),
        armSteer: (steer) => armedSteers.push(steer),
        setCut: (answer) => {
          cutAnswer = answer
        },
        close: () =>
          new Promise((done) => {
            for (const res of holds) res.destroy()
            server.closeAllConnections?.()
            server.close(() => done())
          }),
      })
    })
  })
}
