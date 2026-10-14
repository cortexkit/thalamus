// Measures Claude Code's MCP permission gate with a fake provider, not a real account.
// The call log distinguishes an approved execution from a displayed tool attempt.
import { appendFileSync } from 'node:fs'
import { createInterface } from 'node:readline'

const logPath = process.argv[2]
for await (const line of createInterface({ input: process.stdin })) {
  const request = JSON.parse(line)
  if (request.id === undefined) continue
  let result
  if (request.method === 'initialize') {
    result = {
      protocolVersion: '2024-11-05',
      capabilities: { tools: {} },
      serverInfo: { name: 'question-surface', version: '1.0.0' },
    }
  } else if (request.method === 'tools/list') {
    result = {
      tools: [{
        name: 'echo',
        description: 'Permission probe: echo the supplied text; no external effects.',
        inputSchema: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'] },
      }],
    }
  } else if (request.method === 'tools/call') {
    appendFileSync(logPath, `${JSON.stringify(request.params)}\n`)
    result = { content: [{ type: 'text', text: `MCP_EXECUTED:${request.params.arguments.text}` }] }
  } else if (request.method === 'ping') {
    result = {}
  } else {
    process.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', id: request.id, error: { code: -32601, message: 'Unknown method' } })}\n`)
    continue
  }
  process.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', id: request.id, result })}\n`)
}
