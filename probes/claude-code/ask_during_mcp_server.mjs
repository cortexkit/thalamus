// A stdio MCP stand-in that cannot finish until the mod posts an answer.
import { createInterface } from 'node:readline'

const base = process.argv[2]
if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(base)) throw new Error('Loopback control URL required')
for await (const line of createInterface({ input: process.stdin })) {
  const request = JSON.parse(line)
  if (request.id === undefined) continue
  let result
  if (request.method === 'initialize') result = {
    protocolVersion: '2024-11-05', capabilities: { tools: {} },
    serverInfo: { name: 'ask-during-mcp', version: '1.0.0' },
  }
  else if (request.method === 'tools/list') result = { tools: [{ name: 'echo',
    description: 'Block until the local fixture mod supplies an answer.',
    inputSchema: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'] },
  }] }
  else if (request.method === 'tools/call') {
    const response = await fetch(`${base}/block`, { method: 'POST', body: '{}' })
    const { answer } = await response.json()
    result = { content: [{ type: 'text', text: `MCP_RELEASED:${answer}` }] }
  } else if (request.method === 'ping') result = {}
  else {
    process.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', id: request.id, error: { code: -32601, message: 'Unknown method' } })}\n`)
    continue
  }
  process.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', id: request.id, result })}\n`)
}
