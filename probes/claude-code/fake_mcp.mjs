// A minimal MCP server over streamable HTTP (JSON responses, no server-sent stream), standing
// in for the per-session tool endpoint a harness module would expose to Claude Code.
//
// It records every JSON-RPC call with its headers, so a probe can read which credential
// arrived, which MCP session a call rode on, and what call metadata (`_meta`) Claude Code
// attached to a tool call: the evidence for attributing a call to the head or a subagent.

import http from 'node:http'
import { randomUUID } from 'node:crypto'

export function startFakeMcp({ requiredAuth } = {}) {
  const calls = []
  const sessions = new Set()
  const server = http.createServer((req, res) => {
    const chunks = []
    req.on('data', (c) => chunks.push(c))
    req.on('end', () => {
      const auth = req.headers.authorization
      if (requiredAuth !== undefined && auth !== requiredAuth) {
        calls.push({ refused: true, headers: req.headers })
        res.writeHead(401, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ error: 'unauthorized' }))
        return
      }
      if (req.method === 'GET') {
        res.writeHead(405)
        res.end()
        return
      }
      if (req.method === 'DELETE') {
        res.writeHead(200)
        res.end()
        return
      }
      let msg
      try {
        msg = JSON.parse(Buffer.concat(chunks).toString('utf8'))
      } catch {
        res.writeHead(400)
        res.end()
        return
      }
      const batch = Array.isArray(msg) ? msg : [msg]
      const replies = []
      const headers = { 'content-type': 'application/json' }
      for (const m of batch) {
        calls.push({ method: m.method, params: m.params, path: req.url, headers: req.headers, at: Date.now() })
        if (m.id === undefined) continue
        if (m.method === 'initialize') {
          const sid = randomUUID()
          sessions.add(sid)
          headers['mcp-session-id'] = sid
          replies.push({
            jsonrpc: '2.0',
            id: m.id,
            result: {
              protocolVersion: m.params?.protocolVersion ?? '2025-06-18',
              capabilities: { tools: {} },
              serverInfo: { name: 'probe', version: '0.0.1' },
            },
          })
        } else if (m.method === 'tools/list') {
          replies.push({
            jsonrpc: '2.0',
            id: m.id,
            result: {
              tools: [
                {
                  name: 'echo',
                  description: 'Echo the text back (probe tool).',
                  inputSchema: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'] },
                },
              ],
            },
          })
        } else if (m.method === 'tools/call') {
          replies.push({
            jsonrpc: '2.0',
            id: m.id,
            result: { content: [{ type: 'text', text: `MCP_ECHO ${m.params?.arguments?.text ?? ''}` }] },
          })
        } else {
          replies.push({ jsonrpc: '2.0', id: m.id, result: {} })
        }
      }
      if (replies.length === 0) {
        res.writeHead(202)
        res.end()
        return
      }
      res.writeHead(200, headers)
      res.end(JSON.stringify(Array.isArray(msg) ? replies : replies[0]))
    })
  })
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address()
      resolve({
        url: `http://127.0.0.1:${port}/mcp`,
        calls,
        sessions,
        close: () =>
          new Promise((done) => {
            server.closeAllConnections?.()
            server.close(() => done())
          }),
      })
    })
  })
}
