// Checks and summarizes private Claude Code question probes made with the fake provider.
// Both the model request bodies and saved transcript are inspected; debug logs are separate.
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const runtime = path.join(path.dirname(fileURLToPath(import.meta.url)), '.question-surface-runtime')
const names = process.argv.slice(2)
assert(names.length > 0, 'Supply completed case names from question_surface_probe.mjs')
let checks = 0
function check(value, message) {
  assert(value, message)
  checks++
}
function jsonlFiles(dir) {
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const file = path.join(dir, entry.name)
    return entry.isDirectory() ? jsonlFiles(file) : entry.name.endsWith('.jsonl') ? [file] : []
  })
}
for (const name of names) {
  check(/^[a-z0-9-]+$/.test(name), 'Invalid case name')
  const root = path.join(runtime, name)
  const read = (file) => fs.readFileSync(path.join(root, file), 'utf8')
  const launch = JSON.parse(read('launch.json'))
  const requests = JSON.parse(read('requests.json'))
  const messages = requests.filter((request) => request.path === '/v1/messages')
  const calls = fs.existsSync(path.join(root, 'mcp-calls.jsonl')) ? read('mcp-calls.jsonl').trim().split('\n').length : 0
  check(JSON.parse(read('exit.json')).code === 0, `${name}: Claude did not exit cleanly`)
  const endpoint = new URL(launch.env.ANTHROPIC_BASE_URL)
  check(endpoint.hostname === '127.0.0.1' && endpoint.port !== '8378', `${name}: provider is not private loopback`)
  check(messages.length > 0, `${name}: no model request captured`)
  check(requests.every((request) => request.path.startsWith('/v1/messages')), `${name}: unexpected provider endpoint`)
  check(launch.env.ANTHROPIC_API_KEY === 'sk-ant-question-surface-dummy', `${name}: not the dummy key`)
  const headless = fs.existsSync(path.join(root, 'stdout.jsonl'))
  const frames = headless ? read('stdout.jsonl').trim().split('\n').map(JSON.parse) : []
  if (headless) {
    const init = frames.find((frame) => frame.subtype === 'init')
    check(init?.claude_code_version === '2.1.291', `${name}: version changed; remeasure before interpreting`)
    check(!init.plugin_errors?.length && init.plugins.some((plugin) => plugin.name === 'question-surface'), `${name}: mod did not load`)
  }
  const transcriptFiles = jsonlFiles(path.join(root, 'config/projects'))
  check(transcriptFiles.length > 0, `${name}: no transcript files found`)
  const transcript = transcriptFiles.map((file) => fs.readFileSync(file, 'utf8')).join('\n')
  const model = JSON.stringify(messages.map((request) => request.body.messages))
  const sentinels = ['PROBE_TRANSCRIPT_LOG', 'PROBE_EPHEMERAL_TOAST', 'PROBE_PINNED_STATUS', 'PROBE_ASK_DIALOG_NOTICE', 'PROBE_DIALOG_NOTICE']
  const markers = Object.fromEntries(sentinels.map((text) => [text, { model: model.includes(text), transcript: transcript.includes(text) }]))
  if (calls > 0) {
    check(model.includes('MCP_EXECUTED:'), `${name}: executed call not sent to the model`)
    check(transcript.includes('MCP_EXECUTED:'), `${name}: executed call not saved to transcript`)
  }
  const errors = frames.filter((frame) => frame.type === 'user').flatMap((frame) => frame.message.content)
    .filter((block) => block.type === 'tool_result' && block.is_error).map((block) => block.content)
  console.log(JSON.stringify({ case: name, modelRequests: messages.length, calls, errors, ui: frames.filter((frame) => frame.subtype?.startsWith('ui_')).map((frame) => frame.subtype), markers }))
}
console.log(`Node ${process.version}: ${checks} evidence checks passed across ${names.length} cases`)
