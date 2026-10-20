import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { locateBlocks, snapshotTree } from './reminder_live_probe.mjs'
import { startFakeProvider } from './fake_provider.mjs'

test('fake model reads tool markers from the newest user before a trailing Environment message', async () => {
  const provider = await startFakeProvider()
  try {
    const response = await fetch(provider.url + '/v1/messages', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'claude-sonnet-5-5', stream: false, messages: [
        { role: 'user', content: 'MARK_BASH<<printf probe>>' },
        { role: 'system', content: 'Environment: private probe project' },
      ] }),
    })
    assert.equal(response.status, 200)
    const answer = await response.json()
    assert.equal(answer.stop_reason, 'tool_use')
    assert.equal(answer.content[0].type, 'tool_use')
    assert.equal(answer.content[0].name, 'Bash')
    assert.equal(answer.content[0].input.command, 'printf probe')
  } finally { await provider.close() }
})

test('native and model observations preserve byte identity and block position separately', () => {
  const text = '\n\n<system-reminder>\n24k tokens\n</system-reminder>'
  const native = [{ role: 'user', content: [{ type: 'tool_result', tool_use_id: 'call', content: 'done' }, { type: 'text', text }] }]
  const [raw] = locateBlocks(native, text)
  assert.equal(raw.exact, true)
  assert.equal(raw.blockIndex, 1)
  assert.equal(raw.position, 'text_block_in_tool_result_message')
  assert.deepEqual(raw.toolResultBlockIndices, [0])
  const [rendered] = locateBlocks([{ role: 'user', content: [{ type: 'text', text: '§12§ ' + text }] }], text)
  assert.equal(rendered.exact, false)
  assert.equal(rendered.tagNumber, '12')
  assert.equal(rendered.position, 'own_message')
  assert.equal(Buffer.from(rendered.utf8Base64, 'base64').toString(), '§12§ ' + text)
  assert.deepEqual(locateBlocks(native, text + '\n'), [])
})

test('operator snapshots detect content changes and never follow symlinks', () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'reminder-probe-test-'))
  try {
    const tree = path.join(root, 'operator')
    const outside = path.join(root, 'outside')
    fs.mkdirSync(tree)
    fs.writeFileSync(outside, 'untouched')
    fs.writeFileSync(path.join(tree, 'config'), 'before')
    fs.symlinkSync(outside, path.join(tree, 'launcher'))
    const before = snapshotTree(tree)
    assert.equal(snapshotTree(tree), before)
    fs.writeFileSync(outside, 'external content is not followed')
    assert.equal(snapshotTree(tree), before)
    fs.writeFileSync(path.join(tree, 'config'), 'after')
    assert.notEqual(snapshotTree(tree), before)
    const missing = path.join(root, 'absent')
    assert.equal(snapshotTree(missing), snapshotTree(missing))
  } finally { fs.rmSync(root, { recursive: true, force: true }) }
})
