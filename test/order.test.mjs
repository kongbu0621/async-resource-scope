import { test } from 'node:test'
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'

const fixture = fileURLToPath(new URL('./fixtures/order.mjs', import.meta.url))
function isolated(mode, phase, gap) {
  const args = ['--unhandled-rejections=strict', fixture, mode, String(phase), String(gap)]
  const result = spawnSync(process.execPath, args, { encoding: 'utf8', timeout: 10000 })
  if (result.error) throw result.error
  assert.equal(result.status, 0, result.stderr)
  assert.equal(result.stdout.trim(), 'drained')
}

for (const phase of [0, 100, 150]) {
  for (const mode of ['late', 'fail'])
    test(`delayed delivery at phase ${phase}, ${mode}`, () => isolated(mode, phase))
}
for (const phase of [100, 200]) {
  for (let gap = 0; gap <= 5; gap++)
    test(`success then close at phase ${phase} after ${gap} microtasks`, () => isolated('success', phase, gap))
}
test('parent interrupt precedes parent join and child disposal', () => isolated('parent'))
test('negative control needs a test-side wakeup when only the child can interrupt', () => isolated('misplaced'))
