import assert from 'node:assert/strict'
import { setImmediate as nextTurn } from 'node:timers/promises'
import { ResourceScope } from '@kongbu0621/async-resource-scope'

const [mode, phaseArg, gapArg] = process.argv.slice(2)
const phase = Number(phaseArg)
const gap = Number(gapArg)
const s = new ResourceScope()
const gate = Promise.withResolvers()
const events = []

if (mode === 'parent' || mode === 'misplaced') {
  const child = s.child('reader', new ResourceScope())
  const source = mode === 'parent' ? s : child
  source.defer('stop', () => { events.push('interrupt'); gate.resolve() })
  child.own('file', {}, () => { events.push('release') })
  s.task('read', async () => { await gate.promise; events.push('joined') })
  const closing = s.close()
  await nextTurn()
  if (mode === 'misplaced') {
    // Negative control: a child-only interrupt cannot wake an earlier parent task.
    assert.deepEqual(events, [])
    gate.resolve()
  } else {
    assert.deepEqual(events, ['interrupt', 'joined', 'release'])
  }
  assert.deepEqual(await closing, [])
  events.push('closed')
  assert.deepEqual(events, mode === 'parent'
    ? ['interrupt', 'joined', 'release', 'closed']
    : ['joined', 'interrupt', 'release', 'closed'])
} else {
  const value = { closed: false }
  const failure = Error('dispose')
  s.task('reader', async () => {
    let file
    try {
      file = await s.acquire('file', () => gate.promise, v => {
        assert.equal(v, value)
        assert.equal(v.closed, false)
        v.closed = true
        events.push('release')
        if (mode === 'fail') throw failure
      }, phase)
    } catch (error) {
      assert.match(error.message, /owner began closing/)
      events.push('rejected')
    }
    if (file) {
      assert.equal(file.closed, false)
      events.push('read')
      await Promise.resolve()
      assert.equal(file.closed, false)
      events.push('read')
    }
    events.push('joined')
  }, 100)
  if (mode === 'success') {
    gate.resolve(value)
    for (let n = 0; n < gap; n++) await Promise.resolve()
  }
  const closing = s.close()
  if (mode !== 'success') gate.resolve(value)
  const report = await closing
  assert.deepEqual(report, mode === 'fail' ? [{ resource: 'file', error: failure }] : [])
  // The first microtask commits delivery. A later close must not revoke it,
  // even if the reader has not resumed yet.
  if (mode === 'success' && gap > 0) {
    assert.deepEqual(events, ['read', 'read', 'joined', 'release'])
  } else {
    assert.deepEqual(events.filter(e => e !== 'release'), ['rejected', 'joined'])
    assert.equal(events.filter(e => e === 'release').length, 1)
    if (phase >= 100) assert.equal(events.at(-1), 'release')
  }
  assert.equal(value.closed, true)
}
console.log('drained')
