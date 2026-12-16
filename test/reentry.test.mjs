import assert from 'node:assert/strict'
import { createHook } from 'node:async_hooks'
import { test } from 'node:test'
import { ResourceScope } from '@kongbu0621/async-resource-scope'

// Promise initialization is synchronous. Disable the one-shot hook before
// reentry, and never throw an assertion from a Node async hook.
function duringInit(run, enter, at = 1) {
  let seen = 0, invoked = false, fault
  const hook = createHook({
    init(_id, type) {
      if (type !== 'PROMISE' || ++seen !== at) return
      hook.disable()
      invoked = true
      try { enter() } catch (error) { fault = { error } }
    },
  })
  hook.enable()
  try {
    return run()
  } finally {
    hook.disable()
    assert.equal(invoked, true)
    if (fault) throw fault.error
  }
}

test('reentry from promise initialization sees the original close before any drain starts', async () => {
  const s = new ResourceScope(), end = Promise.withResolvers(), cause = Error('stop')
  let nested, calls = 0
  s.defer('one', () => { calls++; return end.promise })
  const first = duringInit(() => s.close(), () => { nested = s.close() })
  end.reject(cause)
  const [a, b] = await Promise.all([first, nested])
  assert.equal(calls, 1)
  assert.equal(first, nested)
  assert.equal(s.close(), first)
  assert.equal(a, b)
  assert.deepEqual(a, [{ resource: 'one', error: cause }])
})

test('a close inside registration cannot orphan a resource, factory or task', async () => {
  // A handle and an acquisition each allocate two signals before registration.
  for (const [kind, at] of [
    ['defer', 1], ['defer', 2], ['acquire', 1], ['acquire', 2],
    ['own', 1], ['task', 1], ['child', 1],
  ]) {
    const s = new ResourceScope(), child = new ResourceScope()
    let closing, calls = 0
    const action = () => { calls++ }
    const register = () => {
      if (kind === 'defer') return s.defer('item', action)
      if (kind === 'own') return s.own('item', 1, action)
      if (kind === 'acquire') return s.acquire('item', async () => { calls++; return 1 }, action)
      if (kind === 'task') return s.task('item', action)
      return s.child('item', child)
    }
    assert.throws(() => duringInit(register, () => { closing = s.close() }, at),
      /clos/, kind)
    assert.deepEqual(await closing, [])
    assert.equal(calls, 0, kind)
    const fallback = new ResourceScope()
    fallback.child('original', child)
    assert.deepEqual(await fallback.close(), [])
  }
})

test('a pending close denies ownership but still observes an eligible late task', async () => {
  // Inject at both allocations: factory readiness and the reserved slot.
  for (const at of [1, 2]) {
    const s = new ResourceScope(), gate = Promise.withResolvers(), calls = []
    let closing
    s.defer('hold', () => gate.promise, 20)
    assert.throws(() => duringInit(
      () => s.acquire('late', async () => { calls.push('factory') }, () => { calls.push('cleanup') }),
      () => { closing = s.close() }, at,
    ), /clos/)
    s.task('late', () => { calls.push('task'); throw 1 }, 20)
    gate.resolve()
    assert.deepEqual(await closing, [{ resource: 'late', error: 1 }])
    assert.deepEqual(calls, ['task'])
  }
})

test('reentry cannot attach one child twice or turn a valid edge into an ownership cycle', async () => {
  for (const mode of ['steal', 'cycle', 'closed']) {
    const a = new ResourceScope(), b = new ResourceScope(), c = new ResourceScope()
    let calls = 0
    b.defer('object', () => { calls++; throw 1 })
    assert.throws(() => duringInit(() => a.child('outer', b), () => {
      if (mode === 'steal') c.child('inner', b)
      if (mode === 'cycle') b.child('inner', a)
      if (mode === 'closed') b.close()
    }), /parent|ownership|clos/)
    assert.deepEqual(await a.close(), [])
    const expected = mode === 'steal' ? [{ resource: 'inner/object', error: 1 }] : []
    assert.deepEqual(await c.close(), expected)
    assert.deepEqual(await b.close(), [{ resource: 'object', error: 1 }])
    assert.equal(calls, 1)
  }
})

test('closing a synchronous child and its parent back to back does not split same-turn cleanup', async () => {
  const parent = new ResourceScope(), events = []
  const child = parent.child('child', new ResourceScope(), 10)
  child.defer('file', () => { events.push('file'); throw 1 })
  parent.defer('first', () => { events.push('first') }, 1)
  parent.defer('last', () => { events.push('last') }, 20)
  queueMicrotask(() => { events.push('writer') })
  const ended = child.close()
  assert.throws(() => child.task('late', () => {}), /closed/)
  const closing = parent.close()
  assert.deepEqual(await ended, [{ resource: 'file', error: 1 }])
  assert.deepEqual(await closing, [{ resource: 'child/file', error: 1 }])
  assert.deepEqual(events, ['file', 'first', 'last', 'writer'])
})
