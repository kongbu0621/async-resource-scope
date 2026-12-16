import assert from 'node:assert/strict'
import { createHook } from 'node:async_hooks'
import { test } from 'node:test'
import { ResourceScope } from '@kongbu0621/async-resource-scope'

// Promise initialization is synchronous. Disable the one-shot hook before
// reentry, and never throw an assertion from a Node async hook.
function duringInit(run, enter, at = 1, matches = type => type === 'PROMISE') {
  let seen = 0, invoked = false, fault
  const hook = createHook({
    init(_id, type) {
      if (invoked || !matches(type) || ++seen !== at) return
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
  // Cover every allocation before taking ownership, including observing
  // the delivery rejection and preparing the private completion last.
  for (const [kind, at] of [
    ['defer', 1], ['defer', 2],
    ['acquire', 1], ['acquire', 2], ['acquire', 3], ['acquire', 4],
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
  for (const at of [1, 2, 3, 4]) {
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

test('an interrupt cannot overtake accepted setup during executor creation or context binding', async () => {
  for (const kind of ['task', 'factory', 'release']) {
    for (const queued of [false, true]) {
      const scope = new ResourceScope(), frames = new ResourceScope()
      const stop = new AbortController(), events = []
      let closing, result
      scope.defer('stop', () => { events.push('interrupt'); stop.abort() })
      const work = () => {
        events.push('start')
        return new Promise(resolve => {
          stop.signal.addEventListener('abort', () => resolve(17), { once: true })
        })
      }
      const handle = kind === 'release' ? scope.defer('early', work, 200) : undefined
      const launch = () => {
        if (handle) return handle.release()
        if (kind === 'task') return scope.task('task', work)
        return scope.acquire('asset', work, value => { events.push(value) })
      }
      const enter = () => { closing = scope.close() }
      if (queued) {
        const frame = n => frames.task('frame', () => {
          if (n < 64) frame(n + 1)
          else result = duringInit(launch, enter, 1, type => type !== 'PROMISE')
        })
        frame(1)
      } else {
        const at = handle ? 1 : kind === 'task' ? 2 : 5
        result = duringInit(launch, enter, at)
      }
      assert.deepEqual(await frames.close(), [])
      assert.equal(closing, scope.close())
      assert.deepEqual(events.slice(0, 2), ['start', 'interrupt'])
      if (kind === 'factory') await assert.rejects(result, /owner began closing/)
      else await result
      assert.deepEqual(await closing, [])
      assert.deepEqual(events, kind === 'factory' ? ['start', 'interrupt', 17] : ['start', 'interrupt'])
    }
  }
})

test('a deliberate close from inside a running callback keeps immediate interrupt order', async () => {
  for (const kind of ['task', 'factory', 'release']) {
    const scope = new ResourceScope(), events = []
    scope.defer('stop', () => { events.push('interrupt') })
    const start = () => {
      events.push('started')
      const closing = scope.close()
      events.push('returned')
      return closing
    }
    let result
    if (kind === 'task') scope.task(kind, start)
    if (kind === 'factory') result = scope.acquire(kind, start, () => assert.fail('unexpected value'))
    if (kind === 'release') result = scope.defer(kind, start, 100).release()
    assert.deepEqual(events, ['started', 'interrupt', 'returned'])
    if (kind === 'factory') await assert.rejects(result, /Circular resource wait/)
    else await result
    const report = await scope.close()
    assert.deepEqual(report.map(item => item.resource), kind === 'factory' ? [] : [kind])
    if (report.length) assert.match(report[0].error.message, /Circular resource wait/)
  }
})
