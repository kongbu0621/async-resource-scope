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

// Nest only the setup calls. The outer driver is not an owner of the
// resource tree, and can finish independently of each listening callback.
function nest(driver, count, run) {
  driver.task('frame', () => {
    if (count === 1) run()
    else nest(driver, count - 1, run)
  })
}

test('ancestor interrupts wait for accepted starts, including newly attached subtrees', async () => {
  for (const kind of ['task', 'factory', 'release']) {
    for (const timing of ['attached', 'attach later', 'executor']) {
      const root = new ResourceScope(), branch = new ResourceScope(), driver = new ResourceScope()
      const leaf = branch.child('leaf', new ResourceScope())
      if (timing !== 'attach later') root.child('branch', branch)
      const events = [], stop = new AbortController(), cause = Error(kind)
      let closing, result
      root.defer('stop', () => { events.push('stop'); stop.abort() })
      const start = () => {
        events.push('start')
        return new Promise(resolve => stop.signal.addEventListener('abort', () => resolve(1), { once: true }))
      }
      const handle = kind === 'release' ? leaf.defer('release', start) : undefined
      const launch = () => {
        if (handle) return handle.release()
        if (kind === 'task') return leaf.task(kind, start)
        return leaf.acquire(kind, start, () => { events.push('disposed'); throw cause })
      }
      const close = () => { closing = root.close() }
      queueMicrotask(() => { events.push('writer') })
      if (timing === 'executor') {
        result = duringInit(launch, close, handle ? 1 : kind === 'task' ? 2 : 5)
      } else {
        driver.task('outer', () => {
          nest(driver, 63, () => { result = launch() })
          if (timing === 'attach later') {
            // Another drain has already queried the old ownership tree.
            const other = new ResourceScope()
            other.defer('probe', () => {})
            other.close()
            root.child('branch', branch)
          }
          close()
        })
      }
      assert.deepEqual(events, ['start', 'stop'], kind + '/' + timing)
      assert.equal(root.close(), closing)
      assert.deepEqual(await driver.close(), [])
      if (kind === 'factory') assert.equal(await result, 1)
      else await result
      const report = await closing
      assert.deepEqual(report, kind === 'factory' ? [{ resource: 'branch/leaf/factory', error: cause }] : [])
      assert.deepEqual(events, kind === 'factory' ? ['start', 'stop', 'writer', 'disposed'] : ['start', 'stop', 'writer'])
    }
  }
})

test('an active drain resumes at the unprocessed entry and does not advance the phase too soon', async () => {
  for (const nested of [false, true]) {
    for (const phase of [5, 20]) {
      const root = new ResourceScope(), driver = new ResourceScope()
      const worker = nested ? root.child('child', new ResourceScope()) : root
      const events = [], stop = new AbortController(), causes = [Error('first'), Error('late'), Error('last')]
      root.defer('first', () => {
        events.push('first')
        nest(driver, 63, () => worker.task('listener', () => {
          events.push('listen')
          if (phase === 20) root.task('late', () => { throw causes[1] }, 10)
          return new Promise(resolve => stop.signal.addEventListener('abort', resolve, { once: true }))
        }))
        throw causes[0]
      }, 5)
      root.defer('stop', () => { events.push('stop'); stop.abort(); throw causes[2] }, phase)
      queueMicrotask(() => { events.push('writer') })
      const closing = root.close()
      assert.deepEqual(events, ['first', 'listen', 'stop'])
      assert.deepEqual(await driver.close(), [])
      const report = await closing
      const expected = phase === 20 ? causes : [causes[0], causes[2]]
      assert.equal(report.length, expected.length)
      for (const [i, item] of report.entries()) assert.equal(item.error, expected[i])
      assert.deepEqual(events, ['first', 'listen', 'stop', 'writer'])
    }
  }
})

test('a queued start in an unrelated tree does not delay an independent close', async () => {
  const unrelated = new ResourceScope(), driver = new ResourceScope(), closing = new ResourceScope()
  const events = []
  closing.defer('stop', () => { events.push('stop') })
  driver.task('outer', () => {
    nest(driver, 63, () => unrelated.task('other', () => { events.push('other') }))
    closing.close()
    events.push('returned')
  })
  assert.deepEqual(await driver.close(), [])
  assert.deepEqual(await unrelated.close(), [])
  assert.deepEqual(await closing.close(), [])
  assert.deepEqual(events, ['stop', 'returned', 'other'])
})

test('pending ancestry follows each new batch and retires before a later unrelated start', async () => {
  const driver = new ResourceScope(), other = new ResourceScope()
  const a = new ResourceScope(), b = new ResourceScope(), events = []
  const x = a.child('x', new ResourceScope()), y = b.child('y', new ResourceScope())
  function enqueue(owner, name) {
    nest(driver, 63, () => owner.task(name, () => { events.push(name) }))
  }
  a.defer('a', () => { events.push('a') })
  b.defer('b', () => { events.push('b') })
  driver.task('outer', () => {
    enqueue(x, 'x')
    a.close()
    enqueue(y, 'y')
    b.close()
    enqueue(other, 'last')
  })
  assert.deepEqual(events, ['x', 'a', 'y', 'b', 'last'])
  for (const owner of [driver, other, a, b]) assert.deepEqual(await owner.close(), [])
})

test('context binding cannot reverse two starts accepted in the same scope', async () => {
  const driver = new ResourceScope(), owner = new ResourceScope(), events = []
  nest(driver, 64, () => {
    duringInit(
      () => owner.task('first', () => { events.push('first') }),
      () => owner.task('second', () => { events.push('second') }),
      1, type => type !== 'PROMISE',
    )
  })
  assert.deepEqual(await driver.close(), [])
  assert.deepEqual(await owner.close(), [])
  assert.deepEqual(events, ['first', 'second'])
})

test('an executor starting after another tree paused invalidates the earlier ancestry lookup', async () => {
  const driver = new ResourceScope(), a = new ResourceScope(), b = new ResourceScope(), events = []
  const x = a.child('x', new ResourceScope()), y = b.child('y', new ResourceScope())
  a.defer('stop', () => { events.push('a') })
  b.defer('stop', () => { events.push('b') })
  driver.task('outer', () => {
    nest(driver, 63, () => x.task('x', () => { events.push('x') }))
    a.close()
    duringInit(() => y.task('y', () => { events.push('y') }), () => b.close(), 2)
  })
  for (const owner of [driver, a, b]) assert.deepEqual(await owner.close(), [])
  assert.deepEqual(events, ['y', 'x', 'a', 'b'])
})

test('manual interrupt waits for earlier starts in its tree and claims the handle immediately', async () => {
  for (const kind of ['task', 'factory', 'release']) {
    for (const depth of [0, 1, 2]) for (const timing of ['unwind', 'executor']) {
      const root = new ResourceScope(), driver = new ResourceScope()
      let owner = root
      for (let i = 0; i < depth; i++) owner = owner.child('child', new ResourceScope())
      const stop = new AbortController(), events = [], cause = Error(kind)
      const interrupt = root.defer('stop', () => { events.push('stop'); stop.abort(); throw cause })
      const listen = () => {
        events.push('listen')
        return new Promise(resolve => stop.signal.addEventListener('abort', () => resolve(7), { once: true }))
      }
      const early = kind === 'release' ? owner.defer('early', listen) : undefined
      const launch = () => early ? early.release() : kind === 'task'
        ? owner.task(kind, listen)
        : owner.acquire(kind, listen, value => { events.push(value) })
      let released, repeated, transfer, closing, work
      const cancel = () => {
        released = interrupt.release()
        repeated = interrupt.release()
        try { interrupt.disown() } catch (error) { transfer = error }
        closing = root.close()
      }
      queueMicrotask(() => { events.push('writer') })
      if (timing === 'executor') {
        work = duringInit(launch, cancel, early ? 1 : kind === 'task' ? 2 : 5)
      } else {
        driver.task('outer', () => {
          nest(driver, 63, () => { work = launch() })
          cancel()
        })
      }
      assert.deepEqual(events, ['listen', 'stop'], [kind, depth, timing].join('/'))
      assert.equal(released, repeated)
      assert.equal(released, interrupt.release())
      assert.match(transfer.message, /already released/)
      assert.equal(closing, root.close())
      assert.deepEqual(await driver.close(), [])
      await released
      // The direct child starts closing in this turn. Its own child is
      // still open when delivery resumes, before the child drain runs.
      if (kind === 'factory' && depth === 2) assert.equal(await work, 7)
      else if (kind === 'factory') await assert.rejects(work, /owner began closing/, timing + depth)
      else await work
      assert.deepEqual(await closing, [{ resource: 'stop', error: cause }])
      assert.deepEqual(events, kind === 'factory' ? ['listen', 'stop', 'writer', 7] : ['listen', 'stop', 'writer'])
    }
  }
})

test('queued manual releases preserve their order, detect mutual waits and leave other trees inline', async () => {
  const driver = new ResourceScope(), scope = new ResourceScope(), other = new ResourceScope()
  const events = []
  const a = scope.defer('a', () => { events.push('a'); return b.release() })
  const b = scope.defer('b', () => { events.push('b'); return a.release() })
  const independent = other.defer('other', () => { events.push('other') })
  driver.task('outer', () => {
    nest(driver, 63, () => { void a.release() })
    void b.release()
    void independent.release()
    events.push('returned')
  })
  assert.deepEqual(events, ['other', 'returned', 'a', 'b'])
  const report = await scope.close()
  assert.deepEqual(report.map(e => e.resource), ['b'])
  assert.match(report[0].error.message, /Circular resource wait/)
  assert.deepEqual(await driver.close(), [])
  assert.deepEqual(await other.close(), [])
})
