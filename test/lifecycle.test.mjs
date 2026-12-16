import { test } from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate as nextTurn } from 'node:timers/promises'
import { ResourceScope } from '@kongbu0621/async-resource-scope'

const gate = () => Promise.withResolvers()

test('publish one close promise before callbacks and drain synchronous actions without yielding', async () => {
  const s = new ResourceScope()
  const calls = []
  let nested
  queueMicrotask(() => calls.push('writer'))
  s.defer('db', () => { nested = s.close(); calls.push('db') })
  s.defer('lock', () => { calls.push('lock') })
  const first = s.close()
  assert.equal(nested, first)
  assert.equal(s.close(), first)
  assert.deepEqual(calls, ['db', 'lock'])
  const report = await first
  assert.deepEqual(report, [])
  assert.deepEqual(calls, ['db', 'lock', 'writer'])
  assert.equal(s.close(), first)
  assert.equal(await s.close(), report)
  assert.ok(Object.isFrozen(report))
})

test('tasks start immediately, interrupts run first, default resources wait for the final reader', async () => {
  const s = new ResourceScope()
  const stop = new AbortController()
  const last = gate(), reading = gate()
  const calls = []
  const file = { alive: true }
  assert.equal(s.own('file', file, v => { v.alive = false; calls.push('file') }), file)
  const deferred = s.defer('dependent', () => { calls.push('dependent') }, 200)
  const interrupted = new Promise(resolve => stop.signal.addEventListener('abort', resolve, { once: true }))
  s.task('first', async () => {
    calls.push('started')
    await interrupted
    assert.ok(file.alive)
    calls.push('first')
  })
  s.task('second', async () => {
    await interrupted
    reading.resolve()
    await last.promise
    assert.ok(file.alive)
    calls.push('second')
  })
  s.defer('interrupt', () => { calls.push('stop'); stop.abort() })
  assert.deepEqual(calls, ['started'])
  const closing = s.close()
  const pending = deferred.release()
  assert.equal(deferred.release(), pending)
  assert.throws(() => deferred.disown())
  await reading.promise
  assert.deepEqual(calls, ['started', 'stop', 'first'])
  last.resolve()
  assert.deepEqual(await closing, [])
  await pending
  assert.deepEqual(calls, ['started', 'stop', 'first', 'second', 'file', 'dependent'])
})

test('early release, reentrant release and close join a single failed operation', async () => {
  const s = new ResourceScope()
  const end = gate()
  const first = Error('close'), second = Error('later')
  let repeated, nested, calls = 0, finished = false
  const h = s.defer('one', () => {
    calls++
    repeated = h.release()
    nested = s.close()
    return end.promise
  })
  s.defer('two', () => { calls++; throw second })
  const released = h.release()
  assert.equal(released, repeated)
  assert.equal(nested, s.close())
  nested.then(() => { finished = true })
  await nextTurn()
  assert.equal(calls, 1)
  assert.equal(finished, false)
  end.reject(first)
  await released
  assert.equal(h.release(), released)
  assert.deepEqual(await nested, [{ resource: 'one', error: first }, { resource: 'two', error: second }])
  assert.equal(calls, 2)
})

test('transfer and early release are exclusive, terminal choices', async () => {
  const source = new ResourceScope(), target = new ResourceScope()
  const calls = []
  const dispose = () => { calls.push('new owner') }
  const h = source.defer('file', dispose)
  h.disown()
  assert.throws(() => h.disown())
  target.defer('file', dispose)
  await h.release()
  const active = gate()
  const releasing = source.defer('other', () => active.promise)
  const started = releasing.release()
  assert.throws(() => releasing.disown())
  active.resolve()
  await started
  assert.throws(() => releasing.disown())
  assert.deepEqual(await source.close(), [])
  assert.deepEqual(calls, [])
  assert.deepEqual(await target.close(), [])
  assert.deepEqual(calls, ['new owner'])
})

test('reports respect phase and registration, not finish order, with immutable paths and original errors', async () => {
  const s = new ResourceScope()
  const a = gate(), b = gate(), original = Error('same object')
  s.task('a', () => a.promise, 5.5)
  s.task('b', () => b.promise, 5.5)
  const h = s.defer('early', () => { throw original }, 30)
  s.defer('first', () => { throw undefined }, -2)
  s.task('sync', () => { throw 'sync' }, 6)
  await h.release()
  b.reject(null)
  a.reject(42)
  await nextTurn() // already observed even without close()
  const report = await s.close()
  assert.deepEqual(report.map(f => f.resource), ['first', 'a', 'b', 'sync', 'early'])
  assert.deepEqual(report.map(f => f.error), [undefined, 42, null, 'sync', original])
  assert.equal(report[4].error, original)
  assert.ok(report.every(Object.isFrozen))
  assert.throws(() => { report[4].resource = 'changed' }, TypeError)
  assert.throws(() => report.pop(), TypeError)
  assert.equal(Object.isFrozen(original), false)
})

test('registration in progress can already be joined by a close from the factory or task', async () => {
  for (const kind of ['task', 'factory']) {
    const s = new ResourceScope(), end = gate(), err = Error(kind)
    let closing, completed = false, released = 0
    const action = () => {
      closing = s.close()
      closing.then(() => { completed = true })
      return end.promise
    }
    const result = kind === 'task' ? s.task('task', action) : s.acquire('item', action, () => { released++ })
    assert.equal(closing, s.close())
    await nextTurn()
    assert.equal(completed, false)
    if (kind === 'task') {
      end.reject(err)
      assert.deepEqual(await closing, [{ resource: 'task', error: err }])
    } else {
      end.resolve(undefined)
      await assert.rejects(result, /owner began closing/)
      assert.deepEqual(await closing, [])
      assert.equal(released, 1)
    }
  }
})

test('factory failure is a delivery error only, even when close was initiated inside it', async () => {
  for (const sync of [true, false]) for (const closing of [false, true]) {
    const s = new ResourceScope(), cause = Error('factory')
    const disposed = []
    s.own('already', 0, v => { disposed.push(v) })
    const result = s.acquire('missing', () => {
      if (closing) s.close()
      if (sync) throw cause
      return Promise.reject(cause)
    }, () => { disposed.push('missing') })
    await assert.rejects(result, e => e === cause)
    assert.deepEqual(await s.close(), [])
    assert.deepEqual(disposed, [0])
  }
})

test('release of every acquired value, including null and undefined, exactly once', async () => {
  const s = new ResourceScope(), seen = [], values = [false, 0, undefined, null, {}, '']
  for (const v of values)
    assert.equal(await s.acquire('item', async () => v, x => { seen.push(x) }), v)
  const closed = s.close()
  assert.deepEqual(seen, values)
  assert.deepEqual(await closed, [])
})

test('late delivery rejects while an earlier interrupt is still blocked, close waits for disposal', async () => {
  const s = new ResourceScope()
  const stop = gate(), arrive = gate(), started = gate(), finished = gate()
  const calls = []
  let closed = false
  s.defer('interrupt', async () => { await stop.promise; calls.push('interrupt') })
  const delivery = s.acquire('resource', () => arrive.promise, async v => {
    calls.push(v)
    started.resolve()
    await finished.promise
  })
  const closing = s.close().then(report => { closed = true; return report })
  arrive.resolve('release')
  await assert.rejects(delivery, /owner began closing/)
  assert.deepEqual(calls, [])
  stop.resolve()
  await started.promise
  assert.equal(closed, false)
  assert.deepEqual(calls, ['interrupt', 'release'])
  finished.resolve()
  assert.deepEqual(await closing, [])
})

test('during close only non-retrograde tasks can enter, including arrivals during asynchronous cleanup', async () => {
  const s = new ResourceScope()
  const launch = gate(), joined = gate(), late = gate()
  let ran = 0, finished = false
  const forbidden = () => { ran++ }
  const refuse = () => {
    assert.throws(() => s.defer('no', forbidden))
    assert.throws(() => s.child('no', new ResourceScope()))
    assert.throws(() => s.own('no', {}, forbidden))
    assert.throws(() => s.acquire('no', forbidden, forbidden))
  }
  s.defer('start', () => launch.promise, 20)
  s.defer('existing', () => { throw 'existing' }, 20)
  s.defer('last', () => { throw 'last' }, 90)
  const closing = s.close().then(r => { finished = true; return r })
  refuse()
  assert.throws(() => s.task('earlier', forbidden, 10), RangeError)
  s.task('later', () => { throw 'later' }, 30)
  s.task('same', async () => { joined.resolve(); await late.promise; throw 'same' }, 20)
  s.task('between', () => { throw 'between' }, 25)
  launch.resolve()
  await joined.promise
  await nextTurn()
  assert.equal(finished, false)
  s.task('same again', () => { throw 'again' }, 20)
  late.resolve()
  assert.deepEqual((await closing).map(f => f.error), ['existing', 'same', 'again', 'between', 'later', 'last'])
  refuse()
  assert.throws(() => s.task('closed', forbidden, 100))
  assert.equal(ran, 0)
})

test('last synchronous callback can append but queued work after final drain cannot slip in', async () => {
  const s = new ResourceScope()
  let later
  s.defer('final', () => {
    s.task('same', () => { throw 'observed' }, 20)
    later = Promise.resolve().then(() => s.task('missed', () => {}, 21))
  }, 20)
  const closing = s.close()
  await assert.rejects(later, /closed/)
  assert.deepEqual(await closing, [{ resource: 'same', error: 'observed' }])
})

test('bad registrations never run user code or attach the child', async () => {
  const s = new ResourceScope(), c = new ResourceScope()
  let invoked = 0
  const action = () => { invoked++ }
  for (const phase of [NaN, Infinity, -Infinity, null, '0', {}, 0n]) {
    assert.throws(() => s.task('bad', action, phase), RangeError)
    assert.throws(() => s.defer('bad', action, phase), RangeError)
    assert.throws(() => s.own('bad', {}, action, phase), RangeError)
    assert.throws(() => s.acquire('bad', action, action, phase), RangeError)
    assert.throws(() => s.child('bad', c, phase), RangeError)
  }
  assert.throws(() => s.acquire('bad', action, null), TypeError)
  assert.throws(() => s.own('bad', {}, 1), TypeError)
  assert.throws(() => s.task(1, action), TypeError)
  assert.throws(() => s.task('bad', c), TypeError)
  assert.throws(() => s.defer('bad', c), TypeError)
  assert.throws(() => s.defer('bad', undefined), TypeError)
  s.child('valid', c)
  assert.deepEqual(await s.close(), [])
  assert.equal(invoked, 0)
})

test('retiring successful late tasks keeps empty phases available and failures in order', async () => {
  const scope = new ResourceScope(), hold = gate(), late = gate(), reached = gate()
  const events = []
  scope.defer('hold', () => hold.promise, 0)
  scope.defer('checkpoint', () => { reached.resolve() }, 10)
  scope.defer('tail', () => { events.push('tail') }, 30)
  const pending = scope.close()
  // The only entries for phases 15 and 20 finish before the drain reaches them.
  for (const phase of [0, 15, 20]) {
    scope.task('success', () => {}, phase)
    scope.task('async success', () => Promise.resolve(), phase)
  }
  await nextTurn()
  scope.task('active', () => late.promise, 20)
  scope.task('failure', () => { throw 2 }, 20)
  hold.resolve()
  await reached.promise
  assert.deepEqual(events, [])
  assert.throws(() => scope.task('passed', () => {}, 15), RangeError)
  scope.task('same', () => { throw 3 }, 20)
  late.reject(1)
  assert.deepEqual(await pending, [
    { resource: 'active', error: 1 },
    { resource: 'failure', error: 2 },
    { resource: 'same', error: 3 },
  ])
  assert.deepEqual(events, ['tail'])
})

test('reusing the last scheduled phase cannot lose a failure behind an empty group', async () => {
  const s = new ResourceScope(), hold = gate(), cause = Error('last')
  s.defer('hold', () => hold.promise)
  const closing = s.close()
  s.task('done', () => {}, 10)
  s.task('last', () => { throw cause }, 10)
  hold.resolve()
  assert.deepEqual(await closing, [{ resource: 'last', error: cause }])
})

test('a direct self wait is reported instead of stalling the drain', async () => {
  const s = new ResourceScope()
  const handle = s.defer('own release', () => handle.release())
  s.task('own close', () => s.close())
  assert.deepEqual((await s.close()).map(f => f.resource), ['own release', 'own close'])
})

test('thenable rejection and malformed callbacks cannot suppress later cleanup', async () => {
  const s = new ResourceScope(), cause = Error('then'), releases = []
  s.defer('throwing getter', () => ({ get then() { throw cause } }))
  s.defer('first settlement', () => ({ then(resolve, reject) { reject(1); resolve(); reject(2) } }))
  s.defer('final', () => { releases.push(1) })
  assert.deepEqual(await s.close(), [
    { resource: 'throwing getter', error: cause }, { resource: 'first settlement', error: 1 },
  ])
  assert.deepEqual(releases, [1])
})

test('interruption cancels the factory and can reenter close without delivering a value', async () => {
  const s = new ResourceScope(), stop = new AbortController()
  const cause = Error('cancelled by host')
  let again, caught, released = 0
  s.defer('interrupt', () => stop.abort(cause))
  s.task('waiting', async () => {
    try {
      await s.acquire('file', () => new Promise((_resolve, reject) => {
        stop.signal.addEventListener('abort', () => {
          again = s.close()
          reject(stop.signal.reason)
        }, { once: true })
      }), () => { released++ })
    } catch (error) {
      caught = error
    }
  })
  const closing = s.close()
  assert.equal(again, closing)
  assert.deepEqual(await closing, [])
  assert.equal(caught, cause)
  assert.equal(released, 0)
})

test('direct cycle from a factory is rejected, a cycle from a late disposer is a cleanup error', async () => {
  const first = new ResourceScope()
  const failed = first.acquire('item', () => first.close(), () => assert.fail('not acquired'))
  await assert.rejects(failed, /Circular resource wait/)
  assert.deepEqual(await first.close(), [])

  const second = new ResourceScope(), arrived = gate()
  const value = second.acquire('item', () => arrived.promise, () => second.close())
  const closing = second.close()
  arrived.resolve(1)
  await assert.rejects(value, /owner began closing/)
  const failures = await closing
  assert.deepEqual(failures.map(f => f.resource), ['item'])
  assert.match(failures[0].error.message, /Circular resource wait/)
})

test('retained handles still join their original completion after terminal cleanup', async () => {
  const s = new ResourceScope(), cause = Error('failed')
  let calls = 0
  const transferred = s.defer('moved', () => assert.fail('moved'))
  transferred.disown()
  const early = s.defer('early', () => { calls++; throw cause })
  const sync = s.defer('sync', () => { calls++ })
  const pending = s.defer('async', async () => { await Promise.resolve(); calls++ })
  const completed = [transferred.release(), early.release()]
  const closing = s.close()
  completed.push(sync.release(), pending.release())
  const report = await closing
  for (const [i, h] of [transferred, early, sync, pending].entries()) {
    const { release, disown } = h
    assert.equal(release(), completed[i])
    assert.throws(disown)
    assert.equal(await release(), undefined)
  }
  assert.deepEqual(report, [{ resource: 'early', error: cause }])
  assert.equal(report, await s.close())
  assert.equal(calls, 3)
})

test('synchronous fluent callbacks cannot yield to a queued writer', async () => {
  const { EventEmitter } = await import('node:events')
  const emitter = new EventEmitter(), s = new ResourceScope(), events = []
  const listener = () => events.push('writer reached a live listener')
  emitter.on('first', listener).on('last', listener)
  s.defer('first', () => emitter.off('first', listener))
  s.defer('non-callable then', () => ({ then: 0 }))
  s.defer('last', () => emitter.off('last', listener))
  s.defer('done', () => { events.push('done') })
  queueMicrotask(() => { events.push('writer'); emitter.emit('last') })
  const closed = s.close()
  assert.deepEqual(events, ['done'])
  assert.deepEqual(await closed, [])
  assert.deepEqual(events, ['done', 'writer'])
})

test('observe a foreign thenable once with the original receiver and first settlement', async () => {
  const gate = Promise.withResolvers(), s = new ResourceScope(), cause = Error('first')
  let reads = 0, calls = 0, released = false
  const result = new Proxy({
    get then() {
      assert.equal(++reads, 1)
      return function (resolve, reject) {
        assert.equal(this, result)
        calls++
        gate.promise.then(() => { reject(cause); resolve(); reject(Error('ignored')) })
      }
    },
  }, { getPrototypeOf() { throw Error('thenables need no prototype inspection') } })
  s.task('wait', () => result)
  s.own('asset', {}, () => { released = true })
  const closing = s.close()
  await nextTurn()
  assert.equal(released, false)
  assert.equal(calls, 1)
  gate.resolve()
  assert.deepEqual(await closing, [{ resource: 'wait', error: cause }])
  assert.equal(released, true)
  assert.equal(reads, 1)
})

test('a shadowed then cannot finish a native promise before the actual work settles', async () => {
  for (const path of ['task', 'early', 'acquired', 'late']) {
    const s = new ResourceScope(), work = Promise.withResolvers(), started = Promise.withResolvers()
    const events = []
    work.promise.then = done => done()
    const pending = () => { started.resolve(); return work.promise }
    let late
    if (path === 'task') s.task('task', pending)
    if (path === 'early') void s.defer('early', pending).release()
    if (path === 'acquired') await s.acquire('acquired', async () => 1, pending)
    if (path === 'late') late = s.acquire('late', async () => 1, pending)
    s.defer('tail', () => { events.push('tail') }, 300)
    const closing = s.close()
    if (late) await assert.rejects(late, /owner began closing/)
    await started.promise
    await nextTurn()
    assert.deepEqual(events, [], path)
    work.resolve()
    assert.deepEqual(await closing, [])
    assert.deepEqual(events, ['tail'])
  }
})

test('foreign and subclassed native promises cannot deliver a fake value or finish work early', async () => {
  const { runInNewContext } = await import('node:vm')
  class Derived extends Promise {}
  for (const create of [() => Derived.withResolvers(), () => runInNewContext('Promise.withResolvers()')]) {
    const owner = new ResourceScope(), factory = create(), reader = create(), dispose = create()
    const value = {}, fake = {}, events = []
    for (const job of [factory, reader, dispose]) job.promise.then = done => done(fake)
    const delivery = owner.acquire('item', () => factory.promise, item => {
      events.push(item)
      return dispose.promise
    })
    owner.task('reader', () => reader.promise)
    owner.defer('tail', () => { events.push('tail') }, 300)
    let delivered = false
    delivery.then(() => { delivered = true }, () => {})
    await nextTurn()
    assert.equal(delivered, false)
    const closing = owner.close()
    factory.resolve(value)
    await assert.rejects(delivery, /owner began closing/)
    await nextTurn()
    assert.deepEqual(events, [])
    reader.resolve()
    await nextTurn()
    assert.equal(events.length, 1)
    assert.equal(events[0], value)
    const cause = Error('real rejection')
    dispose.reject(cause)
    const report = await closing
    assert.deepEqual(report, [{ resource: 'item', error: cause }])
    assert.equal(report[0].error, cause)
    assert.deepEqual(events, [value, 'tail'])
  }
})
