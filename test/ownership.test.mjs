import { test } from 'node:test'
import assert from 'node:assert/strict'
import { ResourceScope } from '@kongbu0621/async-resource-scope'

test('cycles, duplicate attachments and competing parents leave the original tree intact', async () => {
  const a = new ResourceScope(), other = new ResourceScope()
  const b = a.child('b', new ResourceScope())
  const c = b.child('c', new ResourceScope())
  assert.throws(() => a.child('self', a))
  assert.throws(() => b.child('cycle', a))
  assert.throws(() => c.child('long cycle', a))
  assert.throws(() => a.child('again', b))
  assert.throws(() => other.child('steal', b))
  assert.throws(() => other.child('steal', c))
  assert.deepEqual(await other.close(), [])
  const error = Error('nested')
  let calls = 0
  c.defer('file', () => { calls++; throw error })
  b.defer('socket', () => { throw 'socket' })
  const report = await a.close()
  assert.equal(calls, 1)
  assert.deepEqual(report, [
    { resource: 'b/socket', error: 'socket' },
    { resource: 'b/c/file', error },
  ])
  assert.equal(report[1].error, error)
  assert.deepEqual(await c.close(), [{ resource: 'file', error }])
  assert.deepEqual(await b.close(), [{ resource: 'socket', error: 'socket' }, { resource: 'c/file', error }])
  assert.equal(calls, 1)
})

test('closing and closed children cannot be attached, even to a new parent', async () => {
  const parent = new ResourceScope(), child = new ResourceScope()
  const hold = Promise.withResolvers()
  child.defer('block', () => hold.promise)
  const done = child.close()
  assert.throws(() => parent.child('closing', child))
  hold.resolve()
  assert.deepEqual(await done, [])
  assert.throws(() => parent.child('closed', child))
  assert.deepEqual(await parent.close(), [])
})

test('parent and child join one outstanding child close, preserving the original failure', async () => {
  const parent = new ResourceScope()
  const child = parent.child('worker', new ResourceScope())
  const hold = Promise.withResolvers()
  let calls = 0
  child.defer('socket', () => { calls++; return hold.promise })
  const first = child.close(), second = parent.close()
  assert.equal(first, child.close())
  assert.equal(second, parent.close())
  const error = Error('socket')
  hold.reject(error)
  assert.deepEqual(await first, [{ resource: 'socket', error }])
  assert.deepEqual(await second, [{ resource: 'worker/socket', error }])
  assert.equal(calls, 1)
})

test('a child begins closing at its entry, not at the start of parent close', async () => {
  const parent = new ResourceScope()
  const child = parent.child('sub', new ResourceScope())
  const end = Promise.withResolvers(), calls = []
  parent.task('using child', () => end.promise)
  const closing = parent.close()
  child.defer('owned', () => { calls.push('nested') })
  assert.deepEqual(calls, [])
  end.resolve()
  assert.deepEqual(await closing, [])
  assert.deepEqual(calls, ['nested'])
  assert.throws(() => child.defer('closed', () => {}))
})

test('multiple registered users keep a shared acquisition alive through their last continuation', async () => {
  const s = new ResourceScope()
  const resource = { open: true }
  const value = s.acquire('shared', async () => resource, file => { file.open = false })
  const gates = Array.from({ length: 5 }, () => Promise.withResolvers())
  const log = []
  for (const [index, gate] of gates.entries()) {
    s.task('reader', async () => {
      const file = await value
      assert.equal(file.open, true)
      await gate.promise
      assert.equal(file.open, true)
      log.push(index)
    })
  }
  await value
  const closing = s.close()
  for (const i of [4, 0, 1, 3, 2]) {
    assert.equal(resource.open, true)
    gates[i].resolve()
    await Promise.resolve()
  }
  assert.deepEqual(await closing, [])
  assert.deepEqual(log, [4, 0, 1, 3, 2])
  assert.equal(resource.open, false)
})

test('a closing callback returning a later release directly cannot stall its own queue', async () => {
  for (const phase of [20, 30]) {
    const scope = new ResourceScope(), calls = []
    scope.defer('blocker', () => handle.release(), 20)
    const handle = scope.defer('later', () => { calls.push('later') }, phase)
    const report = await scope.close()
    assert.deepEqual(report.map(f => f.resource), ['blocker'])
    assert.match(report[0].error.message, /wait/)
    assert.deepEqual(calls, ['later'])
    await handle.release()
  }
})

test('late task can wait on an earlier release but cannot directly wait on a later one', async () => {
  const s = new ResourceScope(), calls = []
  s.defer('producer', () => {
    s.task('after', () => early.release(), 100)
    s.task('same', () => early.release(), 20)
    s.task('before', () => late.release(), 100)
  })
  const early = s.defer('first', () => { calls.push('first') }, 20)
  const late = s.defer('second', () => { calls.push('second') }, 200)
  assert.deepEqual((await s.close()).map(f => f.resource), ['before'])
  assert.deepEqual(calls, ['first', 'second'])
})

test('direct ancestor waits are diagnosed at the child path, including later ancestor releases', async () => {
  const a = new ResourceScope(), b = a.child('b', new ResourceScope())
  const c = b.child('c', new ResourceScope())
  let released = false
  const after = a.defer('after', () => { released = true }, 300)
  c.defer('root', () => a.close())
  c.defer('parent', () => b.close())
  c.defer('later', () => after.release())
  assert.deepEqual((await a.close()).map(f => f.resource), ['b/c/root', 'b/c/parent', 'b/c/later'])
  assert.equal(released, true)
})

test('early releases that return each other do not leave both handles pending', async () => {
  const s = new ResourceScope()
  const a = s.defer('a', () => b.release())
  const b = s.defer('b', () => a.release())
  await a.release()
  await b.release()
  const report = await s.close()
  assert.equal(report.length, 1)
  assert.match(report[0].error.message, /wait/)
})

test('returning a child close and returning the active parent release form a cycle', async () => {
  const s = new ResourceScope()
  const child = s.child('inner', new ResourceScope())
  const handle = s.defer('first', () => child.close())
  child.defer('nested', () => handle.release())
  const failures = await s.close()
  assert.equal(failures.length, 1)
  assert.match(failures[0].error.message, /wait/)
})

test('sibling close promises cannot form a direct wait cycle', async () => {
  const root = new ResourceScope()
  const a = root.child('a', new ResourceScope())
  const b = root.child('b', new ResourceScope())
  const calls = []
  a.defer('join', () => b.close())
  b.defer('join', () => a.close())
  a.defer('file', () => { calls.push('a') })
  b.defer('file', () => { calls.push('b') })
  const report = await root.close()
  assert.deepEqual(calls.sort(), ['a', 'b'])
  assert.equal(report.length, 1)
  assert.match(report[0].error.message, /wait/)
})

test('independent owners may join the same close in an acyclic chain', async () => {
  const a = new ResourceScope(), b = new ResourceScope(), c = new ResourceScope()
  const calls = []
  a.defer('b', () => b.close())
  a.defer('c', () => c.close())
  b.defer('c', () => c.close())
  c.defer('work', () => { calls.push('c') })
  assert.deepEqual(await a.close(), [])
  assert.deepEqual(await b.close(), [])
  assert.deepEqual(calls, ['c'])
})

test('delivery depends on the factory, including across several direct acquisitions', async () => {
  const a = new ResourceScope(), b = new ResourceScope(), c = new ResourceScope()
  const end = Promise.withResolvers()
  const disposed = []
  c.defer('hold', () => end.promise)
  c.defer('loop', () => delivery)
  const first = a.acquire('first', () => c.close(), () => { disposed.push('first') })
  const delivery = b.acquire('second', () => first, () => { disposed.push('second') })
  end.resolve()
  const report = await delivery
  assert.equal(report, await c.close())
  assert.deepEqual(report.map(f => f.resource), ['loop'])
  assert.match(report[0].error.message, /Circular resource wait/)
  assert.deepEqual(await b.close(), [])
  assert.deepEqual(await a.close(), [])
  assert.deepEqual(disposed, ['second', 'first'])
})

test('a direct delivery wait never implies a dependency on later disposal', async () => {
  const a = new ResourceScope(), b = new ResourceScope()
  const end = Promise.withResolvers()
  const calls = []
  b.defer('hold', () => end.promise)
  const delivery = a.acquire('value', () => b.close(), () => { calls.push('released') })
  a.task('reader', () => delivery)
  end.resolve()
  assert.deepEqual(await delivery, [])
  assert.deepEqual(await a.close(), [])
  assert.deepEqual(calls, ['released'])
})

test('attaching work that already waits on the closing ancestor must fail before ownership changes', async () => {
  const root = new ResourceScope(), fallback = new ResourceScope()
  const branch = root.child('branch', new ResourceScope())
  const open = branch.child('open', new ResourceScope())
  const gate = Promise.withResolvers(), calls = []
  root.defer('hold', () => gate.promise)
  const closed = root.close()
  const candidate = new ResourceScope()
  candidate.task('waiting', () => closed)
  candidate.own('file', {}, () => { calls.push('fallback') })

  assert.throws(() => open.child('bad', candidate), /Circular resource wait/)
  fallback.child('valid', candidate)
  open.own('live', {}, () => { calls.push('original') })
  gate.resolve()
  assert.deepEqual(await closed, [])
  assert.deepEqual(calls, ['original'])
  assert.deepEqual(await fallback.close(), [])
  assert.deepEqual(calls, ['original', 'fallback'])
})

test('a new subtree may wait on an earlier ancestor release, but not one queued after the branch', async () => {
  for (const phase of [10, 200, 300]) {
    const root = new ResourceScope()
    const branch = root.child('branch', new ResourceScope(), 200)
    const gate = Promise.withResolvers(), events = []
    root.defer('hold', () => gate.promise)
    const release = root.defer('handle', () => { events.push('handle') }, phase)
    const closing = root.close()
    const subtree = new ResourceScope()
    const leaf = subtree.child('leaf', new ResourceScope())
    leaf.task('wait', () => release.release())
    leaf.own('value', 1, () => { events.push('leaf') })

    if (phase < 200) branch.child('earlier', subtree)
    else assert.throws(() => branch.child('later', subtree), /Circular resource wait/)
    gate.resolve()
    assert.deepEqual(await closing, [])
    assert.deepEqual(events, phase < 200 ? ['handle', 'leaf'] : ['handle'])
    assert.deepEqual(await subtree.close(), [])
    assert.deepEqual(events, ['handle', 'leaf'])
  }
})

test('a pending early release from an open parent does not imply waiting on parent close', async () => {
  const root = new ResourceScope(), calls = []
  const open = root.child('open', new ResourceScope())
  const gate = Promise.withResolvers()
  const active = open.defer('running', () => gate.promise)
  const subtree = new ResourceScope()
  subtree.task('wait', () => active.release())
  subtree.own('file', {}, () => { calls.push('clean') })
  open.child('valid', subtree)
  const closing = root.close()
  gate.resolve()
  assert.deepEqual(await closing, [])
  assert.deepEqual(calls, ['clean'])
})

test('settled children do not insert a yield between synchronous parent cleanups', async () => {
  const parent = new ResourceScope(), events = []
  const original = Error('original')
  parent.defer('first', () => { events.push('first'); throw 1 }, 10)
  const good = parent.child('good', new ResourceScope(), 20)
  const bad = parent.child('bad', new ResourceScope(), 20)
  bad.defer('file', () => { events.push('file'); throw original })
  parent.defer('last', () => { events.push('last'); throw 2 }, 30)
  assert.deepEqual(await bad.close(), [{ resource: 'file', error: original }])
  assert.deepEqual(await good.close(), [])

  queueMicrotask(() => { events.push('writer') })
  const closed = parent.close()
  assert.deepEqual(events, ['file', 'first', 'last'])
  const report = await closed
  assert.deepEqual(events, ['file', 'first', 'last', 'writer'])
  assert.deepEqual(report, [
    { resource: 'first', error: 1 },
    { resource: 'bad/file', error: original },
    { resource: 'last', error: 2 },
  ])
  assert.equal(report[1].error, original)
  assert.equal(await bad.close().then(items => items[0].error), original)
})

test('independent child completion during a parent drain keeps original phases and paths', async () => {
  const parent = new ResourceScope(), events = []
  const gate = Promise.withResolvers(), pending = Promise.withResolvers()
  const first = parent.child('first', new ResourceScope(), 10)
  const later = parent.child('later', new ResourceScope(), 20)
  const nested = later.child('nested', new ResourceScope())
  parent.defer('hold', () => gate.promise)
  first.defer('fail', () => pending.promise)
  nested.defer('error', () => { events.push('nested'); throw 2 })
  parent.defer('last', () => { events.push('last') }, 30)
  const closed = parent.close()
  const active = first.close()
  assert.deepEqual(await later.close(), [{ resource: 'nested/error', error: 2 }])
  gate.resolve()
  await Promise.resolve()
  assert.deepEqual(events, ['nested'])
  pending.reject(1)
  assert.deepEqual(await active, [{ resource: 'fail', error: 1 }])
  assert.deepEqual(await closed, [
    { resource: 'first/fail', error: 1 },
    { resource: 'later/nested/error', error: 2 },
  ])
  assert.deepEqual(events, ['nested', 'last'])
})

test('four children in every combination of early, concurrent and parent-driven close', async () => {
  for (let code = 0; code < 4 ** 4; code++) {
    const parent = new ResourceScope(), hold = Promise.withResolvers()
    parent.defer('hold', () => hold.promise)
    const items = [20, 10, 20, 10].map((phase, i) => {
      const mode = Math.floor(code / 4 ** i) % 4
      const child = parent.child(String(i), new ResourceScope(), phase)
      const cause = Error(String(i)), gate = Promise.withResolvers()
      const item = { child, mode, cause, gate, calls: 0 }
      child.defer('work', async () => {
        item.calls++
        await gate.promise
        throw cause
      })
      return item
    })
    for (const item of items) {
      if (item.mode === 0) {
        item.gate.resolve()
        await item.child.close()
      } else if (item.mode === 1) void item.child.close()
    }
    const closed = parent.close()
    for (const item of items) if (item.mode === 2) void item.child.close()
    hold.resolve()
    for (const item of [...items].reverse()) {
      item.gate.resolve()
      await Promise.resolve()
    }
    const report = await closed
    assert.equal(report, await parent.close())
    assert.deepEqual(report.map(f => f.resource), ['1/work', '3/work', '0/work', '2/work'])
    for (const [position, index] of [1, 3, 0, 2].entries()) {
      const item = items[index]
      assert.equal(report[position].error, item.cause)
      assert.equal((await item.child.close())[0].error, item.cause)
      assert.equal(item.calls, 1)
    }
  }
})

test('owner joins actual work even if an observer changes the public promise', async () => {
  const { setImmediate: nextTurn } = await import('node:timers/promises')
  class Decorated extends Promise {
    then(resolve) { resolve(); return Promise.resolve() }
  }
  for (const kind of ['release', 'child']) {
    const owner = new ResourceScope(), gate = Promise.withResolvers(), events = []
    const cause = Error(kind)
    const dispose = () => { events.push('start'); return gate.promise }
    let observed
    if (kind === 'release') {
      const handle = owner.defer('item', dispose)
      observed = handle.release()
      assert.equal(handle.release(), observed)
    } else {
      const child = owner.child('child', new ResourceScope(), 0)
      child.defer('item', dispose)
      observed = child.close()
      assert.equal(child.close(), observed)
    }
    // Changing the observer's then and constructor must not signal the owner.
    Object.setPrototypeOf(observed, Decorated.prototype)
    owner.defer('tail', () => { events.push('tail') }, 1)
    const closing = owner.close()
    closing.then(() => { events.push('closed') })
    await nextTurn()
    assert.deepEqual(events, ['start'], kind)
    gate.reject(cause)
    const report = await closing
    assert.deepEqual(events, ['start', 'tail', 'closed'])
    assert.deepEqual(report, [{ resource: kind === 'release' ? 'item' : 'child/item', error: cause }])
    assert.equal(report[0].error, cause)
  }
})

test('delivery follows each owning scope when one parent interrupt wakes two factories', async () => {
  const root = new ResourceScope(), child = root.child('child', new ResourceScope())
  const leaf = child.child('leaf', new ResourceScope())
  const hold = Promise.withResolvers(), stop = Promise.withResolvers(), log = []
  root.defer('stop', () => { stop.resolve() })
  child.defer('hold', () => hold.promise)
  const first = child.acquire('direct', () => stop.promise, () => { log.push('direct') })
  const second = leaf.acquire('nested', () => stop.promise, () => { log.push('nested') })
  leaf.task('use', async () => { await second; log.push('use') })
  const closed = root.close()
  // The direct owner is closing now. The leaf remains open until its slot.
  await assert.rejects(first, /owner began closing/)
  await second
  assert.deepEqual(log, ['use'])
  hold.resolve()
  assert.deepEqual(await closed, [])
  assert.deepEqual(log, ['use', 'nested', 'direct'])
})

test('only earlier live children block a queued release after out-of-order child completion', async () => {
  const phases = [-3, -0, 0, 0.25, 1, 2, 99]
  for (const phase of phases) {
    const root = new ResourceScope(), gate = Promise.withResolvers(), children = []
    let calls = 0, target
    root.defer('hold', () => gate.promise, -4)
    for (let i = 0; i < 97; i++) {
      if (i === 48) target = root.defer('target', () => { calls++ }, phase)
      const at = phases[(i * i + 5 * i + Math.floor(i / 7)) % phases.length]
      const owner = root.child(String(i), new ResourceScope(), at)
      children.push({ i, at, owner })
    }
    const closing = root.close()
    // Remove a mix of roots, interior entries and leaves from the wait index.
    const retired = new Set()
    for (let step = 0; step < 49; step++) {
      const index = (step * 41 + 17) % children.length
      retired.add(index)
      assert.deepEqual(await children[index].owner.close(), [])
    }
    const active = children.filter(c => !retired.has(c.i))
    for (const c of active) c.owner.task('join', () => target.release())
    assert.equal(calls, 0)
    gate.resolve()
    const report = await closing
    assert.equal(calls, 1)
    const expected = active.filter(c => c.at < phase || (c.at === phase && c.i < 48))
      .sort((a, b) => a.at - b.at || a.i - b.i)
    assert.deepEqual(report.map(f => f.resource), expected.map(c => c.i + '/join'))
    for (const item of report) assert.match(item.error.message, /Circular resource wait/)
  }
})

test('a shared dependency blocks a queued release exactly when its earliest caller does', async () => {
  for (const timing of ['earlier phase', 'earlier registration', 'later only']) {
    const owner = new ResourceScope(), peer = new ResourceScope()
    const gate = Promise.withResolvers(), linked = Promise.withResolvers(), events = []
    peer.defer('hold', () => gate.promise)
    peer.defer('link', () => { events.push('link'); linked.resolve(); return target.release() })
    const join = () => peer.close()
    owner.task('late', join, 20)
    if (timing === 'earlier registration') owner.task('same', join, 10)
    const target = owner.defer('target', () => { events.push('target') }, 10)
    if (timing === 'earlier phase') owner.task('first', join, 5)
    owner.task('tail', join, 10)
    // Stop the target from running before the peer has checked its edge.
    const block = Promise.withResolvers()
    owner.defer('hold', () => block.promise, 0)
    const closing = owner.close()
    gate.resolve()
    await linked.promise
    assert.deepEqual(events, ['link'])
    block.resolve()
    assert.deepEqual(await closing, [])
    assert.deepEqual(events, ['link', 'target'])
    const report = await peer.close()
    assert.deepEqual(report.map(f => f.resource), timing === 'later only' ? [] : ['link'])
    for (const item of report) assert.match(item.error.message, /Circular resource wait/)
  }
})

test('removing a later child keeps an earlier dependency visible across different branches', async () => {
  const root = new ResourceScope(), hold = Promise.withResolvers()
  root.defer('hold', () => hold.promise, -1)
  // Removing 30 moves 3 under 20 in the wait heap. It must move up
  // before the search for predecessors of 10 can prune later branches.
  const children = [0, 20, 1, 30, 40, 2, 3].map(phase =>
    root.child(String(phase), new ResourceScope(), phase))
  const target = root.defer('stop', () => {}, 10)
  const closing = root.close()
  assert.deepEqual(await children[3].close(), [])
  children[6].task('back', () => target.release())
  hold.resolve()
  const report = await closing
  assert.deepEqual(report.map(item => item.resource), ['3/back'])
  assert.match(report[0].error.message, /Circular resource wait/)
})
