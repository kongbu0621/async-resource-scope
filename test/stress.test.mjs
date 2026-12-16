import { test } from 'node:test'
import assert from 'node:assert/strict'
import { ResourceScope } from '@kongbu0621/async-resource-scope'

test('20,000 registrations, transfers, early release and 1,000 shared close calls', async () => {
  const s = new ResourceScope()
  const expected = [], released = [], failures = [], early = []
  for (let i = 0; i < 20000; i++) {
    const phase = (i * 53) % 101 - 50
    const h = s.defer(String(i), () => {
      released.push(i)
      if (i % 67 === 0) throw i
    }, phase)
    if (i % 11 === 0) {
      h.disown()
      continue
    }
    if (i % 67 === 0) failures.push({ phase, i })
    if (i % 17 === 0) {
      early.push(i)
      void h.release()
    } else expected.push({ phase, i })
  }
  const promises = Array.from({ length: 1000 }, () => s.close())
  assert.ok(promises.every(p => p === promises[0]))
  const report = await promises[0]
  const order = (a, b) => a.phase - b.phase || a.i - b.i
  assert.deepEqual(released, early.concat(expected.sort(order).map(x => x.i)))
  assert.deepEqual(report.map(f => f.error), failures.sort(order).map(x => x.i))
})

test('5,000 outstanding factories settle in reverse during cancellation, including failures', async () => {
  const s = new ResourceScope()
  const gates = Array.from({ length: 5000 }, () => Promise.withResolvers())
  const seen = [], values = [], errors = []
  for (const [i, gate] of gates.entries()) {
    if (i % 13 !== 0) {
      values.push(i)
      if (i % 37 === 0) errors.push(i)
    }
    s.task(String(i), async () => {
      const p = s.acquire('resource', () => gate.promise, value => {
        seen.push(value)
        if (value % 37 === 0) throw value
      })
      await assert.rejects(p, e => i % 13 === 0 ? e === i : /owner began closing/.test(e.message))
    })
  }
  const closing = s.close()
  for (let i = gates.length - 1; i >= 0; i--) {
    if (i % 13 === 0) gates[i].reject(i)
    else gates[i].resolve(i)
  }
  const report = await closing
  assert.deepEqual(seen, values)
  assert.deepEqual(report.map(x => x.error), errors)
})

test('deep nesting closes without exhausting the call stack', async () => {
  const s = new ResourceScope()
  let leaf = s
  for (let i = 0; i < 3000; i++) leaf = leaf.child('n', new ResourceScope())
  assert.throws(() => leaf.child('back', s))
  leaf.defer('end', () => { throw 1 })
  assert.deepEqual(await s.close(), [{ resource: 'n/'.repeat(3000) + 'end', error: 1 }])
})

test('2,000 late tasks in mixed phases append without changing failure order', async () => {
  const s = new ResourceScope(), expected = []
  s.defer('producer', () => {
    for (let i = 0; i < 2000; i++) {
      const phase = (i * 31) % 211
      expected.push({ phase, i })
      s.task('late', async () => { throw i }, phase)
    }
  })
  const failures = await s.close()
  assert.deepEqual(failures.map(f => f.error), expected.sort((a, b) => a.phase - b.phase).map(x => x.i))
})

test('seeded interleavings match an independent registration and disposal log', async () => {
  let seed = 101
  const random = n => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return Math.floor(seed / 2 ** 32 * n)
  }
  const ordered = (a, b) => a.phase - b.phase || a.id - b.id
  for (let trial = 0; trial < 200; trial++) {
    const scope = new ResourceScope()
    const actual = [], early = [], retained = [], failed = [], callbacks = []
    for (let id = 0; id < 40; id++) {
      const phase = random(11) - 5
      const action = random(5)
      const cause = random(7) === 0 ? Error(String(id)) : null
      const item = { id, phase, cause }
      if (action === 4) {
        const gate = Promise.withResolvers()
        scope.task(String(id), () => gate.promise, phase)
        callbacks.splice(random(callbacks.length + 1), 0, () => cause ? gate.reject(cause) : gate.resolve())
      } else {
        const h = scope.defer(String(id), () => {
          actual.push(id)
          if (cause) throw cause
        }, phase)
        if (action === 0) {
          h.disown()
          continue
        }
        if (action === 1) {
          early.push(id)
          void h.release()
        } else retained.push(item)
      }
      if (cause) failed.push(item)
    }
    const cut = random(callbacks.length + 1)
    for (const callback of callbacks.slice(0, cut)) callback()
    await Promise.resolve()
    const closed = scope.close()
    for (const callback of callbacks.slice(cut)) callback()
    const report = await closed
    assert.deepEqual(actual, early.concat(retained.sort(ordered).map(t => t.id)))
    assert.equal(report.length, failed.length)
    for (const [index, item] of failed.sort(ordered).entries()) {
      assert.equal(report[index].error, item.cause)
      assert.equal(report[index].resource, String(item.id))
    }
  }
})

test('3,000 directly chained early releases finish once without yielding to a queued writer', async () => {
  const scope = new ResourceScope(), seen = []
  const handles = []
  for (let i = 0; i < 3000; i++) {
    handles.push(scope.defer(String(i), () => {
      seen.push(i)
      return handles[i + 1]?.release()
    }))
  }
  queueMicrotask(() => { seen.push('writer') })
  const done = handles[0].release()
  assert.deepEqual(seen, handles.map((_, i) => i))
  assert.equal(handles[0].release(), done)
  await done
  assert.deepEqual(await scope.close(), [])
  assert.equal(seen.length, 3001)
  assert.equal(seen.at(-1), 'writer')
})

test('3,000 directly chained close calls publish a single completion for each scope', async () => {
  const scopes = Array.from({ length: 3000 }, () => new ResourceScope())
  const seen = []
  for (const [i, s] of scopes.entries()) {
    s.defer('next', () => {
      seen.push(i)
      return scopes[i + 1]?.close()
    })
  }
  const closed = scopes[0].close()
  assert.deepEqual(seen, scopes.map((_, i) => i))
  assert.equal(closed, scopes[0].close())
  assert.deepEqual(await closed, [])
  for (const s of scopes) assert.deepEqual(await s.close(), [])
  assert.equal(seen.length, scopes.length)
})

test('deep reentry preserves claims and detects a cycle across release and close boundaries', async () => {
  for (const size of [63, 64, 65, 129, 3000]) {
    const source = new ResourceScope(), other = new ResourceScope()
    const calls = [], handles = []
    for (let i = 0; i < size; i++) {
      handles.push(source.defer(String(i), () => {
        calls.push(i)
        if (i + 1 === size) return other.close()
        const result = handles[i + 1].release()
        assert.equal(handles[i + 1].release(), result)
        assert.throws(() => handles[i + 1].disown())
        return result
      }))
    }
    other.defer('loop', () => handles[0].release())
    other.defer('tail', () => { calls.push('tail') })
    await handles[0].release()
    // The broken edge may be on either side. Only both reports imply that
    // the other scope's tail has also finished.
    const failures = [...await source.close(), ...await other.close()]
    assert.deepEqual(calls, [...handles.keys(), 'tail'])
    assert.equal(failures.length, 1)
    assert.match(failures[0].error.message, /Circular resource wait/)
  }
})

// Independent oracle for a graph where each node has at most one successor.
// Each traversal can discover at most one cycle, and a visited path is final.
function countCycles(next) {
  const done = new Set()
  let cycles = 0
  for (const start of next.keys()) {
    let node = start
    const path = new Set()
    while (node < next.length && !done.has(node)) {
      if (path.has(node)) {
        cycles++
        break
      }
      path.add(node)
      node = next[node]
    }
    for (const item of path) done.add(item)
  }
  return cycles
}

test('all five-node direct wait graphs report exactly one error per cycle', async () => {
  const size = 5, choices = size + 1 // each node may also have no successor
  for (let code = 0; code < choices ** size; code++) {
    const next = Array.from({ length: size }, (_, i) => Math.floor(code / choices ** i) % choices)
    const expected = countCycles(next)
    const s = new ResourceScope(), calls = Array(size).fill(0)
    const handles = next.map((j, i) => s.defer(String(i), () => {
      calls[i]++
      return handles[j]?.release()
    }))
    await Promise.all(handles.map(h => h.release()))
    const errors = await s.close()
    assert.equal(errors.length, expected, JSON.stringify(next))
    assert.ok(calls.every(n => n === 1))
    for (const item of errors) assert.match(item.error.message, /Circular resource wait/)

    const scopes = next.map(() => new ResourceScope())
    next.forEach((j, i) => scopes[i].defer(String(i), () => {
      calls[i]++
      return scopes[j]?.close()
    }))
    const nested = (await Promise.all(scopes.map(owner => owner.close()))).flat()
    assert.equal(nested.length, expected, JSON.stringify(next))
    assert.ok(calls.every(n => n === 2))
    for (const item of nested) assert.match(item.error.message, /Circular resource wait/)
  }
})

test('deep release and close preserve the initiating async context across stack boundaries', async () => {
  const { AsyncLocalStorage } = await import('node:async_hooks')
  const context = new AsyncLocalStorage()
  for (const mode of ['release', 'close']) {
    const root = new ResourceScope(), chain = [], starts = [], ends = []
    const run = i => context.run(i, () => mode === 'close' ? chain[i].close() : chain[i].release())
    const size = 200
    for (let i = 0; i < size; i++) {
      const action = () => {
        starts.push(context.getStore())
        const next = i + 1 < size ? run(i + 1) : Promise.resolve()
        return next.then(() => { ends.push(context.getStore()) })
      }
      if (mode === 'release') chain.push(root.defer(String(i), action))
      else {
        const scope = new ResourceScope()
        scope.defer(String(i), action)
        chain.push(scope)
      }
    }
    const pending = run(0)
    assert.equal(context.getStore(), undefined)
    await pending
    assert.deepEqual(starts, [...chain.keys()])
    assert.deepEqual(ends, [...chain.keys()].reverse())
    assert.equal(context.getStore(), undefined)
    assert.deepEqual(await root.close(), [])
  }
})

test('20,000 late tasks can join one queued release without hiding a real cycle', async () => {
  const scope = new ResourceScope(), gate = Promise.withResolvers(), events = []
  let started = 0
  scope.defer('start', () => {
    for (let i = 0; i < 20000; i++) {
      scope.task('waiter', () => { started++; return shared.release() }, i % 2 ? 10 : 100)
    }
    scope.task('back edge', () => later.release(), 100)
  }, 0)
  const shared = scope.defer('shared', () => { events.push('shared'); return gate.promise }, 10)
  const later = scope.defer('later', () => { events.push('later') }, 200)
  const closing = scope.close()
  assert.equal(started, 20000)
  assert.deepEqual(events, ['shared'])
  gate.resolve()
  const report = await closing
  assert.deepEqual(events, ['shared', 'later'])
  assert.deepEqual(report.map(item => item.resource), ['back edge'])
  assert.match(report[0].error.message, /Circular resource wait/)
})
