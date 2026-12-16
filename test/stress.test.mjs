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
