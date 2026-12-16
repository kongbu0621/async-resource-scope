import assert from 'node:assert/strict'
import { test } from 'node:test'
import { ResourceScope } from '@kongbu0621/async-resource-scope'

function* permutations(steps) {
  if (!steps.length) yield []
  for (const step of steps) {
    for (const rest of permutations(steps.filter(x => x !== step))) yield [step, ...rest]
  }
}

// Oracle uses only the input timeline, before invoking the component.
// First of transfer, early release and close owns the lease. The factory
// commits in the first microtask following settlement, not at resolve().
function predict(order, gap, faults) {
  const winner = order.find(x => ['transfer', 'early', 'close'].includes(x))
  const committed = gap > 0 && order.indexOf('factory') < order.indexOf('close')
  const delivery = faults.factory ? 'failure' : committed ? 'delivered' : 'late'
  const failures = ['interrupt']
  if (winner !== 'transfer') failures.push('lease')
  if (delivery === 'delivered') failures.push('reader')
  if (!faults.factory) failures.push('asset')
  return { winner, delivery, errors: failures.filter(name => faults[name]) }
}

async function trial(order, gap, mask) {
  const names = ['factory', 'interrupt', 'lease', 'reader', 'asset']
  const faults = Object.fromEntries(names.map((name, i) => [name, mask & (1 << i) ? { name } : null]))
  const expected = predict(order, gap, faults)
  const label = order.join(' > ') + ', gap=' + gap + ', mask=' + mask
  const owner = new ResourceScope(), recipient = new ResourceScope()
  const factory = Promise.withResolvers(), reader = Promise.withResolvers()
  const interrupt = Promise.withResolvers(), item = { open: true }, events = []
  let transferred = false, observed, closing, reads = 0, released = 0
  const dispose = () => {
    events.push('lease')
    if (faults.lease) throw faults.lease
  }
  const handle = owner.defer('lease', dispose, 10)
  owner.defer('interrupt', async () => {
    await interrupt.promise
    events.push('interrupt')
    if (faults.interrupt) throw faults.interrupt
  })
  owner.task('reader', async () => {
    let value
    try {
      value = await owner.acquire('asset', () => factory.promise, asset => {
        assert.equal(asset, item)
        assert.equal(asset.open, true)
        released++
        asset.open = false
        events.push('disposed')
        if (faults.asset) throw faults.asset
      })
    } catch (error) {
      if (error === faults.factory) observed = 'failure'
      else {
        assert.match(error.message, /owner began closing/)
        observed = 'late'
      }
      events.push('done')
      return
    }
    observed = 'delivered'
    assert.equal(value, item)
    assert.ok(value.open)
    reads++
    await reader.promise
    assert.ok(value.open)
    reads++
    events.push('done')
    if (faults.reader) throw faults.reader
  })

  for (const step of order) {
    switch (step) {
      case 'factory':
        if (faults.factory) factory.reject(faults.factory)
        else factory.resolve(item)
        break
      case 'read': reader.resolve(); break
      case 'interrupt': interrupt.resolve(); break
      case 'transfer':
        if (expected.winner === 'transfer') {
          handle.disown()
          recipient.defer('lease', dispose)
          transferred = true
        } else assert.throws(() => handle.disown(), /released|closing|closed/)
        break
      case 'early': assert.equal(handle.release(), handle.release()); break
      case 'close': closing = owner.close(); assert.equal(owner.close(), closing); break
    }
    for (let i = 0; i < gap; i++) await Promise.resolve()
  }

  const report = await closing
  assert.equal(report, await owner.close())
  assert.equal(observed, expected.delivery, label)
  assert.equal(reads, observed === 'delivered' ? 2 : 0, label)
  assert.equal(released, faults.factory ? 0 : 1, label)
  assert.equal(events.includes('lease'), !transferred, label)
  if (expected.winner === 'close') assert.ok(events.indexOf('interrupt') < events.indexOf('lease'), label)
  if (expected.winner === 'early') assert.ok(events.indexOf('lease') < events.indexOf('interrupt'), label)
  if (!faults.factory) assert.ok(events.indexOf('done') < events.indexOf('disposed'), label)
  assert.equal(report.length, expected.errors.length, label)
  for (const [i, name] of expected.errors.entries()) {
    assert.equal(report[i].resource, name, label)
    assert.equal(report[i].error, faults[name], label)
  }
  const other = await recipient.close()
  assert.equal(events.filter(x => x === 'lease').length, 1, label)
  assert.equal(other.length, transferred && faults.lease ? 1 : 0, label)
  if (other.length) {
    assert.equal(other[0].resource, 'lease', label)
    assert.equal(other[0].error, faults.lease, label)
  }
}

test('69,120 timelines match the independent delivery, ownership and failure model', async () => {
  let count = 0
  for (const order of permutations(['factory', 'read', 'interrupt', 'transfer', 'early', 'close'])) {
    for (const gap of [0, 1, 3]) {
      for (let mask = 0; mask < 32; mask++) {
        await trial(order, gap, mask)
        count++
      }
    }
  }
  assert.equal(count, 69120)
})
