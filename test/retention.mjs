// Optional V8 diagnostic. GC timing is not part of the public contract.
// Run after building with: node --expose-gc test/retention.mjs
import assert from 'node:assert/strict'
import { createHook } from 'node:async_hooks'
import { setImmediate as nextTurn } from 'node:timers/promises'
import { ResourceScope } from '@kongbu0621/async-resource-scope'

if (!global.gc) throw Error('Run node --expose-gc test/retention.mjs')
const handles = []
const refs = { unrelated: [], factory: [], delivery: [], value: [], disposer: [], child: [], late: [] }

function observe(group, object) {
  refs[group].push(new WeakRef(object))
  return object
}

async function keepHandle(mode) {
  const owner = new ResourceScope()
  const cause = observe('unrelated', {})
  owner.defer('unrelated', () => { throw cause })
  const h = owner.defer('terminal', () => {
    if (mode === 'failed') throw Error('injected')
    if (mode === 'async') return Promise.resolve()
  })
  if (mode === 'disown') h.disown()
  if (mode === 'early') await h.release()
  assert.equal((await owner.close())[0].error, cause)
  handles.push(h)
}

// Isolate the closures so that the diagnostic does not keep the producer
// alive through a shared caller environment.
function factory() {
  const input = observe('factory', {})
  return async () => {
    assert.ok(input)
    return observe('value', {})
  }
}

let disposed = 0
function disposer() {
  const state = observe('disposer', {})
  return value => {
    assert.ok(state && value)
    disposed++
  }
}

async function sample(label) {
  for (let i = 0; i < 8; i++) {
    await nextTurn()
    global.gc()
  }
  console.log(label, Object.fromEntries(Object.entries(refs).map(([name, group]) =>
    [name, group.filter(ref => ref.deref() !== undefined).length])))
}

for (const mode of ['disown', 'early', 'failed', 'async']) {
  for (let i = 0; i < 200; i++) await keepHandle(mode)
}
const scope = new ResourceScope()
async function closeChild(i) {
  const child = observe('child', scope.child(String(i), new ResourceScope()))
  if (i % 5 === 0) child.defer('file', () => { throw i })
  await child.close()
}
for (let i = 0; i < 1000; i++) await closeChild(i)
for (let i = 0; i < 500; i++) {
  await observe('delivery', scope.acquire('item', factory(), disposer()))
}
await sample('open')
assert.equal(disposed, 0)
assert.deepEqual(await scope.close(), Array.from({ length: 200 }, (_, i) =>
  ({ resource: (i * 5) + '/file', error: i * 5 })))
assert.equal(disposed, 500)
await sample('closed')
for (const h of handles) {
  assert.equal(h.release(), h.release())
  assert.throws(() => h.disown())
}

// Track only the promises allocated while registering synchronous tasks.
// An unrelated pending interrupt must not retain those completed tasks.
const blocked = new ResourceScope(), hold = Promise.withResolvers()
blocked.defer('hold', () => hold.promise)
const closing = blocked.close()
const hook = createHook({
  init(_id, type, _trigger, resource) {
    if (type === 'PROMISE') observe('late', resource)
  },
})
hook.enable()
try {
  for (let i = 0; i < 10000; i++) blocked.task('done', () => {})
} finally {
  hook.disable()
}
await sample('blocked')
hold.resolve()
assert.deepEqual(await closing, [])
await sample('drained')
