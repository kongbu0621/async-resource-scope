import assert from 'node:assert/strict'
import { ResourceScope } from '@kongbu0621/async-resource-scope'

const owner = new ResourceScope()
const transport = owner.child('transport', new ResourceScope())
const events = []
const controller = new AbortController()
const connection = transport.own('connection', { open: true }, value => {
  value.open = false
  events.push('disposed')
})

// The parent must be able to interrupt the work it joins. The child owns
// destruction, which happens only when the reader has stopped using it.
owner.defer('interrupt', () => {
  events.push('interrupted')
  controller.abort()
})
owner.task('reader', async () => {
  await new Promise(resolve => controller.signal.addEventListener('abort', resolve, { once: true }))
  assert.equal(connection.open, true)
  events.push('reader finished')
})

const first = owner.close()
assert.equal(first, owner.close())
assert.deepEqual(await first, [])
assert.deepEqual(events, ['interrupted', 'reader finished', 'disposed'])
assert.equal(connection.open, false)
console.log(events.join(' → '))
