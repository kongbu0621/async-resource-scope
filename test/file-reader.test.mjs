import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, open, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ResourceScope } from '../dist/index.js'

for (const mib of [16, 64, 256]) {
  test('interrupt a pending file read before disposing a ' + mib + ' MiB sparse file', async t => {
    const dir = await mkdtemp(join(tmpdir(), 'scope-reader-'))
    t.after(() => rm(dir, { recursive: true, force: true }))
    const owner = new ResourceScope()
    const stop = new AbortController()
    const order = []
    const file = owner.own('file', await open(join(dir, 'input'), 'wx+'), async handle => {
      order.push('dispose')
      await handle.close()
    })
    t.after(() => owner.close())
    const end = mib * 1024 * 1024
    await file.write(Buffer.from([42]), 0, 1, end - 1)
    owner.defer('interrupt', () => {
      order.push('cancel')
      stop.abort()
    })
    const buffer = Buffer.alloc(65536)
    const ready = Promise.withResolvers()
    owner.task('copy', async () => {
      const read = file.read(buffer, 0, buffer.length, end - buffer.length)
      ready.resolve()
      const { bytesRead } = await read
      assert.equal(bytesRead, buffer.length)
      assert.equal(buffer.at(-1), 42)
      assert.equal(stop.signal.aborted, true)
      assert.ok(file.fd >= 0)
      order.push('settled')
    })
    await ready.promise
    const closing = owner.close()
    assert.equal(owner.close(), closing)
    assert.deepEqual(await closing, [])
    assert.deepEqual(order, ['cancel', 'settled', 'dispose'])
    assert.equal(file.fd, -1)
  })
}
