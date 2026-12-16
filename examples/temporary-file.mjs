import assert from 'node:assert/strict'
import { mkdtemp, open, readFile, rm, stat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ResourceScope } from '@kongbu0621/async-resource-scope'

const scope = new ResourceScope()
const directory = await mkdtemp(join(tmpdir(), 'resource-scope-'))
scope.own('directory', directory, path => rm(path, { recursive: true }), 300)
try {
  const path = join(directory, 'note.txt')
  const file = await scope.acquire('note', () => open(path, 'wx'), handle => handle.close())
  await file.writeFile('temporary contents')
  assert.equal(await readFile(path, 'utf8'), 'temporary contents')
} finally {
  // The file closes at 200, before its directory at 300.
  assert.deepEqual(await scope.close(), [])
}
await assert.rejects(stat(directory), { code: 'ENOENT' })
console.log('Temporary file closed and directory removed.')
