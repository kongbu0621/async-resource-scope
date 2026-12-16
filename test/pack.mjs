import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { copyFileSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

const npm = process.env.npm_execpath
if (!npm) throw Error('Run npm run test:pack')
const dir = mkdtempSync(join(tmpdir(), 'scope consumer '))
const node = (cwd, ...args) => execFileSync(process.execPath, args, {
  cwd, encoding: 'utf8', timeout: 60000, stdio: ['ignore', 'pipe', 'inherit'],
})
const name = '@kongbu0621/async-resource-scope'
try {
  // Build at pack time, then use only the installed contents in a separate project.
  const [pkg] = JSON.parse(node(process.cwd(), npm, 'pack', '--json', '--pack-destination', dir))
  const examples = ['temporary-file.mjs', 'connection.mjs']
  assert.equal(pkg.name, name)
  assert.deepEqual(pkg.files.map(f => f.path).sort(), [
    'LICENSE', 'README.md', 'dist/index.d.ts', 'dist/index.js', 'docs/API.md',
    'examples/connection.mjs', 'examples/temporary-file.mjs', 'package.json',
  ])
  writeFileSync(join(dir, 'package.json'), JSON.stringify({ name: 'scope-consumer', type: 'module', private: true }))
  node(dir, npm, 'install', '--offline', '--ignore-scripts', '--no-audit', '--no-fund',
    '--omit=dev', join(dir, pkg.filename))
  const tree = JSON.parse(node(dir, npm, 'ls', '--omit=dev', '--all', '--json'))
  assert.deepEqual(Object.keys(tree.dependencies), [name])
  assert.equal(tree.dependencies[name].version, pkg.version)
  assert.deepEqual(tree.dependencies[name].dependencies ?? {}, {})
  for (const example of examples) {
    copyFileSync(join(dir, 'node_modules', name, 'examples', example), join(dir, example))
    console.log(node(dir, example).trim())
  }
  copyFileSync('test/contract.ts', join(dir, 'contract.ts'))
  node(dir, join(process.cwd(), 'node_modules/typescript/bin/tsc'), '--noEmit', '--strict',
    '--target', 'es2024', '--module', 'NodeNext', '--lib', 'es2024', 'contract.ts')
  console.log(pkg.filename, pkg.integrity, '8 files, zero runtime dependencies, consumer types OK')
} finally {
  rmSync(dir, { recursive: true, force: true })
}
