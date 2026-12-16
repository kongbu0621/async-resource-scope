import { ResourceScope, type ResourceHandle, type CleanupReport, type CleanupFailure } from '@kongbu0621/async-resource-scope'

const scope = new ResourceScope()
const handle: ResourceHandle = scope.defer('notify', () => {})
const owned = scope.own('item', { id: 1 }, item => { item.id++ })
const child: ResourceScope = scope.child('sub', new ResourceScope())
child.task('work', async () => {
  const value: number = await child.acquire('amount', async () => owned.id, n => { n.toFixed() })
  value.toFixed()
})
void handle.release()
const done: Promise<CleanupReport> = scope.close()
const report = await done
const failure: CleanupFailure | undefined = report[0]
if (failure) {
  // @ts-expect-error failures are immutable
  failure.resource = 'wrong'
  // @ts-expect-error the thrown value must be narrowed
  failure.error.message
}
// @ts-expect-error no mutating the result
report.push(failure)
// @ts-expect-error a disposer must accept the acquired value
scope.acquire('bad', async () => 42, (s: string) => { s.toUpperCase() })
// @ts-expect-error an unbranded object cannot be a child
scope.child('fake', { close: scope.close })
