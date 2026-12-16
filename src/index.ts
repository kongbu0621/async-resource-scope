import { AsyncLocalStorage } from 'node:async_hooks'
import { isPromise } from 'node:util/types'

/** A child failure is prefixed with the names of its enclosing scopes. */
export interface CleanupFailure {
  readonly resource: string
  readonly error: unknown
}
export type CleanupReport = readonly CleanupFailure[]

export interface ResourceHandle {
  /** Completion only. Inspect the owner's close report for errors. */
  release(): Promise<void>
  /** Take responsibility for cleanup before release or shutdown starts. */
  disown(): void
}

type Action = () => void | PromiseLike<void>
type Dispose<T> = (value: T) => void | PromiseLike<void>

interface Position {
  readonly phase: number
  readonly order: number
  index: number
}

interface Group extends Position {
  readonly entries: Set<Entry>
}

interface Entry extends Position {
  readonly name: string
  // The drain joins only this private signal. A handle may expose a
  // separate promise to its callers, never the owner's completion.
  readonly completion: PromiseWithResolvers<void>
  released?: PromiseWithResolvers<void>
  readonly failures: CleanupFailure[]
  action: Action | ResourceScope | undefined
  waiting: Dependency | undefined
  finished: boolean
}

// Promise identity is shared across scopes from this module, without a
// global list of live scopes. A scope depends on all its unfinished entries.
// A queued release also depends on everything ordered before that release.
type Dependency = Delivery | {
  readonly scope: ResourceScope
  readonly entry?: Entry
}
// A factory can be queued before its direct dependency is known. Readers
// wait on this node only until delivery, never on the later disposer.
interface Delivery {
  readonly entry?: never
  waiting: Dependency | undefined
}
const operations = new WeakMap<object, Dependency>()

// A close waits for every unfinished entry. A queued release only waits
// for its predecessors, including earlier registrations in the same phase.
function precedes(candidate: Position, queued: Position): boolean {
  return candidate.phase < queued.phase ||
    (candidate.phase === queued.phase && candidate.order < queued.order)
}

// Public calls can synchronously start more work, including new factories.
// Bound that call stack without handing control to an unrelated microtask.
// Only already-claimed starts spill. Their completions and wait edges still
// belong to the original entries, regardless of which frame runs them.
const maxInlineDepth = 64
let inlineDepth = 0
const pendingStarts: Array<() => void> = []

function startWork(start: () => void, afterSetup = false): void {
  if (inlineDepth >= maxInlineDepth || afterSetup) {
    // Binding can itself trigger a synchronous async hook. Reserve this
    // position first so a reentrant close cannot jump ahead of this start.
    const position = pendingStarts.length
    pendingStarts.push(start)
    pendingStarts[position] = AsyncLocalStorage.bind(start)
    return
  }
  inlineDepth++
  try {
    start()
    if (inlineDepth === 1) {
      // Iteration also sees any starts appended while draining.
      for (const next of pendingStarts) next()
    }
  } finally {
    if (--inlineDepth === 0) pendingStarts.length = 0
  }
}

function callable(value: unknown): void {
  if (typeof value !== 'function') throw new TypeError('Expected a callback.')
}

// Called only for branded promises. Await uses the intrinsic settlement
// path for ordinary local promises, but may invoke a shadowed .then on a
// subclass or a promise from another realm. Observe its real state instead.
function nativeSettlement<T>(value: PromiseLike<T>): PromiseLike<T> {
  if (Object.getPrototypeOf(value) === Promise.prototype && !Object.hasOwn(value, 'constructor')) {
    return value
  }
  return new Promise<T>((resolve, reject) => {
    Promise.prototype.then.call(value, resolve, reject)
  })
}

function failure(resource: string, error: unknown): CleanupFailure {
  return Object.freeze({ resource, error })
}

// A long-lived resource needs only its value and disposer. Never capture
// the acquisition's factory, delivery promise or other temporary state.
function cleanup<T>(value: T, release: Dispose<T>): Action {
  return () => release(value)
}

// The phase schedule and the index of live waits share one ordering.
// Only the latter needs removal at arbitrary positions as promises settle.
// A position belongs to at most one heap at a time.
class OrderedQueue<T extends Position> {
  readonly #heap: T[] = []

  get first(): T | undefined { return this.#heap[0] }

  #put(index: number, item: T): void {
    this.#heap[index] = item
    item.index = index
  }

  #up(index: number, item: T): void {
    while (index > 0) {
      const parent = Math.floor((index - 1) / 2)
      const above = this.#heap[parent]!
      if (!precedes(item, above)) break
      this.#put(index, above)
      index = parent
    }
    this.#put(index, item)
  }

  add(item: T): void {
    this.#up(this.#heap.length, item)
  }

  take(): T {
    const first = this.first!
    this.remove(first)
    return first
  }

  remove(item: T): void {
    const heap = this.#heap
    let i = item.index
    const last = heap.pop()!
    item.index = -1
    if (item === last) return
    if (precedes(last, item)) {
      this.#up(i, last)
      return
    }
    while (2 * i + 1 < heap.length) {
      let child = 2 * i + 1
      if (child + 1 < heap.length && precedes(heap[child + 1]!, heap[child]!)) child++
      if (!precedes(heap[child]!, last)) break
      this.#put(i, heap[child]!)
      i = child
    }
    this.#put(i, last)
  }

  // Prune the whole subtree when its minimum is too late. The graph
  // needs membership only, never a sorted copy of the waiting entries.
  *before(limit?: Position): Iterable<T> {
    if (!limit) {
      yield* this.#heap
      return
    }
    const pending = [0]
    while (pending.length) {
      const i = pending.pop()!
      const item = this.#heap[i]
      if (!item || !precedes(item, limit)) continue
      yield item
      pending.push(2 * i + 1, 2 * i + 2)
    }
  }
}

// All entries waiting on the same operation contribute one graph edge.
// A queued release depends on it only if the earliest caller precedes it.
class Callers extends OrderedQueue<Entry> implements Position {
  index = -1
  constructor(readonly target: Dependency) { super() }
  get phase(): number { return this.first!.phase }
  get order(): number { return this.first!.order }
}

/** One owner. Smaller phases drain first, with FIFO order within a phase. */
export class ResourceScope {
  readonly #groups = new Map<number, Group>()
  #nextOrder = 0
  readonly #callers = new Map<Dependency, Callers>()
  readonly #waits = new OrderedQueue<Callers>()
  readonly #phases = new OrderedQueue<Group>()
  #current = -Infinity
  // Only between accepting a direct start and calling its callback. No
  // reference stays in this set while awaiting the returned promise.
  static readonly #startingScopes = new Set<ResourceScope>()
  static #startAncestors: WeakSet<ResourceScope> | undefined
  #starting = 0
  #parent: { scope: ResourceScope, entry: Entry } | undefined
  #state: 'open' | 'closing' | 'closed' = 'open'
  // Promise allocation can synchronously invoke instrumentation. The first
  // close must be able to publish its identity without allocating anything.
  readonly #result = Promise.withResolvers<CleanupReport>()

  #assertOpen(): void {
    if (this.#state !== 'open') throw new Error('Resource scope is closing or closed.')
  }

  // Allocate before validating ownership. No promise creation or callback
  // may separate the last state/ancestry check from committing the entry.
  #prepareOwned(): PromiseWithResolvers<void> {
    const completion = Promise.withResolvers<void>()
    this.#assertOpen()
    return completion
  }

  #register(name: string, action: Action | ResourceScope, phase: number, completion: PromiseWithResolvers<void>): Entry {
    if (this.#state === 'closed') throw new Error('Resource scope is closed.')
    if (typeof name !== 'string') throw new TypeError('Expected a resource name.')
    if (!Number.isFinite(phase)) throw new RangeError('Expected a finite phase.')
    if (phase < this.#current) throw new RangeError('Resource phase has already passed.')

    let group = this.#groups.get(phase)
    if (!group) {
      group = { phase, order: 0, index: -1, entries: new Set() }
      this.#groups.set(phase, group)
      if (this.#state === 'closing') this.#phases.add(group)
    }
    const entry: Entry = {
      name, phase, order: this.#nextOrder++, index: -1, action, completion,
      failures: [], finished: false, waiting: undefined,
    }
    group.entries.add(entry)
    return entry
  }

  // Update the outer index only with nonempty groups. Detach a group
  // before changing its first caller, since that caller supplies its key.
  #setWait(entry: Entry, target: Dependency | undefined): void {
    if (entry.waiting) {
      const group = this.#callers.get(entry.waiting)!
      this.#waits.remove(group)
      group.remove(entry)
      if (group.first) this.#waits.add(group)
      else this.#callers.delete(entry.waiting)
    }
    entry.waiting = target
    if (target) {
      let group = this.#callers.get(target)
      if (group) this.#waits.remove(group)
      else {
        group = new Callers(target)
        this.#callers.set(target, group)
      }
      group.add(entry)
      this.#waits.add(group)
    }
  }

  #finish(entry: Entry): void {
    entry.finished = true
    entry.action = undefined
    this.#setWait(entry, undefined)
    // A blocked drain may keep receiving late tasks. Retire successes even
    // then, but retain the scheduled group and the positions of failures.
    if (!entry.failures.length) {
      const group = this.#groups.get(entry.phase)!
      group.entries.delete(entry)
      if (!group.entries.size && this.#state === 'open') this.#groups.delete(entry.phase)
    }
    if (entry.released) {
      operations.delete(entry.released.promise)
      entry.released.resolve()
    }
    entry.completion.resolve()
  }

  // A callback can introduce a wait, but so can attaching an existing
  // subtree. Check the prospective edge before changing either owner.
  #assertAcyclic(target: Dependency, source?: Entry, delivery?: Delivery): void {
    const pending = [target]
    const visited = new Set<Dependency>()
    while (pending.length) {
      const next = pending.pop()!
      if (visited.has(next)) continue
      visited.add(next)
      if ('waiting' in next) {
        if (next === delivery) throw new Error('Circular resource wait.')
        if (next.waiting) pending.push(next.waiting)
        continue
      }
      const { scope, entry } = next
      if (entry) {
        if (entry === source) throw new Error('Circular resource wait.')
        if (entry.waiting) pending.push(entry.waiting)
        // An active release no longer waits on its queue.
        if (!entry.action) continue
      }
      // The proposed edge is not in the index yet. Attaching a child
      // (no source entry) is circular only if we reach this whole scope.
      if (scope === this && (!entry || (source && precedes(source, entry)))) {
        throw new Error('Circular resource wait.')
      }
      for (const group of scope.#waits.before(entry)) pending.push(group.target)
    }
  }

  // Foreign promises (including async wrappers) are opaque.
  #checkWait(source: Entry, value: unknown, delivery?: Delivery): void {
    if (value === null || typeof value !== 'object') return
    let target = operations.get(value)
    if (!target) return
    // A known factory edge never changes targets. Flatten direct chains
    // while keeping a reference to any factory that has yet to start.
    if ('waiting' in target && target.waiting) target = target.waiting
    this.#assertAcyclic(target, source, delivery)
    if (delivery) delivery.waiting = target
    this.#setWait(source, target)
  }

  #invoke(entry: Entry, action: Action): ReturnType<Action> {
    const result = action()
    this.#checkWait(entry, result)
    // Let await observe native settlement directly. Fluent synchronous APIs
    // may return a non-thenable object, which must not introduce a yield.
    if (!result) return
    if (isPromise(result)) return nativeSettlement<void>(result)
    const then = result.then
    if (typeof then === 'function') {
      // Read a foreign getter once and preserve the original receiver.
      return { then: (ok, fail) => Reflect.apply(then, result, [ok, fail]) }
    }
  }

  // Resolve ancestry only if a cleanup actually overlaps pending starts.
  // Reuse it across unrelated cleanups until membership or ownership changes.
  #hasPendingStart(): boolean {
    if (this.#starting) return true
    if (!ResourceScope.#startingScopes.size) return false
    if (!ResourceScope.#startAncestors) {
      const ancestors = new WeakSet<ResourceScope>()
      for (const start of ResourceScope.#startingScopes) {
        for (let owner = start.#parent?.scope; owner; owner = owner.#parent?.scope) {
          if (ancestors.has(owner)) break
          ancestors.add(owner)
        }
      }
      ResourceScope.#startAncestors = ancestors
    }
    return ResourceScope.#startAncestors.has(this)
  }

  // The executor's own promise and context binding may trigger close
  // before we can call the user. Once inside the callback, a deliberate
  // close must still start immediately, including on a direct wait cycle.
  #claimStart<T>(callback: () => T): () => T {
    if (++this.#starting === 1) {
      ResourceScope.#startingScopes.add(this)
      ResourceScope.#startAncestors = undefined
    }
    return () => {
      if (--this.#starting === 0) {
        ResourceScope.#startingScopes.delete(this)
        ResourceScope.#startAncestors = undefined
      }
      return callback()
    }
  }

  #start(entry: Entry, direct = false): void {
    const action = entry.action
    if (!action) return
    // The completion promise exists and the action is claimed before any
    // callback can synchronously re-enter release() or close().
    entry.action = undefined
    if (typeof action !== 'function') {
      // Only the child can finish this slot, via #completeParentEntry.
      action.#beginClose(true)
      return
    }
    if (direct) {
      // A manual release may itself be the only interrupt. Claim it now,
      // but queue its callback behind starts accepted before this call.
      // Check before counting this release so it never waits for itself.
      const afterSetup = entry.released !== undefined && this.#hasPendingStart()
      const run = this.#claimStart(action)
      startWork(() => { void this.#execute(entry, run) }, afterSetup)
    } else void this.#execute(entry, action)
  }

  async #execute(entry: Entry, action: Action): Promise<void> {
    try {
      const pending = this.#invoke(entry, action)
      if (pending) await pending
    } catch (error) {
      entry.failures.push(failure(entry.name, error))
    }
    this.#finish(entry)
  }

  /** Register an interrupt (default phase 0) or an explicitly phased cleanup. */
  defer(name: string, action: Action, phase = 0): ResourceHandle {
    callable(action)
    const released = Promise.withResolvers<void>()
    const entry = this.#register(name, action, phase, this.#prepareOwned())
    entry.released = released
    operations.set(released.promise, { scope: this, entry })
    return ResourceScope.#handle(released.promise)
  }

  // A retained terminal handle must not pin the owner, its report, or the
  // original errors. #finish removes the operation, leaving only the promise.
  static #handle(completed: Promise<void>): ResourceHandle {
    return {
      release: () => {
        const active = operations.get(completed)
        if (active?.entry && active.scope.#state === 'open') active.scope.#start(active.entry, true)
        return completed
      },
      disown: () => {
        const active = operations.get(completed)
        if (!active?.entry?.action) throw new Error('Resource already released or transferred.')
        active.scope.#assertOpen()
        active.scope.#finish(active.entry)
      },
    }
  }

  /** Return the same value and dispose it after its registered users. */
  own<T>(name: string, value: T, release: Dispose<T>, phase = 200): T {
    callable(release)
    this.#register(name, cleanup(value, release), phase, this.#prepareOwned())
    return value
  }

  /** Attach a single open child. Its phases are local to the child. */
  child(name: string, child: ResourceScope, phase = 200): ResourceScope {
    const completion = this.#prepareOwned()
    child.#assertOpen()
    if (child.#parent) throw new Error('Child scope already has a parent.')
    for (let ancestor: ResourceScope | undefined = this; ancestor; ancestor = ancestor.#parent?.scope) {
      if (ancestor === child) throw new Error('Circular scope ownership.')
    }
    const dependency = { scope: child }
    // An open scope can already be a shutdown dependency through its
    // parent, even though its own close has not started yet.
    if (this.#parent) this.#assertAcyclic(dependency)
    const entry = this.#register(name, child, phase, completion)
    this.#setWait(entry, dependency)
    child.#parent = { scope: this, entry }
    ResourceScope.#startAncestors = undefined
    return child
  }

  /** Reserve cleanup before invoking the factory. A late value is never delivered. */
  acquire<T>(
    name: string,
    factory: () => PromiseLike<T>,
    release: Dispose<T>,
    phase = 200,
  ): Promise<T> {
    callable(factory)
    callable(release)
    const ready = Promise.withResolvers<Action | undefined>()
    const result = Promise.withResolvers<T>()
    void result.promise.catch(() => {})
    const entry: Entry = this.#register(name, async () => {
      const action = await ready.promise
      if (action) await this.#invoke(entry, action)
    }, phase, this.#prepareOwned())

    const delivery: Delivery = { waiting: undefined }
    operations.set(result.promise, delivery)

    const prepared = (dispose: Action | undefined) => {
      operations.delete(result.promise)
      delivery.waiting = undefined
      this.#setWait(entry, undefined)
      // If the drain has already claimed the slot it alone finishes it.
      if (entry.action) {
        if (dispose) entry.action = dispose
        else this.#finish(entry)
      }
      ready.resolve(dispose)
    }
    const startFactory = this.#claimStart(factory)
    const deliver = async () => {
      let value: T
      try {
        const raw = startFactory()
        this.#checkWait(entry, raw, delivery)
        value = await (isPromise(raw) ? nativeSettlement<T>(raw) : raw)
      } catch (error) {
        prepared(undefined)
        result.reject(error)
        return
      }
      // Never join disposal: an earlier task may await this rejection.
      const accepted = this.#state === 'open'
      prepared(cleanup(value, release))
      if (accepted) result.resolve(value)
      else result.reject(new Error('Resource acquisition completed after its owner began closing.'))
    }
    startWork(() => { void deliver() })
    return result.promise
  }

  /** Start immediately. Include the whole lifetime of any borrowed resource. */
  task(name: string, action: Action, phase = 100): void {
    callable(action)
    this.#start(this.#register(name, action, phase, Promise.withResolvers<void>()), true)
  }

  /** All callers share this promise, including reentrant callers. */
  close(): Promise<CleanupReport> {
    this.#beginClose(false)
    return this.#result.promise
  }

  #beginClose(nested: boolean): void {
    if (this.#state !== 'open') return
    this.#state = 'closing'
    operations.set(this.#result.promise, { scope: this })
    for (const group of this.#groups.values()) this.#phases.add(group)
    // Publish CLOSING immediately, even when the drain must start later.
    const report: CleanupFailure[] = []
    const begin = () => { void this.#drain(report, begin).catch(this.#result.reject) }
    if (nested) void Promise.resolve().then(begin)
    else startWork(begin)
  }

  // Both independent and parent-driven closes publish to the same slot
  // before any waiter resumes. Never join the child's public close promise.
  #completeParentEntry(report: CleanupReport): void {
    if (!this.#parent) return
    const { scope, entry } = this.#parent
    this.#parent = undefined
    for (const item of report) {
      entry.failures.push(failure(entry.name + '/' + item.resource, item.error))
    }
    scope.#finish(entry)
  }

  async #drain(report: CleanupFailure[], resume: () => void): Promise<void> {
    while (this.#groups.size) {
      const group = this.#phases.take()
      const { phase } = group
      for (const entry of group.entries) {
        // Even a previous cleanup may have queued a start. Resume in the
        // same turn, before advancing the phase or firing an interrupt.
        if (this.#hasPendingStart()) {
          this.#phases.add(group)
          startWork(resume, true)
          return
        }
        this.#current = phase
        this.#start(entry)
        // A sequence of synchronous cleanups must finish before yielding.
        if (!entry.finished) await entry.completion.promise
        if (entry.failures.length) {
          for (const item of entry.failures) report.push(item)
          group.entries.delete(entry) // A resumed drain must not report it twice.
        }
      }
      this.#groups.delete(phase)
    }
    // Finish the parent slot in the same turn as the child. Deferring this
    // to a .then() would make an already closed child yield the parent drain.
    operations.delete(this.#result.promise)
    this.#state = 'closed'
    this.#completeParentEntry(report)
    this.#result.resolve(Object.freeze(report))
  }
}
