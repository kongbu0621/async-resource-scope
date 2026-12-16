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

interface Entry {
  readonly name: string
  readonly phase: number
  readonly index: number
  readonly completion: PromiseWithResolvers<void>
  readonly failures: CleanupFailure[]
  action: Action | undefined
  waiting: Dependency | undefined
  finished: boolean
}

// Promise identity is shared across scopes from this module, without a
// global list of live scopes. A scope depends on all its unfinished entries.
// A queued release also depends on everything ordered before that release.
interface Dependency {
  readonly scope: ResourceScope
  readonly entry?: Entry
}
const operations = new WeakMap<object, Dependency>()

function precedes(a: Entry, b: Entry): boolean {
  return a.phase < b.phase || (a.phase === b.phase && a.index < b.index)
}

function callable(value: unknown): void {
  if (typeof value !== 'function') throw new TypeError('Expected a callback.')
}

function failure(resource: string, error: unknown): CleanupFailure {
  return Object.freeze({ resource, error })
}

/** One owner. Smaller phases drain first, with FIFO order within a phase. */
export class ResourceScope {
  #groups = new Map<number, Set<Entry>>()
  #order: number[] = []
  #current = -Infinity
  #parent: ResourceScope | undefined
  #nextIndex = 0
  #closing: Promise<CleanupReport> | undefined
  #closed = false

  #assertOpen(): void {
    if (this.#closing) throw new Error('Resource scope is closing or closed.')
  }

  #register(name: string, action: Action, phase: number): Entry {
    if (this.#closed) throw new Error('Resource scope is closed.')
    if (typeof name !== 'string') throw new TypeError('Expected a resource name.')
    callable(action)
    if (!Number.isFinite(phase)) throw new RangeError('Expected a finite phase.')
    if (phase < this.#current) throw new RangeError('Resource phase has already passed.')

    let group = this.#groups.get(phase)
    if (!group) {
      group = new Set()
      this.#groups.set(phase, group)
      // Only tasks can introduce a new phase during the drain. The current
      // group stays live so same-phase arrivals append to its Set iterator.
      if (this.#closing) {
        let i = this.#order.length
        while (i && this.#order[i - 1]! < phase) i--
        this.#order.splice(i, 0, phase)
      }
    }
    const entry: Entry = {
      name, phase, action, index: this.#nextIndex++,
      failures: [], finished: false, waiting: undefined,
      completion: Promise.withResolvers<void>(),
    }
    group.add(entry)
    return entry
  }

  #finish(entry: Entry): void {
    entry.finished = true
    entry.action = undefined
    entry.waiting = undefined
    operations.delete(entry.completion.promise)
    entry.completion.resolve()
    // Do not retain settled work in a long-lived open scope. Failed entries
    // stay in their original positions to keep error order deterministic.
    if (!this.#closing && !entry.failures.length) {
      const group = this.#groups.get(entry.phase)!
      group.delete(entry)
      if (!group.size) this.#groups.delete(entry.phase)
    }
  }

  // Only callbacks that directly return a known promise add a wait edge.
  // Before adopting that promise, check whether it already depends on us.
  // Application-defined promises (including async wrappers) are opaque.
  #checkWait(source: Entry, value: unknown): void {
    if (value === null || typeof value !== 'object') return
    const target = operations.get(value)
    if (!target) return
    const pending = [target]
    const visited = new Set<Dependency>()
    while (pending.length) {
      const next = pending.pop()!
      if (visited.has(next)) continue
      visited.add(next)
      const { scope, entry } = next
      if (entry === source) throw new Error('Circular resource wait.')
      if (entry?.waiting) pending.push(entry.waiting)
      if (entry && !entry.action) continue // already running or complete
      for (const group of scope.#groups.values()) {
        for (const candidate of group) {
          if (candidate.finished || (entry && !precedes(candidate, entry))) continue
          if (candidate === source) throw new Error('Circular resource wait.')
          if (candidate.waiting) pending.push(candidate.waiting)
        }
      }
    }
    source.waiting = target
  }

  #start(entry: Entry): void {
    const action = entry.action
    if (!action) return
    // The completion promise exists and the action is claimed before any
    // callback can synchronously re-enter release() or close().
    entry.action = undefined
    const fail = (error: unknown) => {
      entry.failures.push(failure(entry.name, error))
      this.#finish(entry)
    }
    try {
      const result = action()
      this.#checkWait(entry, result)
      if (result != null && (typeof result === 'object' || typeof result === 'function')) {
        void Promise.resolve(result).then(() => this.#finish(entry), fail)
      } else {
        this.#finish(entry)
      }
    } catch (error) {
      fail(error)
    }
  }

  /** Register an interrupt (default phase 0) or an explicitly phased cleanup. */
  defer(name: string, action: Action, phase = 0): ResourceHandle {
    this.#assertOpen()
    const entry = this.#register(name, action, phase)
    operations.set(entry.completion.promise, { scope: this, entry })
    return {
      release: () => {
        if (!this.#closing) this.#start(entry)
        return entry.completion.promise
      },
      disown: () => {
        this.#assertOpen()
        if (!entry.action) throw new Error('Resource already released or transferred.')
        this.#finish(entry)
      },
    }
  }

  /** Return the same value and dispose it after its registered users. */
  own<T>(name: string, value: T, release: Dispose<T>, phase = 200): T {
    callable(release)
    this.defer(name, () => release(value), phase)
    return value
  }

  /** Attach a single open child. Its phases are local to the child. */
  child(name: string, child: ResourceScope, phase = 200): ResourceScope {
    this.#assertOpen()
    child.#assertOpen()
    if (child.#parent) throw new Error('Child scope already has a parent.')
    for (let ancestor: ResourceScope | undefined = this; ancestor; ancestor = ancestor.#parent) {
      if (ancestor === child) throw new Error('Circular scope ownership.')
    }
    const entry = this.#register(name, async () => {
      for (const item of await child.#beginClose(true)) {
        entry.failures.push(failure(name + '/' + item.resource, item.error))
      }
    }, phase)
    entry.waiting = { scope: child }
    child.#parent = this
    return child
  }

  /** Reserve cleanup before invoking the factory. A late value is never delivered. */
  acquire<T>(
    name: string,
    factory: () => PromiseLike<T>,
    release: Dispose<T>,
    phase = 200,
  ): Promise<T> {
    this.#assertOpen()
    callable(factory)
    callable(release)
    const ready = Promise.withResolvers<void>()
    let held: { value: T } | undefined
    const dispose = () => {
      if (!held) return
      const result = release(held.value)
      this.#checkWait(entry, result)
      return result
    }
    const entry = this.#register(name, () => ready.promise.then(dispose), phase)

    const deliver = async () => {
      try {
        const raw = factory()
        this.#checkWait(entry, raw)
        held = { value: await raw }
      } finally {
        // A failed factory owns nothing. A drain that already claimed the
        // entry is waiting on ready, never on the caller's delivery promise.
        entry.waiting = undefined
        if (entry.action) {
          if (held) entry.action = dispose
          else this.#finish(entry)
        }
        ready.resolve()
      }
      // Never join the release here: an earlier task may await this rejection.
      if (this.#closing) throw new Error('Resource acquisition completed after its owner began closing.')
      return held.value
    }
    const result = deliver()
    // A direct chain of acquisitions waits on the original factory only.
    // Alias that dependency, never the (potentially much later) disposal.
    if (entry.waiting) {
      operations.set(result, entry.waiting)
      const forget = () => { operations.delete(result) }
      void result.then(forget, forget)
    } else {
      void result.catch(() => {})
    }
    return result
  }

  /** Start immediately. Include the whole lifetime of any borrowed resource. */
  task(name: string, action: Action, phase = 100): void {
    this.#start(this.#register(name, action, phase))
  }

  /** All callers share this promise, including reentrant callers. */
  close(): Promise<CleanupReport> {
    return this.#beginClose(false)
  }

  #beginClose(nested: boolean): Promise<CleanupReport> {
    if (this.#closing) return this.#closing
    const result = Promise.withResolvers<CleanupReport>()
    this.#closing = result.promise
    operations.set(result.promise, { scope: this })
    this.#order = [...this.#groups.keys()].sort((a, b) => b - a)
    // Publish CLOSING immediately, but avoid recursive calls down deep trees.
    const drain = nested ? Promise.resolve().then(() => this.#drain()) : this.#drain()
    void drain.then(result.resolve, result.reject)
    return result.promise
  }

  async #drain(): Promise<CleanupReport> {
    const report: CleanupFailure[] = []
    while (this.#order.length) {
      const phase = this.#order.pop()!
      this.#current = phase
      for (const entry of this.#groups.get(phase)!) {
        this.#start(entry)
        // A sequence of synchronous cleanups must finish before yielding.
        if (!entry.finished) await entry.completion.promise
        for (const item of entry.failures) report.push(item)
      }
      this.#groups.delete(phase)
    }
    operations.delete(this.#closing!)
    this.#closed = true
    this.#parent = undefined
    return Object.freeze(report)
  }
}
