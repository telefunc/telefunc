export { PlannedOperations }

import { createDeferred } from 'telefunc/__internal'
import type {
  CellCounter,
  CommitAccepted,
  JoinOperationOptions,
  OperationResult,
  RoomDriver,
  RoomOperation,
  StaleIncarnation,
} from './contract.js'
import { beforeOperation, recordOperation, type OperationWrites } from './operation.js'

type PlannedOperation<Value> = {
  value: Value
  writes: OperationWrites
  reads: ReadonlyMap<string, string>
}

type Apply = (
  roomId: string,
  inc: string,
  writes: OperationWrites,
  reads: ReadonlyMap<string, string>,
) => Promise<
  | { kind: 'conflict' }
  | StaleIncarnation
  | { kind: 'done'; counters: Map<string, CellCounter>; commit?: CommitAccepted }
>

/** For a store that checks and applies a plan made in this process. */
class PlannedOperations {
  private readonly retries = new Map<string, Promise<void>>()

  constructor(
    private readonly driver: RoomDriver,
    private readonly apply: Apply,
  ) {}

  /** Tries `operation` until it applies over the cells it read, or its incarnation is gone.
   *  One that lost to another write twice goes on once those of its room that did before it
   *  here are done, so that they don't make each other lose again. Many lose once only, as a
   *  server's first joins do to the one that writes its lease. */
  async run<Args, Value>(
    roomId: string,
    inc: string,
    operation: RoomOperation<string, Args, Value>,
    args: Args,
    options?: Partial<JoinOperationOptions>,
  ): Promise<OperationResult<Value>> {
    await beforeOperation(options)
    for (let tries = 0; tries < 2; tries++) {
      const result = await this.tryOperation(roomId, inc, operation, args)
      if (result !== null) return result
    }
    const previous = this.retries.get(inc)
    const turn = createDeferred()
    this.retries.set(inc, turn.promise)
    try {
      await previous
      for (;;) {
        const result = await this.tryOperation(roomId, inc, operation, args)
        if (result !== null) return result
      }
    } finally {
      if (this.retries.get(inc) === turn.promise) this.retries.delete(inc)
      turn.resolve()
    }
  }

  /** Null where another write changed a cell `operation` read before it applied. */
  private async tryOperation<Args, Value>(
    roomId: string,
    inc: string,
    operation: RoomOperation<string, Args, Value>,
    args: Args,
  ): Promise<OperationResult<Value> | null> {
    const planned = await this.planOperation(roomId, inc, operation, args)
    if (planned === null) return { kind: 'stale-incarnation' }
    const outcome = await this.apply(roomId, inc, planned.writes, planned.reads)
    if (outcome.kind === 'conflict') return null
    if (outcome.kind === 'stale-incarnation') return outcome
    const done: OperationResult<Value> = {
      kind: 'done',
      value: planned.value,
      counters: outcome.counters,
    }
    if (outcome.commit !== undefined) done.commit = outcome.commit
    return done
  }

  /** Runs the plan until a run asks for no cell it hadn't read. In each run a cell not
   *  read yet reads as absent; the cells a run missed are read together before the next.
   *  Null once the incarnation is not readable. */
  private async planOperation<Args, Value>(
    roomId: string,
    inc: string,
    operation: RoomOperation<string, Args, Value>,
    args: Args,
  ): Promise<PlannedOperation<Value> | null> {
    const cells = new Map<string, Uint8Array | undefined>()
    const lapsed = new Set<string>()
    const reads = new Map<string, string>()
    let now: number | null = null
    for (;;) {
      const missing = new Set<string>()
      const recorded = recordOperation(operation, args, {
        now: now ?? 0,
        cell: (key) => {
          if (!reads.has(key)) missing.add(key)
          return cells.get(key)
        },
        lapsed: (key) => {
          if (!reads.has(key)) missing.add(key)
          return lapsed.has(key)
        },
      })
      if (now !== null && missing.size === 0) {
        return { ...recorded, reads }
      }
      const read = await this.driver.readCells(roomId, inc, { keys: [...missing] })
      if (read.kind === 'stale-incarnation') return null
      now = read.now
      for (const key of missing) {
        cells.set(key, read.cells.get(key))
        if (read.lapsed.has(key)) lapsed.add(key)
        reads.set(key, read.versions.get(key) ?? '')
      }
    }
  }
}
