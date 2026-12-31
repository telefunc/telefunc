export { RoomStore }

import { assertDriverOrdering, NotRunError, Outage } from 'telefunc/__internal'
import type {
  CellsExchange,
  CellsExchangeResult,
  CheckIn,
  CheckedIn,
  CommitOptions,
  CommitResult,
  CommitTarget,
  HeadExchangeResult,
  HeadExpectation,
  HeadNext,
  CommitKept,
  LaneId,
  CellsBeside,
  CellsRead,
  StoreStep,
  JoinOperationOptions,
  OperationArgs,
  OperationName,
  OperationOf,
  OperationResult,
  OperationValue,
  RoomDriver,
} from './contract.js'
import { assert } from '../utils/assert.js'

type RoomReads = Pick<
  RoomDriver,
  | 'readHead'
  | 'readCells'
  | 'readExpiringCells'
  | 'listRetained'
  | 'directoryGet'
  | 'directoryList'
  | 'directoryDue'
  | 'readLaneOrder'
  | 'readRetained'
> & {
  readCellPages(
    roomId: string,
    inc: string,
    prefix: string,
    beside?: CellsBeside,
    read?: StoreStep,
  ): AsyncIterable<CellsRead>
}

function roomReads(driver: RoomDriver | RoomReads, read: StoreStep = (step) => step()): RoomReads {
  return {
    readHead: (roomId) => read(() => driver.readHead(roomId)),
    readCells: (roomId, inc, sel) => read(() => driver.readCells(roomId, inc, sel)),
    readExpiringCells: (roomId, inc, keys) => read(() => driver.readExpiringCells(roomId, inc, keys)),
    readCellPages: (roomId, inc, prefix, beside, page = read) =>
      driver.readCellPages(roomId, inc, prefix, beside, page),
    listRetained: (roomId, inc, of) => read(() => driver.listRetained(roomId, inc, of)),
    directoryGet: (roomId) => read(() => driver.directoryGet(roomId)),
    directoryList: (prefix, cursor) => read(() => driver.directoryList(prefix, cursor)),
    directoryDue: () => driver.directoryDue(),
    readLaneOrder: async (roomId, inc, lane) => {
      const order = await read(() => driver.readLaneOrder(roomId, inc, lane))
      if (order !== null)
        assert(Number.isSafeInteger(order.seq) && order.seq > 0, 'A backend driver returned an invalid ordering')
      return order
    },
    readRetained: async (roomId, inc, lane) => {
      const retained = await read(() => driver.readRetained(roomId, inc, lane))
      if (retained !== null) assertDriverOrdering(retained)
      return retained
    },
  }
}

class RoomStore {
  private reading?: RoomReads
  private until?: number

  constructor(
    private readonly driver: RoomDriver,
    private readonly base?: RoomReads,
  ) {}

  get reads(): RoomReads {
    if (this.base === undefined) return (this.reading ??= roomReads(this.driver))
    return (this.reading ??= roomReads(this.base, (step) => this.attempt(step, 'read')))
  }

  compareExchangeHead(roomId: string, expected: HeadExpectation, next: HeadNext): Promise<HeadExchangeResult> {
    assertHeadNextWellFormed(next)
    const exchange = () => this.driver.compareExchangeHead(roomId, expected, next)
    if (expected.form === 'finalize') return exchange()
    return this.write(exchange)
  }

  compareExchangeCells(roomId: string, inc: string, exchange: CellsExchange): Promise<CellsExchangeResult> {
    assertCellsExchangeWellFormed(exchange)
    return this.write(() => this.driver.compareExchangeCells(roomId, inc, exchange))
  }

  checkIn(roomId: string, inc: string, request: CheckIn): Promise<CheckedIn> {
    return this.write(() => this.driver.checkIn(roomId, inc, request))
  }

  // The transport can repeat a message with the same id. A second commit here would give it a new one.
  async commitLane(target: CommitTarget, payload: Uint8Array, opts?: CommitOptions): Promise<CommitResult> {
    const result = await this.driver.commitLane(target, payload, opts)
    if (result.kind === 'accepted') assertDriverOrdering(result)
    return result
  }

  assertCommittable(lane: LaneId, payload: Uint8Array, kept: CommitKept): void {
    this.driver.assertCommittable(lane, payload, kept)
  }

  runOperation<N extends OperationName>(
    roomId: string,
    inc: string,
    operation: OperationOf<N>,
    args: OperationArgs[N],
  ): Promise<OperationResult<OperationValue[N]>> {
    return this.write(async () => checkedOperation(await this.driver.runOperation(roomId, inc, operation, args)))
  }

  runJoin(
    roomId: string,
    inc: string,
    join: OperationOf<'join'>,
    args: OperationArgs['join'],
    options: JoinOperationOptions,
  ): Promise<OperationResult<OperationValue['join']>> {
    return this.write(async () => checkedOperation(await this.driver.runJoin(roomId, inc, join, args, options)))
  }

  dropIncarnation(roomId: string, inc: string): Promise<void> {
    return this.driver.dropIncarnation(roomId, inc, (step) => this.write(step))
  }

  directoryPut(roomId: string, incTag: string, checkAt: number, minDelayMs: number): Promise<void> {
    return this.write(() => this.driver.directoryPut(roomId, incTag, checkAt, minDelayMs))
  }

  directoryDelete(roomId: string, version: string): Promise<void> {
    return this.write(() => this.driver.directoryDelete(roomId, version))
  }

  private write<T>(step: () => Promise<T>): Promise<T> {
    if (this.base === undefined) return step()
    return this.attempt(step, 'write')
  }

  private async attempt<T>(step: () => Promise<T>, kind: 'read' | 'write'): Promise<T> {
    let outage: Outage | undefined
    for (;;) {
      try {
        return await step()
      } catch (cause) {
        const error = this.driver.failure?.(cause, kind) ?? cause
        if (error instanceof NotRunError === false || this.driver.stopped) throw error
        if (error.code === 'denied' || error.code === 'failed') throw error
        outage ??= new Outage()
        this.until ??= outage.expiresAt(performance.now())
        const left = this.until - performance.now()
        if (left <= 0) throw error
        const delay = Math.min(outage.nextDelay(), left)
        await new Promise((resolve) => setTimeout(resolve, delay))
        if (performance.now() >= this.until || this.driver.stopped) throw error
      }
    }
  }
}

/** Every cells exchange is checked here: a counted cell is counted once and
 *  isn't also written, which a driver's check of each count before the
 *  exchange's first write rests on. */
function assertCellsExchangeWellFormed({ mutations, counts = [] }: CellsExchange): void {
  for (const [i, { key }] of counts.entries()) {
    if (counts.findIndex((other) => other.key === key) < i) {
      assert(false, `cells exchange: ${key} is counted twice`)
    }
    if (mutations.some((mutation) => mutation.key === key)) {
      assert(false, `cells exchange: ${key} is both counted and written`)
    }
  }
}

/** Every head write is checked here; drivers only compare-exchange. */
function assertHeadNextWellFormed(next: HeadNext): void {
  const { head, ttlMs } = next
  // Every driver stores the revision as it is given, so it can't repeat under the room's id.
  assert(
    typeof head.rev === 'string' && head.rev !== '',
    'head exchange: the next head must name the revision its caller minted',
  )
  if (head.state === 'closing') {
    assert(head.closeLease !== undefined, 'head exchange: a head entering closing must carry a close lease')
    const { durationMs } = head.closeLease
    assert(
      Number.isFinite(durationMs) && durationMs > 0,
      `head exchange: close lease durationMs ${durationMs} must be finite and positive`,
    )
  } else {
    assert(head.closeLease === undefined, `head exchange: a '${head.state}' head must not carry a close lease`)
  }
  assert(
    ttlMs === undefined || head.state !== 'closing',
    'head exchange: a closing head lapses with its close lease, not a ttl',
  )
  assert(
    head.state !== 'closed' || head.currentInc === null,
    'head exchange: a closed tombstone must clear currentInc to null',
  )
  assert(
    head.state === 'closed' || head.currentInc !== null,
    `head exchange: a '${head.state}' head must name an incarnation`,
  )
}

/** `result`, its commit's order checked. */
function checkedOperation<Value>(result: OperationResult<Value>): OperationResult<Value> {
  if (result.kind === 'done' && result.commit !== undefined) assertDriverOrdering(result.commit)
  return result
}
