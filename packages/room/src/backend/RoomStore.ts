export { RoomStore }

import { assertDriverOrdering } from 'telefunc/__internal'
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
  CellSelector,
  RetainedOf,
  JoinOperationOptions,
  OperationArgs,
  OperationName,
  OperationOf,
  OperationResult,
  OperationValue,
  RoomDriver,
} from './contract.js'
import type { RunStep } from './whileAway.js'
import { assert } from '../utils/assert.js'

class RoomReads {
  constructor(
    private readonly driver: RoomDriver,
    private readonly run: RunStep,
  ) {}

  readHead(roomId: string) {
    return this.run('read', () => this.driver.readHead(roomId))
  }

  readCells(roomId: string, inc: string, sel: CellSelector) {
    return this.run('read', () => this.driver.readCells(roomId, inc, sel))
  }

  readExpiringCells(roomId: string, inc: string, keys: readonly string[]) {
    return this.run('read', () => this.driver.readExpiringCells(roomId, inc, keys))
  }

  readCellPages(roomId: string, inc: string, prefix: string, beside?: CellsBeside) {
    return this.driver.readCellPages({ roomId, inc, prefix, beside }, (page) => this.run('read', page))
  }

  listRetained(roomId: string, inc: string, of?: RetainedOf) {
    return this.run('read', () => this.driver.listRetained(roomId, inc, of))
  }

  directoryGet(roomId: string) {
    return this.run('read', () => this.driver.directoryGet(roomId))
  }

  directoryList(prefix: string, cursor?: string) {
    return this.run('read', () => this.driver.directoryList(prefix, cursor))
  }

  directoryDue() {
    return this.driver.directoryDue()
  }

  async readLaneOrder(roomId: string, inc: string, lane: LaneId) {
    const order = await this.run('read', () => this.driver.readLaneOrder(roomId, inc, lane))
    if (order !== null)
      assert(Number.isSafeInteger(order.seq) && order.seq > 0, 'A backend driver returned an invalid ordering')
    return order
  }

  async readRetained(roomId: string, inc: string, lane: LaneId) {
    const retained = await this.run('read', () => this.driver.readRetained(roomId, inc, lane))
    if (retained !== null) assertDriverOrdering(retained)
    return retained
  }
}

class RoomStore {
  readonly reads: RoomReads

  constructor(
    private readonly driver: RoomDriver,
    readonly run: RunStep,
  ) {
    this.reads = new RoomReads(driver, run)
  }

  compareExchangeHead(roomId: string, expected: HeadExpectation, next: HeadNext): Promise<HeadExchangeResult> {
    assertHeadNextWellFormed(next)
    const exchange = () => this.driver.compareExchangeHead(roomId, expected, next)
    if (expected.form === 'finalize') return this.run('once', exchange)
    return this.run('write', exchange)
  }

  compareExchangeCells(roomId: string, inc: string, exchange: CellsExchange): Promise<CellsExchangeResult> {
    assertCellsExchangeWellFormed(exchange)
    return this.run('write', () => this.driver.compareExchangeCells(roomId, inc, exchange))
  }

  checkIn(roomId: string, inc: string, request: CheckIn): Promise<CheckedIn> {
    return this.run('write', () => this.driver.checkIn(roomId, inc, request))
  }

  // The transport can repeat a message with the same id. A second commit here would give it a new one.
  async commitLane(target: CommitTarget, payload: Uint8Array, opts?: CommitOptions): Promise<CommitResult> {
    const result = await this.run('once', () => this.driver.commitLane(target, payload, opts))
    if (result.kind === 'accepted') assertDriverOrdering(result)
    return result
  }

  assertCommittable(lane: LaneId, payload: Uint8Array, kept: CommitKept): void {
    this.driver.assertCommittable(lane, payload, kept)
  }

  async runOperation<N extends OperationName>(
    roomId: string,
    inc: string,
    operation: OperationOf<N>,
    args: OperationArgs[N],
  ): Promise<OperationResult<OperationValue[N]>> {
    const result = await this.run('write', () => this.driver.runOperation(roomId, inc, operation, args))
    return checkedOperation(result)
  }

  async runJoin(
    roomId: string,
    inc: string,
    join: OperationOf<'join'>,
    args: OperationArgs['join'],
    options: JoinOperationOptions,
  ): Promise<OperationResult<OperationValue['join']>> {
    const result = await this.run('write', () => this.driver.runJoin(roomId, inc, join, args, options))
    return checkedOperation(result)
  }

  dropIncarnation(roomId: string, inc: string): Promise<void> {
    return this.driver.dropIncarnation(roomId, inc, (step) => this.run('write', step))
  }

  directoryPut(roomId: string, incTag: string, checkAt: number, minDelayMs: number): Promise<void> {
    return this.run('write', () => this.driver.directoryPut(roomId, incTag, checkAt, minDelayMs))
  }

  directoryDelete(roomId: string, version: string): Promise<void> {
    return this.run('write', () => this.driver.directoryDelete(roomId, version))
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
