export { RoomStore }

import {
  BackendError,
  ChannelOverflowError,
  NotRunError,
  WaitingBytes,
  assertDriverOrdering,
  RETRY_DELAY_MIN_MS,
  RETRY_DELAY_MAX_MS,
  raceTimeout,
} from 'telefunc/__internal'
import type {
  CellsExchange,
  CommitOptions,
  CommitTarget,
  HeadExpectation,
  HeadNext,
  CommitKept,
  LaneId,
  CellsBeside,
  CellSelector,
  RetainedOf,
  OperationArgs,
  OperationName,
  OperationOf,
  OperationResult,
  RoomDriver,
} from './contract.js'
import type { RoomPlane } from './RoomPlane.js'
import { ROOM_HORIZON_MS } from '../server/common/constants.js'
import { assert } from '../utils/assert.js'

class RoomReads {
  constructor(
    private readonly driver: RoomDriver,
    private readonly run: RoomStore['run'],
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

  private waiting?: WaitingMessage

  constructor(
    private readonly driver: RoomDriver,
    private readonly plane: RoomPlane,
    private readonly until?: number,
  ) {
    this.reads = new RoomReads(driver, this.run.bind(this))
  }

  // Give a subscription at least one second to start after the final lookup.
  async ready(promise: Promise<void>): Promise<void> {
    let ms = ROOM_HORIZON_MS
    if (this.until !== undefined) ms = Math.max(1000, Math.ceil(this.until - performance.now()))
    try {
      await raceTimeout(promise, ms, () => {
        throw new BackendError({ code: 'unreachable', message: "The room's subscription couldn't reach the store." })
      })
    } catch (error) {
      if (error instanceof NotRunError) throw new BackendError(error)
      throw error
    }
  }

  async run<T>(kind: 'read' | 'write' | 'once', step: () => Promise<T>): Promise<T> {
    const { driver, until } = this
    let first: NotRunError | undefined
    let delay = RETRY_DELAY_MIN_MS
    for (;;) {
      try {
        return await step()
      } catch (cause) {
        if (kind === 'once') throw driver.failure?.(cause, 'write') ?? cause
        const error = driver.failure?.(cause, kind) ?? cause
        if (until === undefined || !(error instanceof NotRunError)) throw error
        if (error.code === 'denied' || error.code === 'failed') throw error
        first ??= error
        const left = until - performance.now()
        if (left <= 0 || driver.stopped) throw first
        const { waiting } = this
        waiting?.hold()
        const ms = Math.min(left, delay + Math.random() * delay)
        await new Promise((resolve) => setTimeout(resolve, Math.ceil(ms)))
        waiting?.release()
        delay = Math.min(delay * 2, RETRY_DELAY_MAX_MS / 2)
      }
    }
  }

  // Prepare together, then start sends in order. Only a step waiting for the store counts its bytes.
  async send<Done, Sent>(
    room: string,
    message: { bytes: () => number; step: () => Promise<Done>; send: (done: Done) => Promise<Sent> },
  ): Promise<Sent> {
    if (this.driver.waitingBytes === undefined) return message.send(await message.step())
    const { turns } = this.plane
    this.waiting = new WaitingMessage(this.driver.waitingBytes, message.bytes)
    const step = message.step()
    const turn: Promise<void> = Promise.allSettled([step, turns.get(room)]).then(() => {
      if (turns.get(room) === turn) turns.delete(room)
    })
    turns.set(room, turn)
    const done = await step
    await turn
    this.waiting = undefined
    return message.send(done)
  }

  compareExchangeHead(roomId: string, expected: HeadExpectation, next: HeadNext) {
    assertHeadNextWellFormed(next)
    const exchange = () => this.driver.compareExchangeHead(roomId, expected, next)
    if (expected.form === 'finalize') return this.run('once', exchange)
    return this.run('write', exchange)
  }

  compareExchangeCells(roomId: string, inc: string, exchange: CellsExchange) {
    assertCellsExchangeWellFormed(exchange)
    return this.run('write', () => this.driver.compareExchangeCells(roomId, inc, exchange))
  }

  checkIn(...args: Parameters<RoomDriver['checkIn']>) {
    return this.run('write', () => this.driver.checkIn(...args))
  }

  // The transport can repeat a message with the same id. A second commit here would give it a new one.
  async commitLane(target: CommitTarget, payload: Uint8Array, opts?: CommitOptions) {
    const result = await this.run('once', () => this.driver.commitLane(target, payload, opts, this.until))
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
  ) {
    const result = await this.run('write', () => this.driver.runOperation(roomId, inc, operation, args))
    return checkedOperation(result)
  }

  async runJoin(...args: Parameters<RoomDriver['runJoin']>) {
    const result = await this.run('write', () => this.driver.runJoin(...args))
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

// A private message can wait on the lease scan and the member read at once.
class WaitingMessage {
  private sleepers = 0
  private bytes = 0

  constructor(
    private readonly account: WaitingBytes,
    private readonly measure: () => number,
  ) {}

  hold(): void {
    this.bytes ||= this.measure() + WaitingBytes.overhead
    if (this.sleepers === 0 && !this.account.tryHold(this.bytes))
      throw new ChannelOverflowError('Waiting messages exceed config.broadcast.maxMemory. Await earlier sends.')
    this.sleepers++
  }

  release(): void {
    this.sleepers--
    if (this.sleepers === 0) this.account.release(this.bytes)
  }
}

// A driver checks counts before writing, so each counted cell must have just one change.
function assertCellsExchangeWellFormed({ mutations, counts = [] }: CellsExchange): void {
  for (const [i, { key }] of counts.entries()) {
    const first = counts.findIndex((other) => other.key === key)
    assert(first === i, `cells exchange: ${key} is counted twice`)
    const written = mutations.some((mutation) => mutation.key === key)
    assert(!written, `cells exchange: ${key} is both counted and written`)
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
