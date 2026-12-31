export { RoomStore }

import {
  BackendError,
  ChannelOverflowError,
  NotRunError,
  assertDriverOrdering,
  getBroadcastConfig,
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
import { Recovery } from './Recovery.js'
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

  private readonly madeAt = performance.now()
  private until?: number
  private bytes = 0

  constructor(
    private readonly driver: RoomDriver,
    private readonly plane: RoomPlane,
  ) {
    this.reads = new RoomReads(driver, this.run.bind(this))
  }

  // The participant's preceding messages can spend the wait in the transport itself.
  async after(writes?: ReadonlySet<Promise<unknown>>): Promise<void> {
    if (!writes) return
    const results = await Promise.allSettled(writes)
    for (const result of results) {
      if (result.status !== 'rejected' || !(result.reason instanceof BackendError)) continue
      if (result.reason.code === 'unreachable') this.until = this.madeAt + getBroadcastConfig().reconnectTimeout
    }
  }

  get lastTry(): boolean {
    return this.until !== undefined && this.until <= performance.now()
  }

  // A subscription has its own recovery. Never retry a rejected readiness promise.
  async ready(promise: Promise<void>): Promise<void> {
    const { reconnectTimeout } = getBroadcastConfig()
    let ms = ROOM_HORIZON_MS
    if (reconnectTimeout && this !== this.plane.direct) {
      this.until ??= this.plane.outage?.expiresAt(this.madeAt) ?? performance.now() + reconnectTimeout
      ms = Math.max(0, Math.ceil(this.until - performance.now()))
    }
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
    const { driver, plane } = this
    const outage = plane.outage
    // An earlier write in the same queue may already have made the last try.
    if (outage && this !== plane.direct && getBroadcastConfig().reconnectTimeout) {
      this.until ??= outage.expiresAt(this.madeAt)
      if (this.until <= performance.now()) throw outage.error
    }
    let probe: Recovery | undefined
    let local: Recovery | undefined
    for (;;) {
      try {
        const answer = await step()
        if (plane.outage) plane.answered()
        return answer
      } catch (cause) {
        if (kind === 'once') throw driver.failure?.(cause, 'write') ?? cause
        const error = driver.failure?.(cause, kind) ?? cause
        if (driver.stopped || (error instanceof NotRunError && error.code !== 'unreachable')) plane.answered()
        probe?.settle(false)
        if (this === plane.direct || !(error instanceof NotRunError) || driver.stopped) throw error
        if (error.code === 'denied' || error.code === 'failed') throw error
        // A refusal of one command or a failed link to one Durable Object says nothing about another.
        if (error.code === 'unreachable' && !driver.independent) probe = plane.outage ??= new Recovery(error)
        else probe = local ??= new Recovery(error)
        this.until ??= probe.expiresAt(this.madeAt)
        if (this.until <= performance.now()) throw error
        const bytes = this.bytes
        if (bytes && plane.waiting && plane.waiting + bytes > getBroadcastConfig().maxMemory) {
          throw new ChannelOverflowError('Waiting messages exceed config.broadcast.maxMemory. Await earlier sends.')
        }
        plane.waiting += bytes
        const retry = await probe.wait(this.until)
        plane.waiting -= bytes
        if (!retry) throw error
      }
    }
  }

  // Prepare together, then start sends in order. Only a step waiting for the store counts its bytes.
  async send<Done, Sent>(
    room: string,
    message: { bytes: number; step: () => Promise<Done>; send: (done: Done) => Promise<Sent> },
  ): Promise<Sent> {
    const { turns } = this.plane
    this.bytes = message.bytes + 8192
    const step = message.step()
    const turn: Promise<void> = Promise.allSettled([step, turns.get(room)]).then(() => {
      if (turns.get(room) === turn) turns.delete(room)
    })
    turns.set(room, turn)
    const done = await step
    await turn
    this.bytes = 0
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
