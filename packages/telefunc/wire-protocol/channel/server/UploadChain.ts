export { UploadChain, parsePageLeftUploadIndex }
export type { UploadChainOwner, UploadReadOutcome }

import { getAdapterMaxFrameBytes } from '../../../node/server/serverConfig.js'
import { assert } from '../../../utils/assert.js'
import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import { MAX_RETIRING_UPLOADS, WIRE_MAX_RAW_FRAME_BYTES } from '../../constants.js'
import { OversizeFrameError, StreamTruncatedError, letGoAfter } from '../../wire/FrameReader.js'
import { channelOf } from '../../wire/frame.js'
import { HEADER } from '../../wire/header.js'
import { DeadlineTimer } from '../DeadlineTimer.js'
import { randomUuid } from '../../../utils/randomUuid.js'
import type { Fault, Wire } from './ChannelMux.js'

type UploadReadOutcome = 'ok' | 'drained' | 'no-wire' | 'truncated'

interface UploadChainOwner {
  onUploadMessage(wire: Wire, message: Uint8Array<ArrayBuffer>): Promise<unknown> | null
  captureRecvTail(wire: Wire): Promise<unknown> | null
  canReply(wire: Wire): boolean
  isWireClosed(wire: Wire): boolean
  onWireBytes(wire: Wire): void
  endFault(wire: Wire, fault: Fault): void
  acknowledgeUpload(wire: Wire, index: number): void
  onPreFinRetired(wire: Wire, chain: UploadChain): void
}

type UploadReader = {
  readonly stopReason: 'open' | 'eof' | 'error' | 'released'
  onBytes?: () => void
  readFrame(maxBytes: number, headBytes: number): Promise<Uint8Array<ArrayBuffer> | null>
  discardRest(by: 'server'): Promise<void>
  letGo(): void
}

type Upload = { index: number; reader: UploadReader }
type ParkedUpload = Upload & { wake: (outcome: 'active' | 'truncated' | 'no-wire') => void }

type Reading = {
  turn: number
  nextAdmissible: number
  active: Upload | null
  /** The uploads admitted ahead of their turn, by index. */
  parked: Map<number, ParkedUpload>
}
type Draining = Reading & { tag: 'draining'; maxIndex: number; done: Deferred<void> }
type ChainState =
  | { tag: 'pre-fin'; parked: ParkedUpload | null }
  | (Reading & { tag: 'active' })
  | Draining
  | { tag: 'retired-pre-fin' | 'closed' }

type UploadChainOptions = { wire: Wire; owner: UploadChainOwner; preFinTimeoutMs: number; home?: string }

class UploadChain {
  readonly id = randomUuid()
  readonly home: string | undefined
  private readonly wire: Wire
  private readonly owner: UploadChainOwner
  private readonly preFinTimeoutMs: number
  private readonly preFinTimer = new DeadlineTimer({ unref: true })
  private readonly trailingWork = new Set<Promise<unknown>>()
  private state: ChainState = { tag: 'pre-fin', parked: null }

  constructor({ wire, owner, preFinTimeoutMs, home }: UploadChainOptions) {
    this.wire = wire
    this.owner = owner
    this.preFinTimeoutMs = preFinTimeoutMs
    this.home = home
  }

  get socketEnded(): boolean {
    return this.state.tag === 'active' || this.state.tag === 'draining'
  }

  get uploadZeroAdmitted(): boolean {
    return this.state.tag === 'pre-fin' && this.state.parked !== null
  }

  get isPreFinRetired(): boolean {
    return this.state.tag === 'retired-pre-fin'
  }

  get nextAdmissible(): number {
    const state = this.state
    if (state.tag === 'active' || state.tag === 'draining') return state.nextAdmissible
    return this.uploadZeroAdmitted ? 1 : 0
  }

  needsDrain(maxIndex: number): boolean {
    const state = this.state
    return (
      state.tag === 'active' &&
      (state.turn <= maxIndex || state.active !== null || state.parked.size > 0 || this.trailingWork.size > 0)
    )
  }

  onSocketFin(): void {
    const state = this.state
    assert(state.tag === 'pre-fin' && state.parked !== null)
    this.preFinTimer.disarm()
    this.state = { tag: 'active', turn: 0, nextAdmissible: 1, active: null, parked: new Map([[0, state.parked]]) }
    this.wakeTurn(this.state)
  }

  async read(index: number, reader: UploadReader, clientGone?: AbortSignal): Promise<UploadReadOutcome> {
    const upload = { index, reader }
    const state = this.state
    try {
      if (state.tag === 'pre-fin' && index === 0 && state.parked === null)
        return await this.park(state, upload, clientGone)
      if (state.tag !== 'active' && state.tag !== 'draining') return 'no-wire'
      // Up to MAX_RETIRING_UPLOADS retiring predecessors plus one final tail upload on close.
      if (index !== state.nextAdmissible || index > state.turn + MAX_RETIRING_UPLOADS + 1) return 'no-wire'
      if (state.tag === 'draining' && index > state.maxIndex) return 'no-wire'
      state.nextAdmissible++
      if (index !== state.turn) return await this.park(state, upload, clientGone)
      this.activate(state, upload)
      try {
        if (state.tag === 'active') this.owner.acknowledgeUpload(this.wire, index)
      } catch (err) {
        state.active = null
        this.uploadLost()
        throw err
      }
      return await this.pump(upload)
    } finally {
      reader.letGo()
    }
  }

  async drainForPageLeft(maxIndex: number, deadlineAt: number): Promise<void> {
    const state = this.state
    if (state.tag !== 'active') return
    const draining: Draining = { ...state, tag: 'draining', maxIndex, done: createDeferred() }
    this.state = draining
    for (const [index, parked] of draining.parked) {
      if (index <= maxIndex) continue
      draining.parked.delete(index)
      parked.wake('no-wire')
    }
    if (draining.turn > maxIndex) draining.done.resolve()
    const timedOut = createDeferred()
    const timer = new DeadlineTimer({ unref: true })
    timer.arm(deadlineAt, () => timedOut.resolve())
    try {
      await Promise.race([this.waitForDrain(draining), timedOut.promise])
    } finally {
      timer.disarm()
      draining.done.resolve()
    }
  }

  close(readOffMs: number): void {
    const state = this.state
    this.state = { tag: 'closed' }
    this.preFinTimer.disarm()
    if (state.tag === 'pre-fin') state.parked?.wake('no-wire')
    if (state.tag === 'active' || state.tag === 'draining') {
      for (const parked of state.parked.values()) parked.wake('no-wire')
      if (state.active !== null) letGoAfter([state.active.reader], readOffMs)
      if (state.tag === 'draining') state.done.resolve()
    }
  }

  private async park(
    state: Extract<ChainState, { tag: 'pre-fin' | 'active' | 'draining' }>,
    upload: Upload,
    clientGone: AbortSignal | undefined,
  ): Promise<UploadReadOutcome> {
    const ready = createDeferred<'active' | 'truncated' | 'no-wire'>()
    const parked: ParkedUpload = {
      ...upload,
      wake: (outcome) => {
        clientGone?.removeEventListener('abort', cancel)
        if (outcome !== 'active') upload.reader.letGo()
        ready.resolve(outcome)
      },
    }
    const cancel = () => this.cancelParked(parked)
    if (state.tag === 'pre-fin') {
      assert(state.parked === null)
      state.parked = parked
    } else state.parked.set(upload.index, parked)
    if (clientGone?.aborted) cancel()
    else {
      clientGone?.addEventListener('abort', cancel, { once: true })
      if (state.tag === 'pre-fin') this.preFinTimer.arm(performance.now() + this.preFinTimeoutMs, cancel)
      try {
        if (state.tag !== 'draining') this.owner.acknowledgeUpload(this.wire, upload.index)
      } catch (error) {
        cancel()
        throw error
      }
    }
    const outcome = await ready.promise
    return outcome === 'active' ? await this.pump(parked) : outcome
  }

  private cancelParked(parked: ParkedUpload): void {
    const state = this.state
    if (state.tag === 'pre-fin' && state.parked === parked) {
      this.preFinTimer.disarm()
      this.state = { tag: 'retired-pre-fin' }
      this.owner.onPreFinRetired(this.wire, this)
      parked.wake('no-wire')
      return
    }
    if (state.tag !== 'active' && state.tag !== 'draining') return
    if (state.parked.get(parked.index) !== parked) return
    state.parked.delete(parked.index)
    // The uploads after it wait on its bytes: the chain ends, and its close wakes them.
    parked.wake('truncated')
    this.uploadLost()
  }

  private activate(state: Reading, upload: Upload): void {
    state.active = upload
    upload.reader.onBytes = () => this.owner.onWireBytes(this.wire)
  }

  private wakeTurn(state: Reading): void {
    const parked = state.parked.get(state.turn)
    if (parked === undefined) return
    state.parked.delete(state.turn)
    this.activate(state, parked)
    parked.wake('active')
  }

  private async pump({ index, reader }: Upload): Promise<UploadReadOutcome> {
    const immediate = new Set<Promise<unknown>>()
    try {
      const maxBytes = getAdapterMaxFrameBytes() ?? WIRE_MAX_RAW_FRAME_BYTES
      while (this.socketEnded) {
        const message = await reader.readFrame(maxBytes, HEADER)
        if (message === null) {
          if (reader.stopReason === 'eof') return await this.completed(index, immediate)
          if (reader.stopReason === 'error') {
            this.uploadLost()
            return 'truncated'
          }
          return 'no-wire'
        }
        if (!this.socketEnded) return 'no-wire'
        const work = this.owner.onUploadMessage(this.wire, message)
        if (work !== null) void this.trackImmediate(work, immediate)
      }
      return 'no-wire'
    } catch (error) {
      if (error instanceof OversizeFrameError) {
        this.owner.endFault(this.wire, {
          scope: 'channel',
          ix: channelOf(error.head),
          cause: 'frameOverLimit',
          wire: 'loss',
        })
        await reader.discardRest('server')
        return 'no-wire'
      }
      if (!(error instanceof StreamTruncatedError)) throw error
      this.uploadLost()
      return 'truncated'
    } finally {
      if (immediate.size > 0) await Promise.allSettled(immediate)
    }
  }

  private async trackImmediate(work: Promise<unknown>, immediate: Set<Promise<unknown>>): Promise<void> {
    immediate.add(work)
    try {
      await work
    } catch {
      // The mux handles the fault.
    } finally {
      immediate.delete(work)
    }
  }

  private uploadLost(): void {
    const state = this.state
    if (state.tag === 'active') this.owner.endFault(this.wire, { scope: 'loss', fromUpload: true })
    else if (state.tag === 'draining') state.done.resolve()
  }

  private async completed(index: number, immediate: Set<Promise<unknown>>): Promise<UploadReadOutcome> {
    const state = this.state
    if (state.tag !== 'active' && state.tag !== 'draining') return 'no-wire'
    assert(index === state.turn)
    const tail = this.owner.captureRecvTail(this.wire)
    const work = Promise.allSettled([tail, ...immediate])
    this.trailingWork.add(work)
    state.active = null
    state.turn++
    this.wakeTurn(state)
    if (state.tag === 'draining' && state.turn > state.maxIndex) state.done.resolve()
    try {
      await work
      const current = this.state as ChainState
      if (current.tag === 'active' && this.owner.canReply(this.wire)) return 'ok'
      if (current.tag === 'draining' && !this.owner.isWireClosed(this.wire)) return 'drained'
      return 'no-wire'
    } finally {
      this.trailingWork.delete(work)
    }
  }

  private async waitForDrain(state: Draining): Promise<void> {
    await state.done.promise
    await Promise.allSettled([this.owner.captureRecvTail(this.wire), ...this.trailingWork])
  }
}

function parsePageLeftUploadIndex(reason: string | undefined): number | undefined {
  const index = Number(reason?.match(/^uplink=(0|[1-9]\d{0,9})$/)?.[1])
  return index <= 0xffffffff ? index : undefined
}
