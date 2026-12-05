export { UploadChain, getUploadChain, registerUploadChain, removeUploadChain }

import { getAdapterMaxFrameBytes } from '../../../node/server/serverConfig.js'
import { assert } from '../../../utils/assert.js'
import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { MAX_RETIRING_UPLOADS, WIRE_MAX_RAW_FRAME_BYTES } from '../../constants.js'
import { OversizeFrameError, StreamTruncatedError, letGoAfter, type FrameReader } from '../../wire/FrameReader.js'
import { channelOf } from '../../wire/frame.js'
import { HEADER, SEQ_OFFSET, readTag, readU16, readU32 } from '../../wire/header.js'
import { TAG } from '../../wire/tags.js'
import { DeadlineTimer } from '../DeadlineTimer.js'
import { randomUuid } from '../../../utils/randomUuid.js'
import type { ChannelMux, Fault } from './ChannelMux.js'

/** A page-left close reason naming the page's final upload index: `uplink=<index>`. */
const PAGE_LEFT_UPLOAD_REASON = /^uplink=(0|[1-9]\d{0,9})$/

type UploadReadOutcome = 'ok' | 'no-wire' | 'truncated'

interface UploadChainOwner {
  onUploadMessage(message: Uint8Array<ArrayBuffer>): Promise<unknown> | null
  captureRecvTail(): Promise<unknown> | null
  canReply(): boolean
  onWireBytes(): void
  endFault(fault: Fault): void
  acknowledgeUpload(index: number): void
  onPreFinRetired(chain: UploadChain): void
}

type Upload = { index: number; reader: FrameReader }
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

type UploadChainOptions = { owner: UploadChainOwner; preFinTimeoutMs: number; home?: string }

/** Reads a WebSocket's streaming POST uploads in order once the socket hands off its uplink. */
class UploadChain {
  readonly id = randomUuid()
  readonly home: string | undefined
  private readonly owner: UploadChainOwner
  private readonly preFinTimeoutMs: number
  private readonly preFinTimer = new DeadlineTimer({ unref: true })
  private readonly trailingWork = new Set<Promise<unknown>>()
  private state: ChainState = { tag: 'pre-fin', parked: null }

  constructor({ owner, preFinTimeoutMs, home }: UploadChainOptions) {
    this.owner = owner
    this.preFinTimeoutMs = preFinTimeoutMs
    this.home = home
  }

  private get socketEnded(): boolean {
    return this.state.tag === 'active' || this.state.tag === 'draining'
  }

  /** The WebSocket carries messages until its FIN. After that, only the uploads may carry messages. */
  onSocketMessage(rawFrame: Uint8Array<ArrayBuffer>): boolean {
    if (!this.socketEnded && readTag(rawFrame) !== TAG.FIN) return false
    const state = this.state
    const validFin = rawFrame.byteLength === HEADER && readU16(rawFrame, 1) === 0 && readU32(rawFrame, SEQ_OFFSET) === 0
    if (validFin && state.tag === 'retired-pre-fin') {
      this.owner.endFault({ scope: 'loss' })
    } else if (!validFin || state.tag !== 'pre-fin' || state.parked === null) {
      this.owner.endFault({ scope: 'session', cause: 'unreadable' })
    } else {
      this.preFinTimer.disarm()
      this.state = { tag: 'active', turn: 0, nextAdmissible: 1, active: null, parked: new Map([[0, state.parked]]) }
      this.wakeTurn(this.state)
    }
    return true
  }

  async read(index: number, reader: FrameReader, clientGone?: AbortSignal): Promise<UploadReadOutcome> {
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
        if (state.tag === 'active') this.owner.acknowledgeUpload(index)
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

  startPageLeftDrain(closeReason: string | undefined, deadlineAt: number): Promise<void> | null {
    const state = this.state
    if (state.tag !== 'active') return null
    const finalIndex = parsePageLeftUploadIndex(closeReason)
    const next = state.nextAdmissible
    const maxIndex = finalIndex === undefined ? next - 1 : Math.min(finalIndex, next)
    if (
      state.turn > maxIndex &&
      state.active === null &&
      state.parked.size === 0 &&
      this.trailingWork.size === 0 &&
      this.owner.captureRecvTail() === null
    )
      return null
    return this.drain({ ...state, tag: 'draining', maxIndex, done: createDeferred() }, deadlineAt)
  }

  private async drain(draining: Draining, deadlineAt: number): Promise<void> {
    this.state = draining
    this.capDrainAt(draining, draining.maxIndex)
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
        if (state.tag !== 'draining') this.owner.acknowledgeUpload(upload.index)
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
      this.owner.onPreFinRetired(this)
      parked.wake('no-wire')
      return
    }
    if (state.tag !== 'active' && state.tag !== 'draining') return
    if (state.parked.get(parked.index) !== parked) return
    state.parked.delete(parked.index)
    // The uploads after it wait on its bytes: a drain stops before it, a live chain ends and its close wakes them.
    parked.wake('truncated')
    if (state.tag === 'draining') this.capDrainAt(state, parked.index - 1)
    else this.uploadLost()
  }

  /** The drain reads no upload after `maxIndex`: the ones parked after it get no wire. */
  private capDrainAt(draining: Draining, maxIndex: number): void {
    draining.maxIndex = Math.min(draining.maxIndex, maxIndex)
    for (const [index, parked] of draining.parked) {
      if (index <= draining.maxIndex) continue
      draining.parked.delete(index)
      parked.wake('no-wire')
    }
    if (draining.turn > draining.maxIndex) draining.done.resolve()
  }

  private activate(state: Reading, upload: Upload): void {
    state.active = upload
    upload.reader.onBytes = () => this.owner.onWireBytes()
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
        const work = this.owner.onUploadMessage(message)
        if (work !== null) void this.trackImmediate(work, immediate)
      }
      return 'no-wire'
    } catch (error) {
      if (error instanceof OversizeFrameError) {
        this.owner.endFault({
          scope: 'channel',
          ix: channelOf(error.head),
          cause: 'frameOverLimit',
          wire: 'loss',
        })
        await reader.discardRest('server')
        return 'no-wire'
      }
      if (!(error instanceof StreamTruncatedError)) {
        const state = this.state
        if ((state.tag === 'active' || state.tag === 'draining') && state.active?.index === index) state.active = null
        this.uploadLost()
        throw error
      }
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
    if (state.tag === 'active') this.owner.endFault({ scope: 'loss', fromUpload: true })
    else if (state.tag === 'draining') state.done.resolve()
  }

  private async completed(index: number, immediate: Set<Promise<unknown>>): Promise<UploadReadOutcome> {
    const state = this.state
    if (state.tag !== 'active' && state.tag !== 'draining') return 'no-wire'
    assert(index === state.turn)
    const tail = this.owner.captureRecvTail()
    const work = Promise.allSettled([tail, ...immediate])
    this.trailingWork.add(work)
    state.active = null
    state.turn++
    this.wakeTurn(state)
    if (state.tag === 'draining' && state.turn > state.maxIndex) state.done.resolve()
    try {
      await work
      const current = this.state as ChainState
      if (current.tag === 'draining' || (current.tag === 'active' && this.owner.canReply())) return 'ok'
      return 'no-wire'
    } finally {
      this.trailingWork.delete(work)
    }
  }

  private async waitForDrain(state: Draining): Promise<void> {
    await state.done.promise
    await Promise.allSettled([this.owner.captureRecvTail(), ...this.trailingWork])
  }
}

// Upload IDs are only usable in the mux that issued them.
const { uploadChains } = getGlobalObject('wire-protocol/channel/server/UploadChain.ts', {
  uploadChains: new WeakMap<ChannelMux, Map<string, UploadChain>>(),
})

function getUploadChain(mux: ChannelMux, id: string): UploadChain | undefined {
  return uploadChains.get(mux)?.get(id)
}

function registerUploadChain(mux: ChannelMux, chain: UploadChain): void {
  let chains = uploadChains.get(mux)
  if (chains === undefined) {
    chains = new Map()
    uploadChains.set(mux, chains)
  }
  chains.set(chain.id, chain)
}

function removeUploadChain(mux: ChannelMux, chain: UploadChain): void {
  const chains = uploadChains.get(mux)
  if (chains?.get(chain.id) === chain) chains.delete(chain.id)
}

function parsePageLeftUploadIndex(reason: string | undefined): number | undefined {
  const index = Number(reason?.match(PAGE_LEFT_UPLOAD_REASON)?.[1])
  return index <= 0xffffffff ? index : undefined
}
