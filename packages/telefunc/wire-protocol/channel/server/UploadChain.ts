export { UploadChain }

import { assert } from '../../../utils/assert.js'
import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import { MAX_RETIRING_UPLOADS, UPLOAD_LOSS_CLOSE_GRACE_MS } from '../../constants.js'
import { OversizeFrameError, StreamTruncatedError, letGoAfter } from '../../wire/FrameReader.js'
import { channelOf, decodeClientFrame, isSequencedFrame, type SequencedFrame } from '../../wire/frame.js'
import { HEADER, SEQ_OFFSET, readTag, readU16, readU32 } from '../../wire/header.js'
import { ProtocolViolationError } from '../../wire/protocolViolation.js'
import { TAG } from '../../wire/tags.js'
import { DeadlineTimer } from '../DeadlineTimer.js'
import { randomUuid } from '../../../utils/randomUuid.js'

/** A page-left close reason naming the page's final upload index: `uplink=<index>`. */
const PAGE_LEFT_UPLOAD_REASON = /^uplink=(0|[1-9]\d{0,9})$/

type UploadReadOutcome = 'ok' | 'no-wire' | 'truncated'

/** The faults of `ChannelMux` a chain reports, which its owner ends the wire with. */
type UploadFault =
  | { scope: 'loss' }
  | { scope: 'session'; cause: 'unreadable' }
  | { scope: 'channel'; ix: number | undefined; cause: 'frameOverLimit'; wire: 'loss' }

interface UploadChainOwner {
  onUploadMessage(message: Uint8Array<ArrayBuffer>): void
  /** The wire's inbound turns under way, or null where none is. */
  pendingTurns(): Promise<unknown> | null
  canReply(): boolean
  onWireBytes(): void
  onUploadLost(): void
  endFault(fault: UploadFault): void
  acknowledgeUpload(index: number): void
}

/** What the chain reads an upload's body through: a request body's `FrameReader`. */
type UploadFrameReader = {
  truncation(): { readonly by: 'client' | 'body' | 'server' }
  onBytes?: () => void
  readFrame(maxBytes: number, headBytes?: number): Promise<Uint8Array<ArrayBuffer> | null>
  discardRest(by: 'server'): Promise<void>
  letGo(): void
}

type Upload = { index: number; reader: UploadFrameReader }
type ParkedUpload = Upload & { wake: (outcome: 'active' | 'truncated' | 'no-wire') => void }

type Reading = {
  turn: number
  nextAdmissible: number
  active: Upload | null
  /** The uploads admitted ahead of their turn, by index. */
  parked: Map<number, ParkedUpload>
}
/** What the socket sent after its second FIN, as its page left: what the page hadn't seen acknowledged. */
type Tail = { frames: SequencedFrame[]; bytes: number }
/** A chain whose page is leaving: it reads no upload after `maxIndex`. `lost`: an upload was cut, and the socket may
 *  still send its second FIN and close; `tail`: it sent its second FIN. */
type Leaving = Reading & { maxIndex: number; tail: Tail }
type Draining = Leaving & { tag: 'draining'; done: Deferred<void> }
type ChainState =
  | { tag: 'pre-fin'; parked: ParkedUpload | null }
  | (Reading & { tag: 'active' })
  | (Leaving & { tag: 'lost' | 'tail' })
  | Draining
  | { tag: 'retired-pre-fin' }
  | { tag: 'closed' }

type UploadChainOptions = {
  owner: UploadChainOwner
  /** How long the chain waits on its socket: for its first FIN once an upload is parked, for its close after its
   *  second. */
  socketTimeoutMs: number
  maxFrameBytes: number
  /** The most the socket sends after its second FIN. */
  maxTailBytes: number
  home?: string
}

/** Reads a WebSocket's streaming POST uploads in order once the socket hands off its uplink. */
class UploadChain {
  readonly id = randomUuid()
  readonly home: string | undefined
  private readonly owner: UploadChainOwner
  private readonly socketTimeoutMs: number
  private readonly maxFrameBytes: number
  private readonly maxTailBytes: number
  private readonly socketTimer = new DeadlineTimer({ unref: true })
  private state: ChainState = { tag: 'pre-fin', parked: null }

  constructor({ owner, socketTimeoutMs, maxFrameBytes, maxTailBytes, home }: UploadChainOptions) {
    this.owner = owner
    this.socketTimeoutMs = socketTimeoutMs
    this.maxFrameBytes = maxFrameBytes
    this.maxTailBytes = maxTailBytes
    this.home = home
  }

  private get socketEnded(): boolean {
    const { tag } = this.state
    return tag === 'active' || tag === 'lost' || tag === 'tail' || tag === 'draining'
  }

  /** Whether its page left for good while its uploads still carried messages: the chain reads them before the wire ends. */
  get isDraining(): boolean {
    return this.state.tag === 'draining'
  }

  /** What the socket sent after its second FIN. */
  get tail(): SequencedFrame[] {
    const state = this.state
    return state.tag === 'tail' || state.tag === 'draining' ? state.tail.frames : []
  }

  /** The WebSocket carries messages until its FIN. After that, only the uploads may carry messages, until a second FIN
   *  as its page leaves: the socket then sends what the uploads may have lost, and closes. */
  onSocketMessage(rawFrame: Uint8Array<ArrayBuffer>): boolean {
    const state = this.state
    if (state.tag === 'tail') {
      if (!this.takeTail(state, rawFrame)) this.owner.endFault({ scope: 'session', cause: 'unreadable' })
      return true
    }
    if (!this.socketEnded && readTag(rawFrame) !== TAG.FIN) return false
    const validFin = rawFrame.byteLength === HEADER && readU16(rawFrame, 1) === 0 && readU32(rawFrame, SEQ_OFFSET) === 0
    if (validFin && state.tag === 'retired-pre-fin') {
      this.owner.endFault({ scope: 'loss' })
    } else if (validFin && (state.tag === 'active' || state.tag === 'lost')) {
      const maxIndex = state.tag === 'lost' ? state.maxIndex : Number.POSITIVE_INFINITY
      this.state = { ...state, tag: 'tail', maxIndex, tail: { frames: [], bytes: 0 } }
      // Its close comes right after what it sends.
      this.socketTimer.arm(performance.now() + this.socketTimeoutMs, () =>
        this.owner.endFault({ scope: 'session', cause: 'unreadable' }),
      )
    } else if (!validFin || state.tag !== 'pre-fin' || state.parked === null) {
      this.owner.endFault({ scope: 'session', cause: 'unreadable' })
    } else {
      this.socketTimer.disarm()
      this.state = { tag: 'active', turn: 0, nextAdmissible: 1, active: null, parked: new Map([[0, state.parked]]) }
      this.wakeTurn(this.state)
    }
    return true
  }

  /** False where the socket sent what its page never would: a frame that isn't one sequenced frame, or past the most. */
  private takeTail(state: Leaving, rawFrame: Uint8Array<ArrayBuffer>): boolean {
    const { tail } = state
    tail.bytes += rawFrame.byteLength
    if (rawFrame.byteLength > this.maxFrameBytes || tail.bytes > this.maxTailBytes) return false
    let frame: ReturnType<typeof decodeClientFrame>
    try {
      frame = decodeClientFrame(rawFrame)
    } catch (err) {
      if (err instanceof ProtocolViolationError) return false
      throw err
    }
    if (!isSequencedFrame(frame)) return false
    tail.frames.push(frame)
    return true
  }

  async read(index: number, reader: UploadFrameReader, signal: AbortSignal): Promise<UploadReadOutcome> {
    const upload = { index, reader }
    const state = this.state
    if (state.tag === 'pre-fin' && index === 0 && state.parked === null) return this.park(state, upload, signal)
    if (state.tag === 'pre-fin' || state.tag === 'retired-pre-fin' || state.tag === 'closed') return 'no-wire'
    // Up to MAX_RETIRING_UPLOADS retiring predecessors plus one final tail upload on close.
    if (index !== state.nextAdmissible || index > state.turn + MAX_RETIRING_UPLOADS + 1) return 'no-wire'
    if (state.tag !== 'active' && index > state.maxIndex) return 'no-wire'
    state.nextAdmissible++
    if (index !== state.turn) return this.park(state, upload, signal)
    this.activate(state, upload)
    if (state.tag === 'active') this.owner.acknowledgeUpload(index)
    return this.pump(upload)
  }

  startPageLeftDrain(closeReason: string | undefined, deadlineAt: number): Promise<void> | null {
    const state = this.state
    if (state.tag !== 'active' && state.tag !== 'lost' && state.tag !== 'tail') return null
    this.socketTimer.disarm()
    const finalIndex = parsePageLeftUploadIndex(closeReason)
    const next = state.nextAdmissible
    let maxIndex = finalIndex === undefined ? next - 1 : Math.min(finalIndex, next)
    if (state.tag !== 'active') maxIndex = Math.min(maxIndex, state.maxIndex)
    if (state.turn > maxIndex && state.active === null && state.parked.size === 0 && this.owner.pendingTurns() === null)
      return null
    const tail = state.tag === 'active' ? { frames: [], bytes: 0 } : state.tail
    return this.drain({ ...state, tag: 'draining', maxIndex, tail, done: createDeferred() }, deadlineAt)
  }

  private async drain(draining: Draining, deadlineAt: number): Promise<void> {
    this.state = draining
    this.capAt(draining, draining.maxIndex)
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
    this.socketTimer.disarm()
    if (state.tag === 'pre-fin') state.parked?.wake('no-wire')
    if (state.tag !== 'pre-fin' && state.tag !== 'retired-pre-fin' && state.tag !== 'closed') {
      for (const parked of state.parked.values()) parked.wake('no-wire')
      if (state.active !== null) letGoAfter([state.active.reader], readOffMs)
      if (state.tag === 'draining') state.done.resolve()
    }
  }

  private async park(
    state: Exclude<ChainState, { tag: 'retired-pre-fin' | 'closed' }>,
    upload: Upload,
    signal: AbortSignal,
  ): Promise<UploadReadOutcome> {
    const ready = createDeferred<'active' | 'truncated' | 'no-wire'>()
    const parked: ParkedUpload = {
      ...upload,
      wake: (outcome) => {
        signal.removeEventListener('abort', cancel)
        ready.resolve(outcome)
      },
    }
    const cancel = () => this.cancelParked(parked)
    if (state.tag === 'pre-fin') {
      assert(state.parked === null)
      state.parked = parked
    } else state.parked.set(upload.index, parked)
    if (signal.aborted) cancel()
    else {
      signal.addEventListener('abort', cancel, { once: true })
      if (state.tag === 'pre-fin') this.socketTimer.arm(performance.now() + this.socketTimeoutMs, cancel)
      if (state.tag !== 'draining') this.owner.acknowledgeUpload(upload.index)
    }
    const outcome = await ready.promise
    return outcome === 'active' ? await this.pump(parked) : outcome
  }

  private cancelParked(parked: ParkedUpload): void {
    const state = this.state
    if (state.tag === 'pre-fin' && state.parked === parked) {
      this.socketTimer.disarm()
      this.state = { tag: 'retired-pre-fin' }
      parked.wake('no-wire')
      return
    }
    if (state.tag === 'pre-fin' || state.tag === 'retired-pre-fin' || state.tag === 'closed') return
    if (state.parked.get(parked.index) !== parked) return
    state.parked.delete(parked.index)
    // The uploads after it wait on its bytes: a leaving chain stops before it, a live one ends and its close wakes them.
    parked.wake('truncated')
    if (state.tag === 'active') this.uploadLost()
    else this.capAt(state, parked.index - 1)
  }

  /** The leaving chain reads no upload after `maxIndex`: the ones parked after it get no wire. */
  private capAt(state: Extract<ChainState, { tag: 'lost' | 'tail' | 'draining' }>, maxIndex: number): void {
    state.maxIndex = Math.min(state.maxIndex, maxIndex)
    for (const [index, parked] of state.parked) {
      if (index <= state.maxIndex) continue
      state.parked.delete(index)
      parked.wake('no-wire')
    }
    if (state.tag === 'draining' && state.turn > state.maxIndex) state.done.resolve()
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
    try {
      while (this.socketEnded) {
        const message = await reader.readFrame(this.maxFrameBytes, HEADER)
        if (message === null) {
          const { by } = reader.truncation()
          if (by === 'body') return await this.completed(index)
          if (by === 'client') {
            this.uploadLost()
            return 'truncated'
          }
          return 'no-wire'
        }
        if (!this.socketEnded) return 'no-wire'
        this.owner.onUploadMessage(message)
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
      if (!(error instanceof StreamTruncatedError)) throw error
      this.uploadLost()
      return 'truncated'
    }
  }

  /** Where the page left, its socket's close, or its deadline, still ends the wire. */
  /** A leaving page's uploads end before its socket's close, which says it left and may bring what they lost: the
   *  socket gets the time that close takes before the loss ends the wire. */
  private uploadLost(): void {
    const state = this.state
    if (state.tag === 'active') {
      this.state = { ...state, tag: 'lost', maxIndex: state.turn - 1, tail: { frames: [], bytes: 0 } }
      this.capAt(this.state, state.turn - 1)
      this.socketTimer.arm(performance.now() + UPLOAD_LOSS_CLOSE_GRACE_MS, () => this.owner.onUploadLost())
    } else if (state.tag === 'lost' || state.tag === 'tail' || state.tag === 'draining')
      this.capAt(state, state.turn - 1)
  }

  private async completed(index: number): Promise<UploadReadOutcome> {
    const state = this.state
    if (state.tag === 'pre-fin' || state.tag === 'retired-pre-fin' || state.tag === 'closed') return 'no-wire'
    assert(index === state.turn)
    const work = Promise.allSettled([this.owner.pendingTurns()])
    state.active = null
    state.turn++
    this.wakeTurn(state)
    if (state.tag === 'draining' && state.turn > state.maxIndex) state.done.resolve()
    await work
    const current = this.state as ChainState
    if (current.tag === 'draining' || ((current.tag === 'active' || current.tag === 'tail') && this.owner.canReply()))
      return 'ok'
    return 'no-wire'
  }

  private async waitForDrain(state: Draining): Promise<void> {
    await state.done.promise
    await Promise.allSettled([this.owner.pendingTurns()])
  }
}

function parsePageLeftUploadIndex(reason: string | undefined): number | undefined {
  const index = Number(reason?.match(PAGE_LEFT_UPLOAD_REASON)?.[1])
  return index <= 0xffffffff ? index : undefined
}
