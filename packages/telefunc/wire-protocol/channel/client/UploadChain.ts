export { UploadChain }
export type { UploadChainEnd, UploadChainOptions }

import { assert } from '../../../utils/assert.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import {
  MAX_RETIRING_UPLOADS,
  UPLOAD_HANDOFF_MAX_BYTES,
  UPLOAD_MAX_BODY_BYTES,
  UPLOAD_MAX_MESSAGES,
  UPLOAD_ROTATE_BYTES,
  UPLOAD_ROTATE_MESSAGES,
} from '../../constants.js'
import { recordBytes } from '../../wire/carrierBytes.js'
import { encodeU32 } from '../../wire/envelope.js'
import { openStreamUpload, type StreamUpload, type WireRequests } from './postWire.js'
import { asksLater, type HttpAnswer } from './readAnswer.js'

type UploadChainEnd = { kind: 'probe-failed' | 'wire-lost'; sticky: boolean } | { kind: 'wrong-wire-version' }

type ChainUpload = StreamUpload & {
  readonly index: number
  bodyBytes: number
  messages: number
}

type OpeningUpload = { upload: ChainUpload; timer: ReturnType<typeof setTimeout> }
type Opening = { tag: 'opening'; next: OpeningUpload }
type Carrying = {
  tag: 'carrying'
  current: ChainUpload
  next: OpeningUpload | null
  retiring: Map<number, ChainUpload>
  pending: Uint8Array<ArrayBuffer>[]
  pendingBytes: number
}
type Closed = { tag: 'closed'; switched: boolean }
type ChainState = Opening | Carrying | Closed

type UploadChainOptions = {
  requests: WireRequests
  id: string
  openTimeoutMs: number
  leaveSocket: () => boolean
  onEnded: (end: UploadChainEnd) => void
}

/** Moves a WebSocket uplink to ordered streaming POSTs and rotates them as they fill. */
class UploadChain {
  private state: ChainState
  private readonly options: UploadChainOptions

  constructor(options: UploadChainOptions) {
    this.options = options
    this.state = { tag: 'opening', next: this.open(0) }
  }

  get carries(): boolean {
    return this.state.tag === 'carrying'
  }

  /** Whether the uploads took the uplink: ordinary traffic then never comes back to the socket. */
  get switched(): boolean {
    const state = this.state
    return state.tag === 'carrying' || (state.tag === 'closed' && state.switched)
  }

  acknowledged(index: number): void {
    const state = this.state
    if (state.tag === 'closed' || state.next?.upload.index !== index) return
    const { upload, timer } = state.next
    if (state.tag === 'opening') {
      if (!this.options.leaveSocket()) return this.fail({ kind: 'probe-failed', sticky: false })
      clearTimeout(timer)
      this.state = {
        tag: 'carrying',
        current: upload,
        next: null,
        retiring: new Map(),
        pending: [],
        pendingBytes: 0,
      }
      return
    }
    assert(state.retiring.size < MAX_RETIRING_UPLOADS)
    clearTimeout(timer)
    const { current } = state
    state.retiring.set(current.index, current)
    current.body.close()
    state.current = upload
    state.next = null
    this.flushPending(state, upload)
    this.maybeOpenNext(state)
  }

  send(message: Uint8Array<ArrayBuffer>): void {
    const state = this.state
    if (state.tag !== 'carrying') return
    const bytes = recordBytes(message.byteLength)
    const { current, pending } = state
    const pastBytes = current.bodyBytes + bytes > UPLOAD_MAX_BODY_BYTES
    const pastMessages = current.messages >= UPLOAD_MAX_MESSAGES
    if (pending.length === 0 && !pastBytes && !pastMessages) {
      this.append(current, message)
      this.maybeOpenNext(state)
      return
    }
    const pastHandoffBytes = state.pendingBytes + bytes > UPLOAD_HANDOFF_MAX_BYTES
    if (pastHandoffBytes || pending.length >= UPLOAD_MAX_MESSAGES) {
      return this.fail({ kind: 'wire-lost', sticky: false })
    }
    pending.push(message)
    state.pendingBytes += bytes
    this.maybeOpenNext(state)
  }

  /** Ends the uploads and returns the reason its socket closes with, which names the last
   *  one: undefined where the server confirmed them all within `timeoutMs`. */
  async finish(timeoutMs: number): Promise<string | undefined> {
    const { finalIndex, pending } = this.finishBodies()
    const done = createDeferred<boolean>()
    const timer = setTimeout(() => done.resolve(false), timeoutMs)
    for (const upload of pending.values()) void readFinish(upload)
    try {
      if (await done.promise) return undefined
      return pageLeftUploadReason(finalIndex)
    } finally {
      clearTimeout(timer)
      for (const upload of pending.values()) abortUpload(upload)
    }

    async function readFinish(upload: ChainUpload): Promise<void> {
      const answer = await upload.ended
      pending.delete(upload.index)
      if (answer?.tag !== 'expected') {
        done.resolve(false)
      } else if (pending.size === 0) {
        done.resolve(true)
      }
    }
  }

  /** As `finish`, without waiting: the reason always names the last upload. */
  endForPageHide(): string {
    return pageLeftUploadReason(this.finishBodies().finalIndex)
  }

  abort(): void {
    const state = this.state
    if (state.tag === 'closed') return
    this.state = { tag: 'closed', switched: state.tag === 'carrying' }
    if (state.next !== null) {
      clearTimeout(state.next.timer)
      abortUpload(state.next.upload)
    }
    if (state.tag === 'carrying') {
      abortUpload(state.current)
      for (const upload of state.retiring.values()) abortUpload(upload)
    }
  }

  private open(index: number): OpeningUpload {
    const upload = this.openUpload(index)
    let kind: 'probe-failed' | 'wire-lost' = 'wire-lost'
    if (index === 0) kind = 'probe-failed'
    const giveUp = () => this.fail({ kind, sticky: false })
    const timer = setTimeout(giveUp, this.options.openTimeoutMs)
    void this.readEnd(upload)
    return { upload, timer }
  }

  private openUpload(index: number): ChainUpload {
    const { requests, id } = this.options
    const metadata = { connId: id, uplink: index }
    const { upload, headerBytes } = openStreamUpload(requests, metadata, { expects: '200' })
    return { ...upload, index, bodyBytes: headerBytes, messages: 0 }
  }

  private async readEnd(upload: ChainUpload): Promise<void> {
    const answer = await upload.ended
    const state = this.state
    if (state.tag === 'closed') return
    const opening = state.tag === 'opening'
    const retiring = !opening && state.retiring.get(upload.index) === upload
    if (retiring && answer?.tag === 'expected') {
      state.retiring.delete(upload.index)
      this.maybeOpenNext(state)
      return
    }
    assert(retiring || state.next?.upload === upload || (!opening && state.current === upload))
    if (answer?.tag === 'otherWireVersion') return this.fail({ kind: 'wrong-wire-version' })
    const sticky = isStickyRefusal(answer, opening)
    if (opening) return this.fail({ kind: 'probe-failed', sticky })
    this.fail({ kind: 'wire-lost', sticky })
  }

  private fail(end: UploadChainEnd): void {
    this.abort()
    this.options.onEnded(end)
  }

  /** Normal rotation waits for a receipt when MAX_RETIRING_UPLOADS are retiring. */
  private maybeOpenNext(state: Carrying): void {
    if (state.next !== null || state.retiring.size >= MAX_RETIRING_UPLOADS) return
    const { current, pending } = state
    const filled = current.bodyBytes >= UPLOAD_ROTATE_BYTES || current.messages >= UPLOAD_ROTATE_MESSAGES
    if (pending.length === 0 && !filled) return
    state.next = this.open(current.index + 1)
  }

  private append(upload: ChainUpload, message: Uint8Array<ArrayBuffer>): void {
    upload.bodyBytes += recordBytes(message.byteLength)
    upload.messages++
    upload.body.push(encodeU32(message.byteLength))
    // Copy so a streaming fetch that transfers chunks cannot detach a frame kept in ReplayBuffer.
    upload.body.push(message.slice())
  }

  private flushPending(state: Carrying, upload: ChainUpload): void {
    for (const message of state.pending) this.append(upload, message)
    state.pending.length = 0
    state.pendingBytes = 0
  }

  /** Closes the chain and its bodies; returns the uploads it saw no answer for, which a
   *  closed chain doesn't read. */
  private finishBodies(): { finalIndex: number; pending: Map<number, ChainUpload> } {
    const state = this.state
    assert(state.tag === 'carrying')
    this.state = { tag: 'closed', switched: true }
    const { current, next, retiring } = state
    retiring.set(current.index, current)
    current.body.close()
    if (next !== null) clearTimeout(next.timer)
    let tail = next?.upload
    if (tail === undefined && state.pending.length > 0) {
      tail = this.openUpload(current.index + 1)
    }
    if (tail === undefined) return { finalIndex: current.index, pending: retiring }
    this.flushPending(state, tail)
    tail.body.close()
    retiring.set(tail.index, tail)
    return { finalIndex: tail.index, pending: retiring }
  }
}

function abortUpload(upload: ChainUpload): void {
  upload.abort.abort()
  upload.body.abort()
}

/** An HTTP 200 before the probe was acknowledged means streaming uploads are unavailable
 *  on this route. */
function isStickyRefusal(answer: HttpAnswer | null, probeOnly: boolean): boolean {
  if (answer?.tag === 'expected') return probeOnly
  if (answer?.tag === 'refused') return !asksLater(answer.status)
  return answer?.tag === 'route' || answer?.tag === 'tooLarge'
}

function pageLeftUploadReason(finalIndex: number): string {
  return `uplink=${finalIndex}`
}
