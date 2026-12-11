export { UploadChain, pageLeftUploadReason }
export type { UploadChainEnd, UploadChainOptions, UploadFinishResult }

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
import { U32_SIZE, encodeU32 } from '../../wire/envelope.js'
import { openStreamUpload, type StreamUpload, type WireRequests } from './postWire.js'
import { asksLater, type HttpAnswer } from './readAnswer.js'

type UploadChainEnd =
  | { kind: 'probe-failed'; sticky: boolean }
  | { kind: 'wire-lost'; sticky: boolean }
  | { kind: 'wrong-wire-version' }

type UploadFinishResult = {
  finalIndex: number
  outcome: 'verified' | 'refused' | 'cancelled' | 'timeout'
}

type ChainUpload = StreamUpload & {
  readonly index: number
  bodyBytes: number
  messages: number
}

type OpeningUpload = { upload: ChainUpload; timer: ReturnType<typeof setTimeout> }
type Carrying = {
  tag: 'carrying'
  current: ChainUpload
  next: OpeningUpload | null
  retiring: Map<number, ChainUpload>
  pending: Uint8Array<ArrayBuffer>[]
  pendingBytes: number
}
type ChainState = { tag: 'opening'; next: OpeningUpload } | Carrying | { tag: 'closed'; switched: boolean }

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

  /** Whether the uploads took the uplink, which then never comes back to the socket. */
  get switched(): boolean {
    const state = this.state
    return state.tag === 'carrying' || (state.tag === 'closed' && state.switched)
  }

  /** What the uploads hold unsent. */
  get liveQueuedBytes(): number {
    const state = this.state
    if (state.tag !== 'carrying') return 0
    const { body } = state.current
    const buffered = body.bufferedAmount
    // Fetch can cancel the current body before its request settles, clearing its queue.
    assert(!body.isClosed || buffered === 0)
    return buffered + state.pendingBytes
  }

  acknowledged(index: number): void {
    const state = this.state
    if (state.tag === 'closed' || state.next?.upload.index !== index) return
    const { upload, timer } = state.next
    if (state.tag === 'opening') {
      if (!this.options.leaveSocket()) return this.fail({ kind: 'probe-failed', sticky: false })
      clearTimeout(timer)
      this.state = { tag: 'carrying', current: upload, next: null, retiring: new Map(), pending: [], pendingBytes: 0 }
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
    const bytes = U32_SIZE + message.byteLength
    const { current } = state
    if (
      state.pending.length > 0 ||
      current.bodyBytes + bytes > UPLOAD_MAX_BODY_BYTES ||
      current.messages >= UPLOAD_MAX_MESSAGES
    ) {
      if (state.pendingBytes + bytes > UPLOAD_HANDOFF_MAX_BYTES || state.pending.length >= UPLOAD_MAX_MESSAGES)
        return this.fail({ kind: 'wire-lost', sticky: false })
      state.pending.push(message)
      state.pendingBytes += bytes
      this.maybeOpenNext(state)
      return
    }
    this.append(current, message)
    this.maybeOpenNext(state)
  }

  async finish(timeoutMs: number): Promise<UploadFinishResult> {
    const { finalIndex, uploads } = this.finishBodies()
    const pending = new Set(uploads)
    const done = createDeferred<UploadFinishResult['outcome']>()
    const timer = setTimeout(() => done.resolve('timeout'), timeoutMs)
    for (const upload of uploads) void readFinish(upload)
    try {
      return { finalIndex, outcome: await done.promise }
    } finally {
      clearTimeout(timer)
      for (const upload of pending) abortUpload(upload)
    }

    async function readFinish(upload: ChainUpload): Promise<void> {
      const answer = await upload.ended
      pending.delete(upload)
      if (answer === null) done.resolve('cancelled')
      else if (answer.tag !== 'expected') done.resolve('refused')
      else if (pending.size === 0) done.resolve('verified')
    }
  }

  endForPageHide(): number {
    return this.finishBodies().finalIndex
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
    const timer = setTimeout(() => this.openTimedOut(upload), this.options.openTimeoutMs)
    void this.readEnd(upload)
    return { upload, timer }
  }

  private openUpload(index: number): ChainUpload {
    const { requests, id } = this.options
    const { upload, headerBytes } = openStreamUpload(requests, { connId: id, uplink: index }, { expects: '200' })
    return { ...upload, index, bodyBytes: headerBytes, messages: 0 }
  }

  private openTimedOut(upload: ChainUpload): void {
    const state = this.state
    if (state.tag === 'closed' || state.next?.upload !== upload) return
    this.fail({ kind: state.tag === 'opening' ? 'probe-failed' : 'wire-lost', sticky: false })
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
    if (answer?.tag === 'otherWireVersion') this.fail({ kind: 'wrong-wire-version' })
    else this.fail({ kind: opening ? 'probe-failed' : 'wire-lost', sticky: isStickyRefusal(answer, opening) })
  }

  private fail(end: UploadChainEnd): void {
    this.abort()
    this.options.onEnded(end)
  }

  /** Normal rotation waits for a receipt when MAX_RETIRING_UPLOADS are retiring. */
  private maybeOpenNext(state: Carrying): void {
    if (state.next !== null || state.retiring.size >= MAX_RETIRING_UPLOADS) return
    const { current } = state
    if (
      state.pending.length > 0 ||
      current.bodyBytes >= UPLOAD_ROTATE_BYTES ||
      current.messages >= UPLOAD_ROTATE_MESSAGES
    )
      state.next = this.open(current.index + 1)
  }

  private append(upload: ChainUpload, message: Uint8Array<ArrayBuffer>): void {
    upload.bodyBytes += U32_SIZE + message.byteLength
    upload.messages++
    upload.body.push(encodeU32(message.byteLength))
    upload.body.push(message)
  }

  private flushPending(state: Carrying, upload: ChainUpload): void {
    for (const message of state.pending) this.append(upload, message)
    state.pending.length = 0
    state.pendingBytes = 0
  }

  private finishBodies(): { finalIndex: number; uploads: ChainUpload[] } {
    const state = this.state
    assert(state.tag === 'carrying')
    this.state = { tag: 'closed', switched: true }
    const uploads = [...state.retiring.values(), state.current]
    state.current.body.close()
    if (state.next !== null) clearTimeout(state.next.timer)
    let tail = state.next?.upload
    if (tail === undefined && state.pending.length > 0) tail = this.openUpload(state.current.index + 1)
    if (tail !== undefined) {
      this.flushPending(state, tail)
      tail.body.close()
      uploads.push(tail)
    }
    return { finalIndex: tail?.index ?? state.current.index, uploads }
  }
}

function abortUpload(upload: ChainUpload): void {
  upload.abort.abort()
  upload.body.abort()
}

/** An HTTP 200 before the probe was acknowledged means streaming uploads are unavailable on this route. */
function isStickyRefusal(answer: HttpAnswer | null, probeOnly: boolean): boolean {
  if (answer?.tag === 'expected') return probeOnly
  if (answer?.tag === 'refused') return !asksLater(answer.status)
  return answer?.tag === 'route' || answer?.tag === 'tooLarge'
}

function pageLeftUploadReason(finalIndex: number): string {
  return `uplink=${finalIndex}`
}
