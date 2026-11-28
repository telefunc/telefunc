export { Links }
export type { Frame, LinkTarget, LinkStub, CallOptions, Invoke }

import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import { utf8ByteLength } from '../../../utils/utf8ByteLength.js'
import { isLossy } from '../../channel/broadcastPayload.js'
import type { BroadcastForwardRequest, BroadcastPublishRequest, ForwardLoss, PublishAnswer } from './broadcastRpc.js'
import type { BroadcastDelivery, TelefuncExtensionStub } from './extensions.js'
import { CallNotSent, CallTimedOut, CLOUDFLARE_RETRY_WINDOW_MS, isOverloaded } from './transientRetry.js'

type Frame =
  | { kind: 'publish'; request: BroadcastPublishRequest; slot?: string }
  | { kind: 'forward'; request: BroadcastForwardRequest; slot?: string }
  | { kind: 'deliver'; delivery: BroadcastDelivery; slot?: string }
  | { kind: 'call'; extension: string; method: string; args: unknown[] }

type DataFrame = Exclude<Frame, { kind: 'call' }>
type Invoke<Stub, T> = (stub: Stub) => Promise<T>
type CallOptions = {
  wanted?: () => boolean
  deadline?: number
  paused?: boolean
  bytes?: number
  opensLink?: boolean
}

type LinkTarget = { name: string; hint?: string; byId?: true }

type Answers = {
  publish: PublishAnswer
  forward: ForwardLoss | null
  deliver: number
}

type LinkStub = {
  take(frame: Frame): Promise<unknown>
  [Symbol.dispose](): void
}

type Peer = TelefuncExtensionStub & { telefuncLink(): LinkStub }
type Entry = {
  bytes: number
  settledCap?: number
  slot?: string
  answer: Deferred<unknown>
  send?: (carrier: ActiveCarrier) => Promise<unknown>
  options?: CallOptions
  opens: boolean
}
type ActiveCarrier = { kind: 'open'; end: LinkStub } | { kind: 'unary'; peer: Peer }
type Carrier = { kind: 'closed' } | { kind: 'draining' } | ActiveCarrier

type Timer = { timer: ReturnType<typeof setTimeout>; done: Deferred<void> }

type Line = {
  target: LinkTarget
  queue: Map<symbol, Entry>
  slots: Map<string, symbol>
  queued: number
  waitingSince: number
  hasDuplicates: boolean
  inFlight: number
  windowBytes: number
  settledBytes: number
  carrier: Carrier
  lastSentAt: number
  idle?: Timer
}

const WINDOW_BYTES = 1024 * 1024
const QUEUE_BYTES = 16 * WINDOW_BYTES
const HARD_QUEUE_BYTES = 2 * QUEUE_BYTES
const FORWARD_BYTES = QUEUE_BYTES + 2 * WINDOW_BYTES
const PUBLISH_BYTES = QUEUE_BYTES + 3 * WINDOW_BYTES
const BLIP_MS = 50
const IDLE_MS = 1000
const ENTRY_BYTES = 256
const MAX_FRAME_BYTES = 32 * 1024 * 1024 + 1 + ENTRY_BYTES

/** The outgoing links of one Durable Object. Calls on one RPC session reach the peer in send order. */
class Links {
  private readonly lines = new Map<string, Line>()
  private queued = 0
  private largeQueued = 0
  private readonly largeLines = new Set<Line>()
  private readonly settledPressure = new Map<Line, number>()
  private pressureTimer?: Timer & { deadline: number }
  private readonly pauses = new Map<string, { until: number; error: unknown }>()

  constructor(
    private readonly peer: (target: LinkTarget) => Peer,
    private readonly keepAlive?: (task: Promise<void>) => void,
  ) {}

  send<F extends DataFrame>(target: LinkTarget, frame: F): Promise<Answers[F['kind']] | undefined> {
    const bytes = frameBytes(frame)
    const entry: Entry = {
      bytes,
      settledCap: settledCap(frame),
      slot: frame.slot,
      opens: true,
      answer: createDeferred(),
      send: (carrier) => {
        if (carrier.kind !== 'open') throw new Error('A Cloudflare data frame requires an open link')
        return carrier.end.take(frame)
      },
    }
    this.enqueue(target, Symbol(), entry)
    return entry.answer.promise as Promise<Answers[F['kind']] | undefined>
  }

  /** A deferred invoke reserves its position before its arguments are ready. */
  call<T>(
    target: LinkTarget,
    invoke: Invoke<TelefuncExtensionStub, T> | Promise<Invoke<TelefuncExtensionStub, T>>,
    options?: CallOptions,
  ): Promise<T> {
    const entry: Entry = {
      bytes: ENTRY_BYTES + (options?.bytes ?? 0),
      opens: options?.opensLink === true,
      answer: createDeferred(),
      options,
    }
    const send = (fn: Invoke<TelefuncExtensionStub, T>) => (carrier: ActiveCarrier) => {
      if (carrier.kind === 'unary') return fn(carrier.peer)
      return fn({
        telefuncDurableObjectCall: (extension, method, args) =>
          carrier.end.take({ kind: 'call', extension, method, args }),
      })
    }
    if (typeof invoke === 'function') entry.send = send(invoke)
    const place = Symbol()
    const line = this.enqueue(target, place, entry)
    if (typeof invoke !== 'function') {
      void invoke.then(
        (fn) => {
          entry.send = send(fn)
          if (line.queue.get(place) === entry) this.pump(line)
        },
        (error: unknown) => this.cancel(line, place, entry, error),
      )
    }
    const { deadline } = options ?? {}
    if (deadline === undefined) return entry.answer.promise as Promise<T>
    return new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => {
          if (line.queue.get(place) === entry) {
            this.cancel(line, place, entry, new CallNotSent(target.name, 'past its deadline'))
          } else {
            reject(new CallTimedOut(target.name))
          }
        },
        Math.max(0, deadline - Date.now()),
      )
      void entry.answer.promise.then(
        (value) => {
          clearTimeout(timer)
          resolve(value as T)
        },
        (error: unknown) => {
          clearTimeout(timer)
          reject(error)
        },
      )
    })
  }

  pausedFor(target: string): number {
    const pause = this.pauses.get(target)
    if (pause === undefined) return 0
    const left = pause.until - Date.now()
    if (left <= 0) this.pauses.delete(target)
    return Math.max(left, 0)
  }

  track(task: Promise<void>): void {
    this.keepAlive?.(task)
  }

  private enqueue(target: LinkTarget, key: symbol, entry: Entry): Line {
    let line = this.lines.get(target.name)
    if (line === undefined) {
      line = {
        target,
        queue: new Map(),
        slots: new Map(),
        queued: 0,
        waitingSince: 0,
        hasDuplicates: false,
        inFlight: 0,
        windowBytes: 0,
        settledBytes: 0,
        carrier: { kind: 'closed' },
        lastSentAt: 0,
      }
      this.lines.set(target.name, line)
    }
    const { slot } = entry
    if (slot === undefined) {
      // Reliable frames mark an order boundary for subsequent lossy frames.
      line.slots.clear()
    } else {
      if (entry.bytes > QUEUE_BYTES && line.slots.has(slot)) {
        this.coalesceSlots(line)
        if (entry.bytes > MAX_FRAME_BYTES || line.queue.size > 1) {
          entry.answer.resolve(undefined)
          this.pump(line)
          return line
        }
      }
      line.hasDuplicates ||= line.slots.has(slot)
      line.slots.set(slot, key)
    }
    const wasLarge = hasLargeFrame(line)
    if (line.queue.size === 0) line.waitingSince = Date.now()
    line.queue.set(key, entry)
    this.count(line, entry.bytes, wasLarge)
    this.pump(line, wasLarge)
    return line
  }

  close(): void {
    for (const line of this.lines.values()) this.fail(line, new Error('Cloudflare links closed'))
    this.setPressureTimer(Infinity)
  }

  private pump(line: Line, wasLarge = false): void {
    if (line.hasDuplicates && (Date.now() >= line.waitingSince + BLIP_MS || this.ordinaryQueued > QUEUE_BYTES)) {
      this.coalesceSlots(line)
    }
    for (const [key, entry] of line.queue) {
      const { send } = entry
      if (send === undefined || line.carrier.kind === 'draining') break
      const cap = entry.settledCap
      const inFlightBytes = cap === undefined ? line.windowBytes : line.settledBytes
      if (inFlightBytes > 0 && inFlightBytes + entry.bytes > (cap ?? WINDOW_BYTES)) break
      if (line.carrier.kind === 'unary' && entry.opens) {
        if (line.inFlight > 0) break
        line.carrier = { kind: 'closed' }
      }
      this.shift(line, key, entry)
      try {
        this.checkWanted(line.target.name, entry.options)
      } catch (error) {
        entry.answer.reject(error)
        continue
      }
      try {
        if (line.carrier.kind === 'closed') {
          const peer = this.peer(line.target)
          if (entry.opens) {
            line.carrier = { kind: 'open', end: peer.telefuncLink() }
            this.checkIdle(line)
          } else {
            line.carrier = { kind: 'unary', peer }
          }
        }
        line.inFlight++
        if (cap === undefined) line.windowBytes += entry.bytes
        else line.settledBytes += entry.bytes
        line.lastSentAt = Date.now()
        void this.dispatch(line, entry, send, line.carrier)
      } catch (error) {
        entry.answer.reject(error)
        this.fail(line, error)
      }
    }
    if (line.queue.size === 0 && line.inFlight === 0 && line.carrier.kind !== 'open') {
      this.lines.delete(line.target.name)
    }
    if (wasLarge && line.queue.size > 1) this.shed(line)
    if (line.queue.size === 1 && line.queued > MAX_FRAME_BYTES) {
      const first = line.queue.entries().next().value
      if (first !== undefined) {
        const [key, entry] = first
        if (entry.slot === undefined) this.shed(line)
        else {
          this.shift(line, key, entry)
          entry.answer.resolve(undefined)
        }
      }
    }
    this.updateSettledPressure(line)
    this.checkPressure()
  }

  private checkWanted(target: string, { wanted, deadline, paused }: CallOptions = {}): void {
    if (wanted?.() === false) throw new CallNotSent(target, 'unwanted')
    if (deadline !== undefined && Date.now() >= deadline) throw new CallNotSent(target, 'past its deadline')
    if (paused === true && this.pausedFor(target) > 0) {
      throw new CallNotSent(target, 'paused', this.pauses.get(target)?.error)
    }
  }

  private async dispatch(
    line: Line,
    entry: Entry,
    send: (carrier: ActiveCarrier) => Promise<unknown>,
    carrier: ActiveCarrier,
  ): Promise<void> {
    try {
      entry.answer.resolve(await send(carrier))
    } catch (error) {
      entry.answer.reject(error)
      if (isOverloaded(error)) {
        this.pauses.set(line.target.name, { until: Date.now() + CLOUDFLARE_RETRY_WINDOW_MS, error })
      }
      if (line.carrier === carrier) {
        // Waiting calls keep their order after a failed carrier drains.
        if (carrier.kind === 'open') this.dispose(line, carrier.end)
        else line.carrier = { kind: 'draining' }
      }
    } finally {
      line.inFlight--
      if (entry.settledCap === undefined) line.windowBytes -= entry.bytes
      else line.settledBytes -= entry.bytes
      if (line.inFlight === 0 && line.carrier.kind === 'draining') {
        line.carrier = { kind: 'closed' }
      }
      this.pump(line)
    }
  }

  private cancel(line: Line, key: symbol, entry: Entry, error: unknown): void {
    if (line.queue.get(key) !== entry) return
    this.shift(line, key, entry)
    entry.answer.reject(error)
    this.pump(line)
  }

  private shift(line: Line, key: symbol, entry: Entry): void {
    const wasLarge = hasLargeFrame(line)
    line.queue.delete(key)
    const { slot } = entry
    if (slot !== undefined && line.slots.get(slot) === key) line.slots.delete(slot)
    this.count(line, -entry.bytes, wasLarge)
    if (line.queue.size === 0) {
      line.waitingSince = 0
      line.hasDuplicates = false
    }
  }

  private count(line: Line, bytes: number, wasLarge: boolean): void {
    if (wasLarge) {
      this.largeQueued -= line.queued
      this.largeLines.delete(line)
    }
    line.queued += bytes
    this.queued += bytes
    if (hasLargeFrame(line)) {
      this.largeQueued += line.queued
      this.largeLines.add(line)
    }
  }

  private get ordinaryQueued(): number {
    return this.queued - this.largeQueued
  }

  private coalesceSlots(line: Line): void {
    if (!line.hasDuplicates) return
    line.slots.clear()
    for (const [key, entry] of line.queue) {
      const { slot } = entry
      if (slot === undefined) {
        line.slots.clear()
      } else {
        const prior = line.slots.get(slot)
        if (prior !== undefined) {
          const superseded = line.queue.get(prior)
          if (superseded !== undefined) {
            this.shift(line, prior, superseded)
            superseded.answer.resolve(undefined)
          }
        }
        line.slots.set(slot, key)
      }
    }
    line.hasDuplicates = false
  }

  private updateSettledPressure(line: Line): void {
    const cap = line.queue.size > 1 ? line.queue.values().next().value?.settledCap : undefined
    if (cap !== undefined && line.settledBytes + line.queued > cap) {
      if (!this.settledPressure.has(line)) {
        const grace = cap === FORWARD_BYTES ? 2 * BLIP_MS : 3 * BLIP_MS
        this.settledPressure.set(line, Date.now() + grace)
      }
    } else if (this.settledPressure.size > 0) {
      this.settledPressure.delete(line)
    }
  }

  private checkPressure(): void {
    if (
      this.ordinaryQueued <= QUEUE_BYTES &&
      this.largeQueued <= MAX_FRAME_BYTES &&
      this.settledPressure.size === 0 &&
      this.pressureTimer === undefined
    )
      return

    while (this.largeQueued > MAX_FRAME_BYTES) {
      let heaviest: Line | undefined
      for (const line of this.largeLines) {
        // Shed the newer frame on a tie.
        if (heaviest === undefined || line.queued >= heaviest.queued) heaviest = line
      }
      if (heaviest !== undefined) this.shed(heaviest)
      else break
    }

    if (this.ordinaryQueued > QUEUE_BYTES) {
      for (const line of this.lines.values()) {
        if (!line.hasDuplicates) continue
        this.coalesceSlots(line)
        this.updateSettledPressure(line)
      }
    }
    const hard = this.ordinaryQueued > HARD_QUEUE_BYTES

    const now = Date.now()
    for (const [line, deadline] of this.settledPressure) {
      if (deadline <= now) this.shed(line)
    }

    let next = Infinity
    while (this.ordinaryQueued > QUEUE_BYTES) {
      let heaviest: Line | undefined
      let oldest = Infinity
      for (const line of this.lines.values()) {
        if (line.queued === 0 || hasLargeFrame(line)) continue
        // A send that advances the queue restarts the stall window.
        const deadline = Math.max(line.waitingSince, line.lastSentAt) + BLIP_MS
        oldest = Math.min(oldest, deadline)
        if (!hard && deadline > now) continue
        if (heaviest === undefined || line.queued > heaviest.queued) heaviest = line
      }
      if (heaviest === undefined) {
        next = Math.min(next, oldest)
        break
      }
      this.shed(heaviest)
    }
    for (const deadline of this.settledPressure.values()) next = Math.min(next, deadline)
    this.setPressureTimer(next)
  }

  private setPressureTimer(deadline: number): void {
    if (deadline === this.pressureTimer?.deadline) return
    clearTimeout(this.pressureTimer?.timer)
    this.pressureTimer?.done.resolve()
    this.pressureTimer = undefined
    if (deadline === Infinity) return
    const done = createDeferred()
    const timer = setTimeout(
      () => {
        done.resolve()
        this.pressureTimer = undefined
        this.checkPressure()
      },
      Math.max(0, deadline - Date.now()),
    )
    this.pressureTimer = { timer, done, deadline }
    this.track(done.promise)
  }

  private shed(line: Line): void {
    this.fail(line, new Error(`Cloudflare link to '${line.target.name}' exceeded the outgoing queue budget`))
  }

  private fail(line: Line, error: unknown): void {
    const wasLarge = hasLargeFrame(line)
    for (const entry of line.queue.values()) entry.answer.reject(error)
    line.queue.clear()
    line.slots.clear()
    this.count(line, -line.queued, wasLarge)
    line.waitingSince = 0
    line.hasDuplicates = false
    this.settledPressure.delete(line)
    if (line.inFlight === 0) this.lines.delete(line.target.name)
    if (line.carrier.kind === 'open') this.dispose(line, line.carrier.end)
    else line.carrier = { kind: 'draining' }
  }

  private checkIdle(line: Line, delay = IDLE_MS): void {
    const done = createDeferred()
    const timer = setTimeout(() => {
      done.resolve()
      if (line.carrier.kind !== 'open') return
      const remaining = IDLE_MS - (Date.now() - line.lastSentAt)
      if (remaining > 0) {
        this.checkIdle(line, remaining)
        return
      }
      if (line.inFlight > 0 || line.queue.size > 0) {
        this.checkIdle(line)
        return
      }
      this.lines.delete(line.target.name)
      this.dispose(line, line.carrier.end)
    }, delay)
    line.idle = { timer, done }
    this.track(done.promise)
  }

  private dispose(line: Line, end: LinkStub): void {
    clearTimeout(line.idle?.timer)
    line.idle?.done.resolve()
    line.idle = undefined
    line.carrier = { kind: 'draining' }
    try {
      end[Symbol.dispose]()
    } catch (error) {
      console.error(error)
    }
  }
}

function hasLargeFrame(line: Line): boolean {
  return line.queued > QUEUE_BYTES && line.queued <= MAX_FRAME_BYTES && line.queue.size === 1
}

function settledCap(frame: DataFrame): number | undefined {
  // Each upstream hop has another MiB in flight to give the next hop room to report a loss.
  if (frame.kind === 'forward' && frame.request.settled === true) return FORWARD_BYTES
  if (frame.kind === 'publish' && !isLossy(frame.request.payload)) return PUBLISH_BYTES
  return undefined
}

function frameBytes(frame: DataFrame): number {
  const { payload } = frame.kind === 'deliver' ? frame.delivery : frame.request
  return ENTRY_BYTES + (typeof payload === 'string' ? utf8ByteLength(payload) : payload.byteLength)
}
